package archive

import (
	"context"
	"testing"
	"time"
)

// FLT-1279 round 2 (Sol r1 B1, S1, S2). This file uses only APIs present on 934ba2f1b, so the
// identical file runs there, where all three fail. They need the two throwaway databases
// documented in AGENTS.TMX.md.

// B1: a size check that times out neither brings a parked session back nor extracts a session
// it couldn't judge. The parked ref stays parked and is acknowledged; the other defers.
func TestWorkerSizeCheckFailureKeepsParkedAndDefers(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	l.parkMessages = 3
	l.sizeCheck = 300 * time.Millisecond
	l.expensive, l.extended = 200*time.Millisecond, 400*time.Millisecond
	an.worker.limits = &l
	works, prefetches := 0, 0
	an.worker.hook = func(_ context.Context, stage string) error {
		switch stage {
		case "work_session":
			works++
		case "prefetch_session":
			prefetches++
		}
		return nil
	}
	giant := parkIngest(t, a, "giant", 5)
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, giant); n != 1 {
		t.Fatalf("setup: %d parked records, want 1", n)
	}
	small := parkIngest(t, a, "small", 2)
	parkIngest(t, a, "giant", 6) // a new journal entry for the parked session

	// Hold session_messages so the size count can't finish within its budget.
	ctx := context.Background()
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, `LOCK TABLE tmx_archive.session_messages IN ACCESS EXCLUSIVE MODE`); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	_, errStep := an.step()
	_ = tx.Rollback()
	if errStep != nil {
		t.Fatal(errStep)
	}

	if works != 0 || prefetches != 0 {
		t.Fatalf("a failed size check let units run: works=%d prefetches=%d, want 0 and 0", works, prefetches)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, giant); n != 1 {
		t.Fatalf("parked record lost: %d rows, want 1", n)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1`, giant); n != 0 {
		t.Fatal("parked session extracted without an unpark")
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, giant); n != 0 {
		t.Fatalf("parked session's new entry not acknowledged: %d left", n)
	}
	var attempts int
	var deferred bool
	if err = a.db.QueryRow(`SELECT attempts, not_before > now() FROM `+journalTable+` WHERE kind='session' AND ref=$1`, small).
		Scan(&attempts, &deferred); err != nil {
		t.Fatalf("unjudged session's entry: %v", err)
	}
	if attempts != 0 || !deferred {
		t.Fatalf("unjudged session: attempts=%d deferred=%v, want 0 and true", attempts, deferred)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1`, small); n != 0 {
		t.Fatal("unjudged session was extracted")
	}
}

// S1: after a fresh unit stalls, a healthy fresh unit of the same class still runs before a
// known staller (one on its extended retry), so the retry can't use up the budget ahead of it.
func TestWorkerFreshUnitRunsBeforeKnownStallerAfterClassStall(t *testing.T) {
	_, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	// The shared budget caps every unit's deadline: 1.5s keeps the known staller's above the 1s
	// the hook tells it apart by, and its retry still uses up the rest of the pass.
	l.legacy, l.expensive, l.extended = 1500*time.Millisecond, 100*time.Millisecond, 2*time.Second
	an.worker.limits = &l
	var order []string
	mode, newSeen := "stall", false
	an.worker.hook = func(ctx context.Context, stage string) error {
		if stage != "work_session" {
			return nil
		}
		dl, _ := ctx.Deadline()
		switch {
		case mode == "stall":
		case time.Until(dl) > time.Second: // only the known staller runs on the extended budget
			order = append(order, "known")
		case !newSeen:
			newSeen = true
			order = append(order, "new")
		default:
			order = append(order, "healthy")
			return nil
		}
		<-ctx.Done()
		return ctx.Err()
	}
	newStaller := queueWork(t, an, "session", "claude-code:new-staller", 0)
	workerSQL(t, an.a.db, `UPDATE `+journalTable+` SET not_before = now() + interval '1 hour' WHERE id=$1`, newStaller.id)
	known := queueWork(t, an, "session", "claude-code:known-staller", 0)
	if _, err := an.step(); err != nil { // the known staller uses its whole budget once
		t.Fatal(err)
	}
	workerSQL(t, an.a.db, `UPDATE `+journalTable+` SET not_before = NULL WHERE id = ANY($1::bigint[])`,
		pgInt64Array([]int64{newStaller.id, known.id}))
	healthy := queueWork(t, an, "session", "claude-code:healthy", 0)
	mode = "order" // selection order: new staller, known staller, healthy
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	h, k := -1, -1
	for i, name := range order {
		switch name {
		case "healthy":
			h = i
		case "known":
			k = i
		}
	}
	if h < 0 || (k >= 0 && k < h) {
		t.Fatalf("run order %v: the healthy fresh unit must run, before the known staller", order)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE id=$1`, healthy.id); n != 0 {
		t.Fatal("healthy unit not acknowledged")
	}
}

// S2: a class an earlier class kept from running stays listed as stalled; only a pass that runs
// its units without a stall clears it.
func TestWorkerStallKeptWhenClassNeverRan(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	l.legacy, l.expensive, l.extended = time.Second, 100*time.Millisecond, 100*time.Millisecond
	an.worker.limits = &l
	an.worker.hook = func(ctx context.Context, stage string) error {
		if stage == "work_session" || stage == "work_thread" {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	stuck := queueWork(t, an, "session", "claude-code:stuck", 0)
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	listed := func() []map[string]any {
		st, err := a.AnalyticsStatus(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		out, _ := st["stalled_classes"].([]map[string]any)
		return out
	}
	if s := listed(); len(s) != 1 || s[0]["kind"] != "session" {
		t.Fatalf("setup: stalled_classes=%v, want session", s)
	}
	// An earlier class (thread) uses the whole shared budget; the session class never starts.
	l.legacy, l.expensive = 200*time.Millisecond, 500*time.Millisecond
	workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before = NULL WHERE id=$1`, stuck.id)
	queueWork(t, an, "thread", "busy-thread", 0)
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE id=$1`, stuck.id); n != 1 {
		t.Fatal("setup: the stalled session should still be queued")
	}
	if s := listed(); len(s) != 1 || s[0]["kind"] != "session" || s[0]["held_units"] != 1 {
		t.Fatalf("stalled_classes=%v after a pass that never ran the session class, want session still listed", s)
	}
}
