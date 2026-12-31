package archive

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// FLT-1279 Sol v2 round 1. This file uses only APIs present on ffe5fbdd1, so the same file runs
// there, where both tests fail. Both need the two throwaway databases documented in
// AGENTS.TMX.md (TMX_REQUESTLOG_TEST_DSN, TMX_ANALYTICS_TEST_DSN).

// r1Stall returns the stalled_classes entry for kind, nil when none.
func r1Stall(t *testing.T, a *Archive, kind string) map[string]any {
	t.Helper()
	stalls, _ := parkStatus(t, a)["stalled_classes"].([]map[string]any)
	for _, st := range stalls {
		if st["kind"] == kind {
			return st
		}
	}
	return nil
}

// r1Records returns status's ref_records and ref_records_unqueued, as text.
func r1Records(t *testing.T, a *Archive) (records, unqueued string) {
	t.Helper()
	st := parkStatus(t, a)
	return fmt.Sprint(st["ref_records"]), fmt.Sprint(st["ref_records_unqueued"])
}

// S1: a session times out once (its record opens, deadlines 1), then completes, and its
// acknowledgment commits but the reply is lost (the primary_committed fault boundary). The
// record must not outlive its journal entry: the readback after the unknown COMMIT settles it at
// once, and when that readback fails too, the next pass (idle) settles it. On ffe5fbdd1 the
// record stayed queued for good: ref_records 1 and a session stall holding nothing.
func TestWorkerLostAckReplySettlesRecord(t *testing.T) {
	for _, readbackFails := range []bool{false, true} {
		name := "readback"
		if readbackFails {
			name = "readback_fails"
		}
		t.Run(name, func(t *testing.T) {
			a, an := openTestAnalytics(t)
			t.Cleanup(an.cancel)
			l := defaultWorkerLimits
			an.worker.limits = &l
			ref := parkIngest(t, a, "lost-ack-"+name, 3)
			// Pass 1: the extraction uses its whole own budget.
			l.expensive, l.extended = -time.Second, -time.Second
			an.worker.hook = func(ctx context.Context, stage string) error {
				if stage == "work_session" {
					return ctx.Err()
				}
				return nil
			}
			if _, err := an.step(); err != nil {
				t.Fatal(err)
			}
			if st := r1Stall(t, a, "session"); st == nil || st["deadline_stalls"] != 1 {
				t.Fatalf("after the timeout: session stall %v, want deadline_stalls 1", st)
			}
			// Pass 2: it completes, and the COMMIT's reply is lost after the COMMIT landed.
			l.expensive, l.extended = defaultWorkerLimits.expensive, defaultWorkerLimits.extended
			workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE kind='session' AND ref=$1`, ref)
			lost := false
			an.worker.hook = func(_ context.Context, stage string) error {
				switch {
				case stage == "primary_committed" && !lost:
					lost = true
					return &unknownCommit{errors.New("synthetic lost reply")}
				case stage == "ack_readback" && readbackFails:
					return errors.New("synthetic readback failure")
				}
				return nil
			}
			if _, err := an.step(); err == nil {
				t.Fatal("the lost reply did not fail the finalize")
			}
			if !lost {
				t.Fatal("the primary_committed boundary was never reached")
			}
			an.worker.hook = nil
			if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref); n != 0 {
				t.Fatalf("journal holds %d session entries after the COMMIT landed, want 0", n)
			}
			if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1`, ref); n != 0 {
				t.Fatalf("%d failed rows for a completed session, want 0", n)
			}
			if n := workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1`, ref); n != 1 {
				t.Fatalf("%d extracted sessions, want 1", n)
			}
			if !readbackFails {
				if n := an.worker.refCount(); n != 0 {
					t.Fatalf("readback: %d ref records right after the lost reply, want 0", n)
				}
			}
			for pass := 1; pass <= 3; pass++ {
				more, err := an.step()
				if err != nil {
					t.Fatal(err)
				}
				if more {
					t.Fatalf("idle pass %d found work", pass)
				}
			}
			records, unqueued := r1Records(t, a)
			if records != "0" || unqueued != "0" || an.worker.refCount() != 0 {
				t.Fatalf("after 3 idle passes: ref_records=%s ref_records_unqueued=%s (held %d), want 0 and 0",
					records, unqueued, an.worker.refCount())
			}
			if st := r1Stall(t, a, "session"); st != nil {
				t.Fatalf("after 3 idle passes: session still listed as stalled: %v", st)
			}
			t.Logf("%s: journal 0, failed 0, extracted 1; record settled, no stall listed", name)
		})
	}
}

// S2: a thread ref dead-lettered at its deadline cap keeps its record unqueued (for the cap). A
// new entry for it takes the capped shortcut, and that pass's finalize fails before its COMMIT
// (rolled back). The new entry is still queued, so the record must be too: listed in
// stalled_classes and not counted as unqueued. On ffe5fbdd1 the shortcut never touched the
// record: thread journal 1, ref_records_unqueued 1, stalled_classes empty.
func TestWorkerCappedRunKeepsNewEntryQueued(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	l.expensive, l.extended = -time.Second, -time.Second
	an.worker.limits = &l
	const ref = "r1-capped-thread"
	workerSQL(t, a.db, `INSERT INTO `+journalTable+` (kind, ref) VALUES ('thread', $1)`, ref)
	due := func() {
		workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE kind='thread' AND ref=$1`, ref)
	}
	works := 0
	an.worker.hook = func(ctx context.Context, stage string) error {
		if stage == "work_thread" {
			works++
			return ctx.Err()
		}
		return nil
	}
	for try := 1; try <= l.deadlineDeferrals; try++ {
		due()
		if _, err := an.step(); err != nil {
			t.Fatal(err)
		}
	}
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE kind='thread' AND ref=$1`, ref); n != 1 {
		t.Fatalf("%d failed rows at the cap, want 1", n)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='thread' AND ref=$1`, ref); n != 0 {
		t.Fatalf("journal holds %d thread entries after the dead-letter, want 0", n)
	}
	if _, unqueued := r1Records(t, a); unqueued != "1" {
		t.Fatalf("after the dead-letter: ref_records_unqueued=%s, want 1 (kept for the cap)", unqueued)
	}
	// A new entry; this pass's finalize fails before its COMMIT.
	workerSQL(t, a.db, `INSERT INTO `+journalTable+` (kind, ref) VALUES ('thread', $1)`, ref)
	ran := works
	an.worker.hook = func(ctx context.Context, stage string) error {
		switch stage {
		case "work_thread":
			works++
			return ctx.Err()
		case "primary_before_commit":
			return errors.New("synthetic finalize failure")
		}
		return nil
	}
	if _, err := an.step(); err == nil {
		t.Fatal("the finalize failure did not fail the pass")
	}
	an.worker.hook = nil
	if works != ran {
		t.Fatalf("the capped ref's work ran %d more time(s), want 0", works-ran)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='thread' AND ref=$1`, ref); n != 1 {
		t.Fatalf("journal holds %d thread entries after the rolled-back finalize, want 1", n)
	}
	if _, unqueued := r1Records(t, a); unqueued != "0" {
		t.Fatalf("ref_records_unqueued=%s while its new entry is queued, want 0", unqueued)
	}
	st := r1Stall(t, a, "thread")
	if st == nil || st["held_units"] != 1 || st["deadline_stalls"] != 1 {
		t.Fatalf("thread stall %v while its capped ref holds an entry, want held_units 1, deadline_stalls 1", st)
	}
	if got := an.worker.deadlinesOf(journalRef{"thread", ref}); got != l.deadlineDeferrals {
		t.Fatalf("deadline count %d after the capped run, want %d (unchanged)", got, l.deadlineDeferrals)
	}
	// The next finalize commits: the record is unqueued again, as for the first dead-letter.
	due()
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	if _, unqueued := r1Records(t, a); unqueued != "1" {
		t.Fatalf("after the retried finalize: ref_records_unqueued=%s, want 1", unqueued)
	}
	if st := r1Stall(t, a, "thread"); st != nil {
		t.Fatalf("after the retried finalize: thread still listed: %v", st)
	}
	t.Logf("capped run: queued while its entry waited (held_units 1), unqueued once acknowledged")
}
