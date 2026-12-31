package archive

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// FLT-1279 v2: the ref record's transitions (refState, analytics_worker_refstate.go). The first
// test drives the writers directly and needs no database; the rest need the two throwaway
// databases documented in AGENTS.TMX.md.

// statusEntry is kind's stalled_classes entry from list, nil when none.
func statusEntry(list []map[string]any, kind string) map[string]any {
	for _, st := range list {
		if st["kind"] == kind {
			return st
		}
	}
	return nil
}

// Every row of the transition table, in order, on one session ref.
func TestRefStateTransitions(t *testing.T) {
	an := &analytics{ctx: context.Background()}
	l := defaultWorkerLimits
	l.deadlineDeferrals = 2
	an.worker.limits = &l
	key := journalRef{"session", "claude-code:model"}
	unit := func(attempts int) *journalUnit {
		return &journalUnit{entries: []journalEntry{{id: 1, kind: key.kind, ref: key.ref, attempts: attempts}}}
	}
	shown := func() map[string]any { return statusEntry(an.stallStatus(nil, false), "session") }
	counts := func(wantRecords, wantUnqueued int) {
		t.Helper()
		if r, u := an.refCounts(); r != wantRecords || u != wantUnqueued {
			t.Fatalf("refCounts = %d, %d, want %d, %d", r, u, wantRecords, wantUnqueued)
		}
	}

	// No size verdict, a fast error: the size failure opens and shows; not a staller.
	u := unit(0)
	u.outcome, u.size, u.sizeCause = workUnjudged, sizeUnjudged, "size_read:error:42P01"
	an.settleRun(u)
	st := an.refRead(key)
	if st.unjudged != "size_read:error:42P01" || st.unjudgedPasses != 1 || st.sizeStalled || st.stalled() || !st.queued || st.since.IsZero() || st.deadlines != 0 {
		t.Fatalf("after an unjudged error pass: %+v", st)
	}
	e := shown()
	causes, _ := e["size_causes"].([]map[string]any)
	if e == nil || e["held_units"] != 1 || e["size_unjudged"] != 1 || e["deadline_stalls"] != 0 || len(causes) != 1 ||
		causes[0]["cause"] != "size_read:error:42P01" || causes[0]["refs"] != 1 || causes[0]["passes"] != 1 {
		t.Fatalf("status after an unjudged error pass: %v", e)
	}
	since := st.since

	// No verdict again, past the unit's own budget: the cause follows, the count grows, and the
	// ref joins the known stallers. Deadlines don't move: a size stall never reaches the cap.
	time.Sleep(time.Millisecond)
	u = unit(0)
	u.outcome, u.size, u.sizeCause, u.ownDeadline = workUnjudged, sizeUnjudged, "size_read:timeout", true
	an.settleRun(u)
	if st = an.refRead(key); st.unjudged != "size_read:timeout" || st.unjudgedPasses != 2 || !st.sizeStalled || !st.stalled() ||
		st.deadlines != 0 || !st.since.Equal(since) || u.outcome != workUnjudged {
		t.Fatalf("after an unjudged timeout pass: %+v outcome=%d", st, u.outcome)
	}
	// Its finalize retains it: no change.
	an.settleFinal([]*journalUnit{u})
	if st = an.refRead(key); !st.queued || st.unjudgedPasses != 2 {
		t.Fatalf("a retained unjudged unit changed its record: %+v", st)
	}

	// A size verdict (under the cap) closes the size failure; nothing else is open.
	u = unit(0)
	u.outcome, u.size = workDeferred, sizeUnder
	an.settleRun(u)
	if st = an.refRead(key); st.open() || st.stalled() || shown() != nil {
		t.Fatalf("after a verdict: %+v shown=%v", st, shown())
	}
	counts(0, 0)

	// Extraction past its own budget counts deadlines; at the allowance the outcome is terminal.
	for i := 1; i <= l.deadlineDeferrals; i++ {
		u = unit(0)
		u.outcome, u.size, u.ownDeadline = workDeferred, sizeUnder, true
		an.settleRun(u)
		st = an.refRead(key)
		if st.deadlines != i || !st.stalled() {
			t.Fatalf("deadline stall %d: %+v", i, st)
		}
	}
	if u.outcome != workFailed || !u.deadlineExhausted || !an.deadlineExhausted(key) {
		t.Fatalf("at the allowance: outcome=%d exhausted=%v", u.outcome, u.deadlineExhausted)
	}
	if e = shown(); e == nil || e["deadline_stalls"] != 1 || e["size_unjudged"] != 0 {
		t.Fatalf("status while deadline-stalled: %v", e)
	}
	// The dead-letter acknowledges it: the record stays for the cap, but holds no entries.
	an.settleFinal([]*journalUnit{u})
	if st = an.refRead(key); st.queued || st.deadlines != l.deadlineDeferrals || shown() != nil {
		t.Fatalf("after the dead-letter: %+v shown=%v", st, shown())
	}
	counts(1, 1)

	// A later entry on the exhausted shortcut can't be judged: listed again, from a new since.
	time.Sleep(time.Millisecond)
	u = unit(0)
	u.outcome, u.size, u.sizeCause = workUnjudged, sizeUnjudged, "size_read:connection"
	an.settleRun(u)
	if st = an.refRead(key); !st.queued || !st.since.After(since) || shown() == nil {
		t.Fatalf("an unjudged exhausted ref: %+v shown=%v", st, shown())
	}
	counts(1, 0)

	// An explicit replay drops the record: no cap, nothing shown.
	an.dropRef(key)
	if an.deadlineExhausted(key) || shown() != nil {
		t.Fatal("a replay kept the record")
	}
	counts(0, 0)

	// A definite failure under the attempt ceiling is retained (queued); at the ceiling it is
	// acknowledged (unqueued), and the deadline count keeps the cap.
	u = unit(0)
	u.outcome, u.size, u.ownDeadline = workDeferred, sizeUnder, true
	an.settleRun(u)
	u = unit(0)
	u.outcome = workFailed
	an.settleFinal([]*journalUnit{u})
	if st = an.refRead(key); !st.queued {
		t.Fatalf("a retried failure lost its queued entry: %+v", st)
	}
	u = unit(maxAttempts - 1)
	u.outcome = workFailed
	an.settleFinal([]*journalUnit{u})
	if st = an.refRead(key); st.queued || st.deadlines != 1 {
		t.Fatalf("a failure at the attempt ceiling: %+v", st)
	}
	// Completion drops the record.
	u = unit(0)
	u.outcome = workCompleted
	an.settleFinal([]*journalUnit{u})
	counts(0, 0)

	// The unpark exemption: held with no episode (not shown), used once at the cap decision.
	an.grantExempt(key.ref)
	if !an.hasExempt(key.ref) || shown() != nil {
		t.Fatal("exemption not granted, or shown as a stall")
	}
	counts(1, 0)
	if !an.takeExempt(key.ref) || an.takeExempt(key.ref) || an.hasExempt(key.ref) {
		t.Fatal("the exemption was not used exactly once")
	}
	counts(0, 0)
	// Parked drops the record, a granted exemption included.
	an.grantExempt(key.ref)
	u = unit(0)
	u.outcome = workParked
	an.settleFinal([]*journalUnit{u})
	counts(0, 0)
}

// Lock order: status takes only the records' mutex, never the worker lock, so it answers while a
// pass holds the worker lock and changes records. Run under -race, the concurrent status reads
// and the pass's writes also prove every record access is guarded.
func TestWorkerStatusReadsRecordsDuringPass(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	l.expensive, l.extended = 50*time.Millisecond, 50*time.Millisecond
	l.deadlineDeferrals = 10 // three stalled passes stay short of the allowance
	an.worker.limits = &l
	inPass := make(chan struct{}, 1)
	release := make(chan struct{})
	held := false
	an.worker.hook = func(ctx context.Context, stage string) error {
		if stage != "work_session" {
			return nil
		}
		if !held {
			held = true
			inPass <- struct{}{}
			<-release
		}
		<-ctx.Done() // every session unit uses its whole own budget
		return ctx.Err()
	}
	for i := 0; i < 4; i++ {
		queueWork(t, an, "session", "claude-code:race-"+string(rune('a'+i)), 0)
	}
	stepped := make(chan error, 1)
	go func() {
		var err error
		for i := 0; i < 3 && err == nil; i++ {
			_, err = an.step()
			if err == nil {
				_, err = a.db.Exec(`UPDATE ` + journalTable + ` SET not_before=NULL`)
			}
		}
		stepped <- err
	}()
	<-inPass
	if an.mu.TryLock() {
		an.mu.Unlock()
		t.Fatal("the pass doesn't hold the worker lock")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := a.AnalyticsStatus(ctx); err != nil {
		t.Fatalf("status during a pass: %v", err)
	}
	close(release)
	// Status keeps reading while the pass writes records.
	reads := 0
	for done := false; !done; reads++ {
		select {
		case err := <-stepped:
			if err != nil {
				t.Fatal(err)
			}
			done = true
		default:
			if _, err := a.AnalyticsStatus(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
	}
	st := parkStatus(t, a)
	if e := statusEntry(st["stalled_classes"].([]map[string]any), "session"); e == nil || e["held_units"] != 4 || st["ref_records"] != 4 {
		t.Fatalf("after 3 stalled passes: stalled_classes=%v ref_records=%v", st["stalled_classes"], st["ref_records"])
	}
	t.Logf("status answered while the pass held the worker lock, then %d reads during 3 passes", reads)
}

// Restart (a): a restart drops the records, so deadlines count afresh, exactly as before records.
// Restart (b): a parked session stays parked, since its failed row, not memory, holds that.
func TestWorkerRestartDropsRecordsKeepsParks(t *testing.T) {
	t.Run("deadlines", func(t *testing.T) {
		a, an := openTestAnalytics(t)
		t.Cleanup(an.cancel)
		l := defaultWorkerLimits
		l.expensive, l.extended = 100*time.Millisecond, time.Second
		an.worker.limits = &l
		var budget time.Duration
		an.worker.hook = func(ctx context.Context, stage string) error {
			if stage == "work_session" {
				dl, _ := ctx.Deadline()
				budget = time.Until(dl)
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}
		e := queueWork(t, an, "session", "claude-code:restart", 0)
		key := journalRef{"session", e.ref}
		for i := 0; i < l.deadlineDeferrals-1; i++ {
			if _, err := an.step(); err != nil {
				t.Fatal(err)
			}
			workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE id=$1`, e.id)
		}
		if n := an.worker.deadlinesOf(key); n != l.deadlineDeferrals-1 || parkStatus(t, a)["ref_records"] != 1 {
			t.Fatalf("before the restart: deadlines=%d", n)
		}
		an.worker.refs = nil // a restart: a new process holds no records
		if parkStatus(t, a)["ref_records"] != 0 {
			t.Fatal("records survived the restart")
		}
		if _, err := an.step(); err != nil {
			t.Fatal(err)
		}
		if budget > 500*time.Millisecond || an.worker.deadlinesOf(key) != 1 {
			t.Fatalf("after the restart: budget=%v deadlines=%d, want the fresh budget and a count of 1", budget, an.worker.deadlinesOf(key))
		}
		if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1`, e.ref); n != 0 {
			t.Fatalf("dead-lettered across a restart: %d failed rows", n)
		}
	})
	t.Run("parked", func(t *testing.T) {
		a, an := openTestAnalytics(t)
		t.Cleanup(an.cancel)
		l := defaultWorkerLimits
		l.parkMessages = 3
		an.worker.limits = &l
		prefetches := 0
		an.worker.hook = func(_ context.Context, stage string) error {
			if stage == "prefetch_session" {
				prefetches++
			}
			return nil
		}
		ref := parkIngest(t, a, "restart-parked", 5)
		parkDrain(t, an, 5)
		an.worker.refs = nil // a restart
		parkIngest(t, a, "restart-parked", 6)
		parkDrain(t, an, 5)
		parked := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, ref)
		kept := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref)
		if parked != 1 || kept != 0 || prefetches != 0 || workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1`, ref) != 0 {
			t.Fatalf("after a restart: parked=%d journal=%d prefetches=%d, want 1, 0, 0 and not extracted", parked, kept, prefetches)
		}
	})
}

// size_causes holds only the stage and the error's class or SQLSTATE: never the error's text,
// row data or the session's id. The exact-prefix read fails with a server error whose message,
// detail and hint carry a secret-looking string and row text.
func TestWorkerSizeCausesCarryNoErrorText(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	an.worker.limits = &l
	ref := parkIngest(t, a, "leak-check", 5)
	parkDrain(t, an, 5)
	l.parkMessages = 3
	r4IngestEdited(t, a, "leak-check", 5, 2)
	const secret, rowText = "sk-live-FAKE0123456789abcdefSECRET", "row-text-message-2-edited"
	workerSQL(t, an.db, `ALTER TABLE messages RENAME TO leak_hidden_messages`)
	workerSQL(t, an.db, `CREATE FUNCTION leak_boom() RETURNS TABLE(session_id text, seq int, digest text) LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'prefix read failed: token `+secret+` near `+rowText+`'
			USING ERRCODE = '22023', DETAIL = 'detail `+secret+`', HINT = 'hint `+rowText+`'; END $$`)
	workerSQL(t, an.db, `CREATE VIEW messages AS SELECT * FROM leak_boom()`)
	_, errS := an.step()
	workerSQL(t, an.db, `DROP VIEW messages`)
	workerSQL(t, an.db, `DROP FUNCTION leak_boom()`)
	workerSQL(t, an.db, `ALTER TABLE leak_hidden_messages RENAME TO messages`)
	if errS != nil {
		t.Fatal(errS)
	}
	st := parkStatus(t, a)
	e := statusEntry(st["stalled_classes"].([]map[string]any), "session")
	causes, _ := e["size_causes"].([]map[string]any)
	if e == nil || len(causes) != 1 || causes[0]["cause"] != "size_read:error:22023" {
		t.Fatalf("stalled_classes=%v, want one session cause size_read:error:22023", st["stalled_classes"])
	}
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{secret, rowText, ref, "prefix read failed", "detail " + secret, "hint " + rowText} {
		if strings.Contains(string(raw), leak) {
			t.Fatalf("status JSON carries %q: %s", leak, raw)
		}
	}
	t.Logf("cause %v; status JSON has no error text, row text or session id", causes[0]["cause"])
}

// A failed cheap size check (before any unit runs) opens each unjudged session's size failure
// with its size_check cause, shown in status; it's no staller (no unit's own budget was used).
func TestWorkerCheapCheckFailureShows(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	l.parkMessages = 3
	l.sizeCheck = 300 * time.Millisecond
	an.worker.limits = &l
	ref := parkIngest(t, a, "cheap-check", 2)
	release := r4Lock(t, a.db, schema+".session_messages")
	_, err := an.step()
	release()
	if err != nil {
		t.Fatal(err)
	}
	e := statusEntry(parkStatus(t, a)["stalled_classes"].([]map[string]any), "session")
	causes, _ := e["size_causes"].([]map[string]any)
	if e == nil || len(causes) != 1 || !strings.HasPrefix(causes[0]["cause"].(string), "size_check:") {
		t.Fatalf("stalled_classes after a failed cheap check: %v", parkStatus(t, a)["stalled_classes"])
	}
	if st := an.refRead(journalRef{"session", ref}); st.stalled() {
		t.Fatalf("a failed cheap check made the session a known staller: %+v", st)
	}
	workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE kind='session' AND ref=$1`, ref)
	parkDrain(t, an, 5)
	if statusEntry(parkStatus(t, a)["stalled_classes"].([]map[string]any), "session") != nil ||
		workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1 AND messages=2`, ref) != 1 {
		t.Fatal("the session didn't extract and clear once the check worked")
	}
}

// An explicit replay clears an open size failure at once, before any verdict.
func TestWorkerReplayClearsSizeFailure(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	an.worker.limits = &l
	ref := parkIngest(t, a, "replay-clears", 5)
	parkDrain(t, an, 5)
	l.parkMessages = 3
	r4IngestEdited(t, a, "replay-clears", 5, 2)
	workerSQL(t, an.db, `ALTER TABLE messages RENAME TO replay_hidden_messages`)
	_, err := an.step()
	workerSQL(t, an.db, `ALTER TABLE replay_hidden_messages RENAME TO messages`)
	if err != nil {
		t.Fatal(err)
	}
	if statusEntry(parkStatus(t, a)["stalled_classes"].([]map[string]any), "session") == nil {
		t.Fatal("setup: unjudged session not shown")
	}
	if err = an.replayJournal(context.Background(), [][2]string{{"session", ref}}); err != nil {
		t.Fatal(err)
	}
	st := parkStatus(t, a)
	if statusEntry(st["stalled_classes"].([]map[string]any), "session") != nil || st["ref_records"] != 0 {
		t.Fatalf("after a replay: stalled_classes=%v ref_records=%v", st["stalled_classes"], st["ref_records"])
	}
}
