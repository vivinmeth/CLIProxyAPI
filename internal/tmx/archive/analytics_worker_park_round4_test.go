package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"
)

// FLT-1279 round 4 (the council's fix round). This file uses only APIs present on e864a15a3, so
// the same file runs there. Every test needs the two throwaway databases documented in
// AGENTS.TMX.md (TMX_REQUESTLOG_TEST_DSN, TMX_ANALYTICS_TEST_DSN).

// r4IngestEdited stores an imported session of n messages whose message `edited` differs from
// parkIngest's text, so the unchanged prefix ends before it.
func r4IngestEdited(t *testing.T, a *Archive, external string, n, edited int) {
	t.Helper()
	in := SessionIngest{Harness: "claude-code", ExternalID: external}
	for i := 1; i <= n; i++ {
		body := fmt.Sprintf(`{"role":"user","content":"message %d"}`, i)
		if i == edited {
			body = fmt.Sprintf(`{"role":"user","content":"message %d, edited"}`, i)
		}
		in.Messages = append(in.Messages, MessageIngest{ExternalID: fmt.Sprintf("m%d", i), Seq: int64(i), Role: "user", Message: []byte(body)})
	}
	if _, err := a.IngestSession(context.Background(), in); err != nil {
		t.Fatal(err)
	}
}

// r4Lock takes an ACCESS EXCLUSIVE lock on table in its own transaction and returns its release.
func r4Lock(t *testing.T, db *sql.DB, table string) func() {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(`LOCK TABLE ` + table + ` IN ACCESS EXCLUSIVE MODE`); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	return func() { _ = tx.Rollback() }
}

// r4WaitLocked polls until a backend waits on a lock running a query that matches like, and
// terminates it when terminate is set. It reports whether one was found within 10s.
func r4WaitLocked(db *sql.DB, like string, terminate bool) (bool, error) {
	q := `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE $1`
	if terminate {
		q = `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE $1`
	}
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		var n int
		if err := db.QueryRow(q, like).Scan(&n); err != nil {
			return false, err
		}
		if n > 0 {
			return true, nil
		}
	}
	return false, nil
}

// Item 1: an error before the size verdict never ends the session. The session was extracted
// with 5 messages; message 2 is then edited (4 pending, cap 3), so its verdict needs the exact
// prefix, which is blocked for more passes than both the deadline allowance and the attempt
// ceiling: by a lock past the unit's budget, by a server error, or by a lost connection. The
// journal is kept with no attempt used, no failed row and no prefetch, and no unknown commit
// is counted. Once the reads work again, the session parks.
func TestWorkerSizeReadErrorsNeverEndTheSession(t *testing.T) {
	for _, mode := range []string{"timeout", "server_error", "lost_connection"} {
		t.Run(mode, func(t *testing.T) {
			a, an := openTestAnalytics(t)
			t.Cleanup(an.cancel)
			l := defaultWorkerLimits
			an.worker.limits = &l
			ref := parkIngest(t, a, "r4-edited", 5)
			parkDrain(t, an, 5)
			if n := workerCount(t, an, `SELECT messages FROM sessions WHERE id=$1`, ref); n != 5 {
				t.Fatalf("first extraction: %d messages", n)
			}
			l.parkMessages = 3
			l.expensive, l.extended = 200*time.Millisecond, 200*time.Millisecond
			if mode == "lost_connection" {
				l.expensive, l.extended = 10*time.Second, 10*time.Second
			}
			prefetches := 0
			an.worker.hook = func(_ context.Context, stage string) error {
				if stage == "prefetch_session" {
					prefetches++
				}
				return nil
			}
			r4IngestEdited(t, a, "r4-edited", 5, 2)
			const passes = 5 // past 3 deadline deferrals and 3 attempts
			for pass := 1; pass <= passes; pass++ {
				var errS error
				switch mode {
				case "timeout":
					release := r4Lock(t, an.db, "messages")
					_, errS = an.step()
					release()
				case "server_error":
					workerSQL(t, an.db, `ALTER TABLE messages RENAME TO messages_r4_hidden`)
					_, errS = an.step()
					workerSQL(t, an.db, `ALTER TABLE messages_r4_hidden RENAME TO messages`)
				case "lost_connection":
					release := r4Lock(t, an.db, "messages")
					found := make(chan error, 1)
					go func() {
						ok, err := r4WaitLocked(an.a.db, "SELECT seq, digest FROM messages%", true)
						if err == nil && !ok {
							err = errors.New("no blocked prefix read to terminate")
						}
						found <- err
					}()
					_, errS = an.step()
					errT := <-found
					release()
					if errT != nil {
						t.Fatal(errT)
					}
				}
				if errS != nil {
					t.Fatalf("pass %d: %v", pass, errS)
				}
				failed := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1`, ref)
				kept := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref)
				attempts := workerCount(t, an, `SELECT coalesce(max(attempts),0) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref)
				if failed != 0 || kept == 0 || attempts != 0 || prefetches != 0 || an.worker.unknown.Load() != 0 {
					t.Fatalf("pass %d (%s): failed rows=%d journal=%d attempts=%d prefetches=%d unknown=%d, want 0, kept, 0, 0, 0",
						pass, mode, failed, kept, attempts, prefetches, an.worker.unknown.Load())
				}
				workerSQL(t, an.a.db, `UPDATE `+journalTable+` SET not_before = NULL WHERE kind='session' AND ref=$1`, ref)
			}
			parkDrain(t, an, 5)
			parked := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, ref)
			kept := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref)
			if parked != 1 || kept != 0 || prefetches != 0 {
				t.Fatalf("after the reads came back: parked=%d journal=%d prefetches=%d, want 1, 0, 0", parked, kept, prefetches)
			}
			t.Logf("%s: %d passes kept with no failed row, attempt or prefetch; then parked:size, journal 0, prefetches 0", mode, passes)
		})
	}
}

// Item 2: a size-read stall keeps fairness without retry allowances. The slow session's exact
// prefix is blocked for its whole budget every pass, past the deadline allowance. Each pass a
// fresh healthy session and a later class's unit (proxy) still run, status lists the session
// class as stalled while the slow one waits, and the slow session is never dead-lettered; once
// the reads work it extracts and the stall clears.
func TestWorkerSizeStallKeepsFairnessPastDeadlineLimit(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	an.worker.limits = &l
	slow := parkIngest(t, a, "r4-fair-slow", 2)
	parkDrain(t, an, 5)
	l.parkMessages = 3
	l.expensive, l.extended = 400*time.Millisecond, 600*time.Millisecond
	parkIngest(t, a, "r4-fair-slow", 5) // 3 past a stored 2: needs the exact prefix
	pass, locking, slowSeen, proxyRuns := 0, true, false, 0
	var releases []chan struct{}
	an.worker.hook = func(ctx context.Context, stage string) error {
		switch stage {
		case "work_proxy":
			proxyRuns++
			return errors.New("synthetic proxy unit")
		case "work_session":
			dl, _ := ctx.Deadline()
			// Pass 1: the slow session is selected first. Later: only it runs on the extended
			// budget, as a known staller.
			if locking && (pass == 1 && !slowSeen || time.Until(dl) > 500*time.Millisecond) {
				slowSeen = true
				release := r4Lock(t, an.db, "messages")
				done := make(chan struct{})
				go func() { <-ctx.Done(); release(); close(done) }()
				releases = append(releases, done)
			}
		}
		return nil
	}
	const passes = 5 // past 3 deadline deferrals
	for pass = 1; pass <= passes; pass++ {
		slowSeen = false
		healthy := parkIngest(t, a, fmt.Sprintf("r4-fair-healthy-%d", pass), 2)
		queueWork(t, an, "proxy", fmt.Sprintf("r4-fair-proxy-%d", pass), 0)
		before := proxyRuns
		_, err := an.step()
		for _, done := range releases {
			<-done
		}
		releases = nil
		if err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1 AND messages=2`, healthy) != 1 {
			t.Fatalf("pass %d: the healthy session didn't run", pass)
		}
		if proxyRuns != before+1 {
			t.Fatalf("pass %d: the later class ran %d units, want 1", pass, proxyRuns-before)
		}
		failed := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1`, slow)
		kept := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, slow)
		if failed != 0 || kept == 0 {
			t.Fatalf("pass %d: slow session failed rows=%d journal=%d, want 0 and kept", pass, failed, kept)
		}
		stalls, _ := parkStatus(t, a)["stalled_classes"].([]map[string]any)
		if len(stalls) != 1 || stalls[0]["kind"] != "session" {
			t.Fatalf("pass %d: stalled_classes=%v, want session", pass, stalls)
		}
		workerSQL(t, an.a.db, `UPDATE `+journalTable+` SET not_before = NULL WHERE kind='session' AND ref=$1`, slow)
	}
	locking = false
	parkDrain(t, an, 5)
	if n := workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1 AND messages=5`, slow); n != 1 {
		t.Fatal("slow session didn't extract once its reads worked")
	}
	cleared, _ := parkStatus(t, a)["stalled_classes"].([]map[string]any)
	for _, st := range cleared {
		if st["kind"] == "session" {
			t.Fatalf("session stall not cleared after recovery: %v", st)
		}
	}
	t.Logf("%d passes: healthy and proxy ran each pass, slow session kept and listed stalled; then extracted and cleared", passes)
}

// Item 3: size is judged before the exhausted-deadline shortcut. The session used up its
// extraction allowance (3 deadline deferrals, dead-lettered with work:timeout); then message 2
// is edited, so 4 messages are pending while the count stays 5 (cap 3). It must park, not take
// another work:timeout. When that size read fails, it defers (item 1).
func TestWorkerSizeCheckedBeforeExhaustedShortcut(t *testing.T) {
	for _, mode := range []string{"parks", "read_fails"} {
		t.Run(mode, func(t *testing.T) {
			a, an := openTestAnalytics(t)
			t.Cleanup(an.cancel)
			l := defaultWorkerLimits
			an.worker.limits = &l
			ref := parkIngest(t, a, "r4-exhausted", 5)
			parkDrain(t, an, 5)
			l.parkMessages = 3
			l.expensive, l.extended = 100*time.Millisecond, 100*time.Millisecond
			stall, prefetches := true, 0
			an.worker.hook = func(ctx context.Context, stage string) error {
				switch stage {
				case "work_session":
					if stall {
						<-ctx.Done()
						return ctx.Err()
					}
				case "prefetch_session":
					prefetches++
				}
				return nil
			}
			e := queueWork(t, an, "session", ref, 0)
			for i := 0; i < l.deadlineDeferrals; i++ {
				if _, err := an.step(); err != nil {
					t.Fatal(err)
				}
				workerSQL(t, an.a.db, `UPDATE `+journalTable+` SET not_before = NULL WHERE id=$1`, e.id)
			}
			if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1`, ref); n != 1 {
				t.Fatalf("extraction allowance not used up: %d failed rows, want the one dead-letter", n)
			}
			stall = false
			r4IngestEdited(t, a, "r4-exhausted", 5, 2)
			if mode == "parks" {
				if _, err := an.step(); err != nil {
					t.Fatal(err)
				}
			} else {
				release := r4Lock(t, an.db, "messages")
				_, err := an.step()
				release()
				if err != nil {
					t.Fatal(err)
				}
			}
			rows := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1`, ref)
			parked := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, ref)
			kept := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref)
			attempts := workerCount(t, an, `SELECT coalesce(max(attempts),0) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref)
			if mode == "parks" && (parked != 1 || kept != 0 || prefetches != 0) {
				t.Fatalf("exhausted allowance, 4 pending over cap 3: failed rows=%d parked=%d journal=%d prefetches=%d, want parked 1, journal 0, prefetches 0",
					rows, parked, kept, prefetches)
			}
			if mode == "read_fails" && (rows != 1 || kept == 0 || attempts != 0 || prefetches != 0) {
				t.Fatalf("exhausted allowance, size read blocked: failed rows=%d journal=%d attempts=%d prefetches=%d, want 1 (the old dead-letter), kept, 0, 0",
					rows, kept, attempts, prefetches)
			}
			t.Logf("%s: failed rows=%d parked=%d journal=%d prefetches=%d", mode, rows, parked, kept, prefetches)
		})
	}
}

// Item 4: an unpark's exemption is used once, at the cap decision, whatever follows. After one
// unpark (with a duplicate journal row queued beside it) the unit bypasses the cap once and
// then meets a deferral, an extraction failure, an unknown commit or a failed acknowledgment.
// The session then grows past the cap again: the next passes park it, with one parked record
// and no bypass. A second explicit unpark allows one more attempt, which extracts it. A
// restart (the in-memory exemption lost) before the unit runs parks it again.
func TestWorkerUnparkExemptionUsedOnce(t *testing.T) {
	for _, outcome := range []string{"deferral", "extraction_failure", "unknown_commit", "ack_failure", "restart"} {
		t.Run(outcome, func(t *testing.T) {
			a, an := openTestAnalytics(t)
			t.Cleanup(an.cancel)
			l := defaultWorkerLimits
			l.parkMessages = 3
			an.worker.limits = &l
			prefetches, armed := 0, false
			an.worker.hook = func(_ context.Context, stage string) error {
				switch stage {
				case "prefetch_session":
					prefetches++
					if armed && outcome == "deferral" {
						armed = false
						return context.DeadlineExceeded
					}
					if armed && outcome == "extraction_failure" {
						armed = false
						return errors.New("synthetic extraction failure")
					}
				case "unit_committed":
					if armed && outcome == "unknown_commit" {
						armed = false
						return errors.New("synthetic lost commit reply")
					}
				case "sql_ack":
					if armed && outcome == "ack_failure" {
						armed = false
						return errors.New("synthetic acknowledgment failure")
					}
				}
				return nil
			}
			ref := parkIngest(t, a, "r4-unpark-once", 5)
			parkDrain(t, an, 5)
			if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, ref); n != 1 || prefetches != 0 {
				t.Fatalf("first park: %d records, %d prefetches", n, prefetches)
			}
			if _, err := a.AnalyticsUnpark(context.Background(), []string{ref}); err != nil {
				t.Fatal(err)
			}
			queueWork(t, an, "session", ref, 0) // a duplicate row for the same ref
			if outcome == "restart" {
				an.worker.refs = nil // a restart drops every in-memory ref record, the exemption included
			} else {
				armed = true
				_, err := an.step()
				if err != nil && outcome != "ack_failure" {
					t.Fatal(err)
				}
				if armed || prefetches != 1 {
					t.Fatalf("unparked unit: injected=%v prefetches=%d, want the one bypass", !armed, prefetches)
				}
			}
			bypasses := prefetches
			parkIngest(t, a, "r4-unpark-once", 10) // past the cap again, whatever landed
			workerSQL(t, an.a.db, `UPDATE `+journalTable+` SET not_before = NULL WHERE kind='session' AND ref=$1`, ref)
			parkDrain(t, an, 5)
			parked := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, ref)
			kept := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref)
			if prefetches != bypasses || parked != 1 || kept != 0 {
				t.Fatalf("after %s: prefetches=%d (was %d) parked records=%d journal=%d, want no new bypass, 1 record, 0",
					outcome, prefetches, bypasses, parked, kept)
			}
			if _, err := a.AnalyticsUnpark(context.Background(), []string{ref}); err != nil {
				t.Fatal(err)
			}
			parkDrain(t, an, 5)
			if prefetches != bypasses+1 || workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1 AND messages=10`, ref) != 1 {
				t.Fatalf("second unpark: prefetches=%d (was %d), want one more attempt that extracts", prefetches, bypasses)
			}
			if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1`, ref); n != 0 {
				t.Fatalf("extracted session kept %d failed rows", n)
			}
			t.Logf("%s: bypassed %d time(s), parked again with 1 record, second unpark extracted", outcome, bypasses)
		})
	}
}

// Item 5: the full backfill's cleanup keeps a row the worker turned parked meanwhile. A
// terminal record (work:timeout) whose acknowledgment failed leaves its journal row; backfill
// selects it for replay, and before its cleanup the worker parks that same journal id (the
// record upserted to parked:size). The cleanup must leave it.
func TestBackfillKeepsRowTurnedParked(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	l.parkMessages = 3
	an.worker.limits = &l
	ref := parkIngest(t, a, "r4-turned-parked", 5)
	workerSQL(t, a.db, `DELETE FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref)
	j := queueWork(t, an, "session", ref, 0)
	workerSQL(t, an.db, `INSERT INTO failed (journal_id, kind, ref, error) VALUES ($1, 'session', $2, 'work:timeout')`, j.id, ref)
	release := r4Lock(t, a.db, schema+".threads") // backfill waits here, after its failed-row scan
	done := make(chan error, 1)
	go func() {
		_, err := a.AnalyticsBackfill(context.Background())
		done <- err
	}()
	if ok, err := r4WaitLocked(a.db, "SELECT id FROM "+schema+".threads%", false); err != nil || !ok {
		release()
		t.Fatalf("backfill never reached its threads scan: %v", err)
	}
	_, errS := an.step()
	var turned string
	_ = an.db.QueryRow(`SELECT error FROM failed WHERE journal_id=$1`, j.id).Scan(&turned)
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if errS != nil {
		t.Fatal(errS)
	}
	if turned != "parked:size" {
		t.Fatalf("worker didn't park journal id %d in the window: error=%q", j.id, turned)
	}
	var after string
	if err := an.db.QueryRow(`SELECT error FROM failed WHERE journal_id=$1`, j.id).Scan(&after); err != nil || after != "parked:size" {
		t.Fatalf("backfill cleanup removed the row the worker turned parked: error=%q (%v)", after, err)
	}
	t.Logf("journal id %d: work:timeout scanned, parked:size upserted in the window, kept by the cleanup", j.id)
}
