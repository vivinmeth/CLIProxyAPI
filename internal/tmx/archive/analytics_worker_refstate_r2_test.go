package archive

import (
	"context"
	"errors"
	"testing"
	"time"
)

// FLT-1279 Sol v2 round 2. This file uses only APIs present on af17d2d96 (settings go through
// the environment), so the same file runs there, where both tests fail. Both need the two
// throwaway databases documented in AGENTS.TMX.md (TMX_REQUESTLOG_TEST_DSN,
// TMX_ANALYTICS_TEST_DSN).

// r2Orphan makes Sol's trigger: a session times out once, then completes, and its
// acknowledgment commits while both the reply and the readback fail, so its record stays queued
// with its entries gone. It returns the session's ref.
func r2Orphan(t *testing.T, a *Archive, an *analytics, external string) string {
	t.Helper()
	l := an.worker.limits
	expensive, extended := l.expensive, l.extended
	ref := parkIngest(t, a, external, 3)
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
	l.expensive, l.extended = expensive, extended
	workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE kind='session' AND ref=$1`, ref)
	an.worker.hook = func(_ context.Context, stage string) error {
		switch stage {
		case "primary_committed":
			return &unknownCommit{errors.New("synthetic lost reply")}
		case "ack_readback":
			return errors.New("synthetic readback failure")
		}
		return nil
	}
	if _, err := an.step(); err == nil {
		t.Fatal("the lost reply did not fail the finalize")
	}
	an.worker.hook = nil
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref); n != 0 {
		t.Fatalf("journal holds %d session entries after the COMMIT landed, want 0", n)
	}
	if n := an.worker.refCount(); n != 1 {
		t.Fatalf("%d ref records after the lost reply and readback, want 1", n)
	}
	return ref
}

// (a) Sol's S3 trigger: a record whose acknowledgment never applied, then a pass with unrelated
// raw work while analytics' failed table is locked. The record check must give up on its own
// short deadline (200ms here), never the pass's budget (3s here), and leave the record for a
// later pass. On af17d2d96 the raw unit waited out the whole pass budget.
func TestWorkerRefCheckNeverHoldsUpRawWork(t *testing.T) {
	t.Setenv("TMX_ANALYTICS_REF_CHECK_TIMEOUT", "200ms")
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := workerLimitsFromEnv()
	l.legacy = 3 * time.Second
	an.worker.limits = &l
	r2Orphan(t, a, an, "r2-orphan")
	queueWork(t, an, "request", "987654321", 0)
	var start time.Time
	waited := time.Duration(-1)
	an.worker.hook = func(_ context.Context, stage string) error {
		if stage == "work_request" && waited < 0 {
			waited = time.Since(start)
		}
		return nil
	}
	release := r4Lock(t, an.db, "failed")
	start = time.Now()
	_, err := an.step()
	release()
	an.worker.hook = nil
	if err != nil {
		t.Fatal(err)
	}
	if waited < 0 {
		t.Fatal("the raw unit never ran")
	}
	if waited >= time.Second {
		t.Fatalf("raw work waited %v behind the record check, want under 1s (its own deadline is 200ms, the pass budget 3s)", waited)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='request' AND ref='987654321'`); n != 0 {
		t.Fatalf("the raw entry is still queued (%d)", n)
	}
	if n := an.worker.refCount(); n != 1 {
		t.Fatalf("%d ref records after the check timed out, want 1 (unchanged)", n)
	}
	// The lock gone, the next pass settles the record.
	if _, err = an.step(); err != nil {
		t.Fatal(err)
	}
	if records, unqueued := r1Records(t, a); records != "0" || unqueued != "0" {
		t.Fatalf("after the lock: ref_records=%s ref_records_unqueued=%s, want 0 and 0", records, unqueued)
	}
	t.Logf("raw work started %v into the pass with failed locked; the record settled on the next pass", waited.Round(time.Millisecond))
}

// r2Seed puts a record whose latest run held ids, as settleRun leaves it, open and queued.
func r2Seed(an *analytics, key journalRef, ids ...int64) {
	an.worker.refMu.Lock()
	defer an.worker.refMu.Unlock()
	if an.worker.refs == nil {
		an.worker.refs = map[journalRef]*refState{}
	}
	now := time.Now()
	an.worker.refs[key] = &refState{deadlines: 1, queued: true, ids: ids, since: now, at: now}
}

func r2Held(an *analytics, keys []journalRef) (held int) {
	an.worker.refMu.Lock()
	defer an.worker.refMu.Unlock()
	for _, k := range keys {
		if an.worker.refs[k] != nil {
			held++
		}
	}
	return held
}

// (b) With more records than the batch (2 here), each pass checks at most a batch, resuming
// after the last record it checked, so every record is checked within ceil(records/batch)
// passes. Records whose entries are still queued are never settled. On af17d2d96 one pass read
// and settled every record at once.
func TestWorkerRefCheckBatchesFairly(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		name := "only_gone"
		if mixed {
			name = "mixed"
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv("TMX_ANALYTICS_REF_CHECK_BATCH", "2")
			_, an := openTestAnalytics(t)
			t.Cleanup(an.cancel)
			l := workerLimitsFromEnv()
			an.worker.limits = &l
			const batch = 2
			// Entry IDs that were never in the journal: their acknowledgment landed long ago.
			var gone, present []journalRef
			for i, ref := range []string{"r2-a", "r2-c", "r2-d", "r2-f", "r2-h"} {
				key := journalRef{"thread", ref}
				gone = append(gone, key)
				r2Seed(an, key, int64(1)<<40+int64(i))
			}
			if mixed {
				// Records whose entries are still queued (not due, so no pass selects them).
				for _, ref := range []string{"r2-b", "r2-e", "r2-g"} {
					key := journalRef{"thread", ref}
					present = append(present, key)
					e := queueWork(t, an, "thread", ref, 0)
					workerSQL(t, an.a.db, `UPDATE `+journalTable+` SET not_before=now()+interval '1 day' WHERE id=$1`, e.id)
					r2Seed(an, key, e.id)
				}
			}
			total := len(gone) + len(present)
			passes := (total + batch - 1) / batch
			left := len(gone)
			for pass := 1; pass <= passes; pass++ {
				if _, err := an.step(); err != nil {
					t.Fatal(err)
				}
				now := r2Held(an, gone)
				if settled := left - now; settled > batch {
					t.Fatalf("pass %d settled %d records, want at most the batch (%d)", pass, settled, batch)
				}
				if !mixed {
					if want := max(len(gone)-pass*batch, 0); now != want {
						t.Fatalf("pass %d: %d of %d records left, want %d", pass, now, len(gone), want)
					}
				}
				left = now
			}
			if left != 0 {
				t.Fatalf("%d of %d settleable records still held after %d passes (ceil(%d/%d))", left, len(gone), passes, total, batch)
			}
			if n := r2Held(an, present); n != len(present) {
				t.Fatalf("%d of %d records with queued entries kept, want all", n, len(present))
			}
			t.Logf("%s: %d records, batch %d: all %d settleable ones settled within %d passes, at most %d a pass",
				name, total, batch, len(gone), passes, batch)
		})
	}
}
