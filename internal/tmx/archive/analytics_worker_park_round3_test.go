package archive

import (
	"context"
	"errors"
	"testing"
	"time"
)

// FLT-1279 round 3 regressions. This file uses only APIs present on 135c918a8, so the same file
// runs there, where both tests fail. Both need the two throwaway databases documented in
// AGENTS.TMX.md (TMX_REQUESTLOG_TEST_DSN, TMX_ANALYTICS_TEST_DSN).

// B1: the cap holds on the message set extraction reads, not on the one the pass's first check
// saw. The session has 2 messages at the check; an earlier unit (a thread) ingests up to 5
// before the session's turn. It must be parked with nothing prefetched or written.
func TestWorkerCapHoldsOnSetExtractionReads(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	l.parkMessages = 3
	an.worker.limits = &l
	ref := parkIngest(t, a, "grows-mid-pass", 2)
	queueWork(t, an, "thread", "flt1279-r3-thread", 0)
	prefetches, grew := 0, false
	an.worker.hook = func(ctx context.Context, stage string) error {
		switch stage {
		case "work_thread":
			if !grew { // runs before the session class, after the size check
				grew = true
				parkIngest(t, a, "grows-mid-pass", 5)
			}
			return errors.New("synthetic thread unit")
		case "prefetch_session":
			prefetches++
		}
		return nil
	}
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	var source int
	if err := a.db.QueryRow(`SELECT count(*) FROM `+schema+`.session_messages WHERE session_id=$1`, ref).Scan(&source); err != nil {
		t.Fatal(err)
	}
	extracted := workerCount(t, an, `SELECT count(*) FROM messages WHERE session_id=$1`, ref)
	parked := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, ref)
	if !grew || prefetches != 0 || extracted != 0 || parked != 1 {
		t.Fatalf("cap=3 source-now=%d prefetches=%d extracted-messages=%d parked=%d, want prefetches=0 extracted-messages=0 parked=1",
			source, prefetches, extracted, parked)
	}
	// The ingest's own journal entry comes next pass: acknowledged again, no new record.
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref); n != 0 {
		t.Fatalf("parked session still holds %d journal entries", n)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, ref); prefetches != 0 || n != 1 {
		t.Fatalf("second pass: prefetches=%d parked records=%d, want 0 and 1", prefetches, n)
	}
	t.Logf("cap=3 source-now=%d prefetches=0 extracted-messages=0 parked=1", source)
}

// S1: a session whose exact-prefix read keeps timing out must not hold back the next one's read
// pass after pass. Both sessions grew by 3 past a stored copy of 2 (cap 3), so each needs the
// exact prefix. Each pass, the analytics messages table is locked for 600ms: the first session's
// read waits on it until its deadline. With one 400ms deadline for every check in the pass, the
// healthy session finds it spent and defers, every pass, in the same order. With a budget per
// read, the first times out on its own and the healthy one reads once the lock goes.
func TestWorkerPrefixReadFairAcrossPasses(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	an.worker.limits = &l
	slow := parkIngest(t, a, "slow-prefix", 2)
	healthy := parkIngest(t, a, "healthy-prefix", 2)
	parkDrain(t, an, 5)
	if n := workerCount(t, an, `SELECT count(*) FROM sessions WHERE id = ANY($1::text[]) AND messages = 2`, pgTextArray([]string{slow, healthy})); n != 2 {
		t.Fatalf("first extraction: %d of 2 sessions hold 2 messages", n)
	}
	l.parkMessages = 3
	l.sizeCheck, l.expensive, l.extended = 400*time.Millisecond, 400*time.Millisecond, 400*time.Millisecond
	parkIngest(t, a, "slow-prefix", 5) // selected first
	parkIngest(t, a, "healthy-prefix", 5)
	const passes = 3
	for pass := 1; pass <= passes; pass++ {
		tx, err := an.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err = tx.Exec(`LOCK TABLE messages IN ACCESS EXCLUSIVE MODE`); err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		released := make(chan struct{})
		time.AfterFunc(600*time.Millisecond, func() { _ = tx.Rollback(); close(released) })
		_, errS := an.step()
		<-released
		if errS != nil {
			t.Fatal(errS)
		}
		if workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1 AND messages = 5`, healthy) == 1 {
			t.Logf("healthy session read and extracted in pass %d of %d", pass, passes)
			return
		}
		// Due again at once, in the same selection order.
		workerSQL(t, an.a.db, `UPDATE `+journalTable+` SET not_before = NULL WHERE kind = 'session'`)
	}
	t.Fatalf("healthy session not extracted in %d passes: the slow session's exact-prefix read spent every pass's check first", passes)
}
