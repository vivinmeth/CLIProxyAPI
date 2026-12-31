package archive

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// FLT-1279 regressions. This file uses only APIs present on d51b21529 and 3870171f5, so the
// identical file runs against those bases, where both tests fail. Both need the two throwaway
// databases documented in AGENTS.TMX.md (TMX_REQUESTLOG_TEST_DSN, TMX_ANALYTICS_TEST_DSN).

// parkIngest stores an imported session of n messages and returns its ref.
func parkIngest(t *testing.T, a *Archive, external string, n int) string {
	t.Helper()
	in := SessionIngest{Harness: "claude-code", ExternalID: external}
	for i := 1; i <= n; i++ {
		in.Messages = append(in.Messages, MessageIngest{ExternalID: fmt.Sprintf("m%d", i), Seq: int64(i), Role: "user",
			Message: []byte(fmt.Sprintf(`{"role":"user","content":"message %d"}`, i))})
	}
	if _, err := a.IngestSession(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	return SessionKey(in.Harness, in.ExternalID)
}

// A session whose pending work is over the cap is parked before any prefetch: one failed row
// with error parked:size, its journal entry acknowledged, no work and no prefetch. Before
// FLT-1279 the same session ran, used its whole budget each time, deferred twice and then
// dead-lettered with work:timeout.
func TestWorkerParksOversizedSessionBeforePrefetch(t *testing.T) {
	t.Setenv("TMX_ANALYTICS_SESSION_PARK_MESSAGES", "3")
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := workerLimitsFromEnv()
	l.expensive, l.extended = 50*time.Millisecond, 100*time.Millisecond
	an.worker.limits = &l
	works, prefetches := 0, 0
	stall := true
	an.worker.hook = func(ctx context.Context, stage string) error {
		switch stage {
		case "work_session":
			works++
			if stall { // models a session that can't finish in either budget
				<-ctx.Done()
				return ctx.Err()
			}
		case "prefetch_session":
			prefetches++
		}
		return nil
	}
	ref := parkIngest(t, a, "oversized", 5)
	var id int64
	if err := a.db.QueryRow(`SELECT id FROM `+journalTable+` WHERE kind='session' AND ref=$1`, ref).Scan(&id); err != nil {
		t.Fatal(err)
	}
	var seen []string
	for try := 1; try <= l.deadlineDeferrals; try++ {
		if workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE id=$1`, id) == 0 {
			break
		}
		workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE id=$1`, id)
		if _, err := an.step(); err != nil {
			t.Fatal(err)
		}
		if workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE id=$1`, id) == 0 {
			seen = append(seen, "acknowledged")
		} else {
			seen = append(seen, "deferred")
		}
	}
	var failedErr string
	_ = an.db.QueryRow(`SELECT coalesce(string_agg(error, ','), '') FROM failed WHERE kind='session' AND ref=$1`, ref).Scan(&failedErr)
	if failedErr != "parked:size" || len(seen) != 1 || seen[0] != "acknowledged" {
		t.Fatalf("oversized session not parked: steps=%v failed error=%q works=%d prefetches=%d "+
			"(a unit that defers and then dead-letters with work:timeout is the bug)", seen, failedErr, works, prefetches)
	}
	if works != 0 || prefetches != 0 {
		t.Fatalf("parked session was worked on: works=%d prefetches=%d, want 0 and 0", works, prefetches)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1`, ref); n != 0 {
		t.Fatal("parked session was extracted")
	}
	var sourceMsgs int
	if err := a.db.QueryRow(`SELECT count(*) FROM tmx_archive.session_messages WHERE session_id=$1`, ref).Scan(&sourceMsgs); err != nil || sourceMsgs != 5 {
		t.Fatalf("archive source not preserved: %d messages, err=%v", sourceMsgs, err)
	}

	// The counter is live: a session under the cap is prefetched once and extracted.
	stall = false
	small := parkIngest(t, a, "small", 2)
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	if prefetches != 1 || workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1`, small) != 1 {
		t.Fatalf("session under the cap: prefetches=%d, want 1, and extracted", prefetches)
	}

	// Parked stays parked: new changes to the session are acknowledged with no new record and
	// no work, until an explicit unpark.
	before := works
	parkIngest(t, a, "oversized", 6)
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	if works != before || prefetches != 1 {
		t.Fatalf("parked session worked on again: works=%d (was %d) prefetches=%d", works, before, prefetches)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE kind='session' AND ref=$1`, ref); n != 1 {
		t.Fatalf("parked session has %d failed rows, want its one parked record", n)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session'`); n != 0 {
		t.Fatalf("%d session journal entries left, want 0 (acknowledged)", n)
	}
	t.Logf("steps=%v failed=%q works=0 prefetches(oversized)=0; small session prefetched once", seen, failedErr)
}

// A class that stalls (each of its units uses its whole budget) does not keep the units of the
// classes behind it from running in the same pass. Before FLT-1279 the session units used the
// whole shared budget and the proxy unit behind them never started.
func TestWorkerStalledClassDoesNotBlockLaterClasses(t *testing.T) {
	_, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := workerLimitsFromEnv()
	l.legacy, l.expensive, l.extended = 400*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond
	an.worker.limits = &l
	sessions, proxies := 0, 0
	an.worker.hook = func(ctx context.Context, stage string) error {
		switch stage {
		case "work_session":
			sessions++
			<-ctx.Done()
			return ctx.Err()
		case "work_proxy":
			proxies++
		}
		return nil
	}
	for i := 1; i <= 6; i++ {
		queueWork(t, an, "session", fmt.Sprintf("claude-code:stalled-%d", i), 0)
	}
	behind := queueWork(t, an, "proxy", "behind-the-stall", 0)
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	if proxies != 1 {
		t.Fatalf("proxy unit behind a stalled session class ran %d times, want 1 (session units run: %d)", proxies, sessions)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE id=$1`, behind.id); n != 0 {
		t.Fatal("proxy unit behind the stall was not acknowledged")
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE kind='session'`); n != 6 {
		t.Fatalf("stalled session units: %d journal entries, want all 6 kept", n)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM failed`); n != 0 {
		t.Fatalf("%d failed rows after one stalled pass, want 0", n)
	}
	t.Logf("session units run=%d of 6, proxy ran=%d", sessions, proxies)
}
