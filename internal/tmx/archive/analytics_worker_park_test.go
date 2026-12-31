package archive

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestWorkerParkConfig(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  int
	}{
		{"", defaultParkMessages}, {"50", 50}, {" 7 ", 7}, {"0", defaultParkMessages}, {"-1", defaultParkMessages},
		{"lots", defaultParkMessages}, {"10000001", defaultParkMessages}, {"10000000", maxParkMessages},
	} {
		t.Setenv("TMX_ANALYTICS_SESSION_PARK_MESSAGES", tc.value)
		if got := workerLimitsFromEnv().parkMessages; got != tc.want {
			t.Fatalf("TMX_ANALYTICS_SESSION_PARK_MESSAGES=%q: cap %d, want %d", tc.value, got, tc.want)
		}
	}
}

func parkStatus(t *testing.T, a *Archive) map[string]any {
	t.Helper()
	st, err := a.AnalyticsStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// parkDrain runs steps until one finds no work (at most n).
func parkDrain(t *testing.T, an *analytics, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		more, err := an.step()
		if err != nil {
			t.Fatal(err)
		}
		if !more {
			return
		}
	}
}

// A parked session comes back only through an explicit unpark: status counts it, a full
// backfill keeps its record and re-parks it without a new one, and an unpark extracts it once
// (skipping the size check), after which the usual cleanup removes the parked record.
func TestWorkerUnparkReplaysParkedSession(t *testing.T) {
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
	ref := parkIngest(t, a, "giant", 5)
	parkDrain(t, an, 5)
	st := parkStatus(t, a)
	if st["parked_sessions"] != int64(1) || st["sessions_parked"] != int64(1) || st["session_park_messages"] != 3 || prefetches != 0 {
		t.Fatalf("after parking: parked_sessions=%v sessions_parked=%v cap=%v prefetches=%d",
			st["parked_sessions"], st["sessions_parked"], st["session_park_messages"], prefetches)
	}

	if _, err := a.AnalyticsBackfill(context.Background()); err != nil {
		t.Fatal(err)
	}
	parkDrain(t, an, 20)
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE kind='session' AND ref=$1 AND error='parked:size'`, ref); n != 1 {
		t.Fatalf("backfill changed the parked record: %d rows, want 1", n)
	}
	if workerCount(t, an, `SELECT count(*) FROM sessions WHERE id=$1`, ref) != 0 || prefetches != 0 {
		t.Fatal("backfill brought a parked session back")
	}

	other := parkIngest(t, a, "other-giant", 4)
	parkDrain(t, an, 5)
	res, err := a.AnalyticsUnpark(context.Background(), []string{ref})
	if err != nil {
		t.Fatal(err)
	}
	if res.Unparked != 1 || len(res.Refs) != 1 || res.Refs[0] != ref {
		t.Fatalf("unpark result %+v", res)
	}
	parkDrain(t, an, 5)
	if prefetches != 1 {
		t.Fatalf("unparked session prefetched %d times, want 1", prefetches)
	}
	if n := workerCount(t, an, `SELECT messages FROM sessions WHERE id=$1`, ref); n != 5 {
		t.Fatalf("unparked session extracted with %d messages, want 5", n)
	}
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE kind='session' AND ref=$1`, ref); n != 0 {
		t.Fatalf("extracted session kept %d failed rows", n)
	}
	if an.worker.unparked[ref] {
		t.Fatal("unpark skip outlived the extraction")
	}
	if st = parkStatus(t, a); st["parked_sessions"] != int64(1) {
		t.Fatalf("other parked session: parked_sessions=%v, want 1", st["parked_sessions"])
	}
	// The skip was for one ref: the other is still parked.
	if workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, other) != 1 {
		t.Fatal("unpark of one ref changed another")
	}
	res, err = a.AnalyticsUnpark(context.Background(), nil)
	if err != nil || res.Unparked != 1 {
		t.Fatalf("unpark all: %+v %v", res, err)
	}
	parkDrain(t, an, 5)
	if st = parkStatus(t, a); st["parked_sessions"] != int64(0) {
		t.Fatalf("after unpark all: parked_sessions=%v", st["parked_sessions"])
	}
}

// Pending work is the messages after the prefix analytics already holds unchanged, not the
// session's size: a large session that grows a little is extracted, one that grows past the cap
// is parked.
func TestWorkerParkCountsOnlyPendingMessages(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	an.worker.limits = &l
	ref := parkIngest(t, a, "growing", 5)
	parkDrain(t, an, 5)
	if n := workerCount(t, an, `SELECT messages FROM sessions WHERE id=$1`, ref); n != 5 {
		t.Fatalf("first extraction: %d messages", n)
	}
	l.parkMessages = 3
	parkIngest(t, a, "growing", 7) // 2 pending: under the cap although 7 > 3
	parkDrain(t, an, 5)
	if n := workerCount(t, an, `SELECT messages FROM sessions WHERE id=$1`, ref); n != 7 {
		t.Fatalf("small growth of a large session: %d messages, want 7 (not parked)", n)
	}
	// One more message, but the second one changed: the unchanged prefix is 1, so 7 messages
	// are pending although the session grew by one (the exact prefix, not the stored count).
	in := SessionIngest{Harness: "claude-code", ExternalID: "growing"}
	for i := 1; i <= 8; i++ {
		body := fmt.Sprintf(`{"role":"user","content":"message %d"}`, i)
		if i == 2 {
			body = `{"role":"user","content":"message 2, edited"}`
		}
		in.Messages = append(in.Messages, MessageIngest{ExternalID: fmt.Sprintf("m%d", i), Seq: int64(i), Role: "user", Message: []byte(body)})
	}
	if _, err := a.IngestSession(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	parkPending := 0
	if msgs, _, err := an.importedMessages(context.Background(), ref); err == nil {
		first, _ := an.unchangedPrefix(context.Background(), ref, msgs)
		parkPending = len(msgs) - first
	}
	parkDrain(t, an, 5)
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, ref); n != 1 {
		t.Fatalf("rewrite past the cap (pending %d): %d parked records, want 1", parkPending, n)
	}
	if n := workerCount(t, an, `SELECT messages FROM sessions WHERE id=$1`, ref); n != 7 {
		t.Fatalf("parked session's stored copy changed: %d messages, want 7 kept", n)
	}

	// Never extracted and over the cap by its total alone: parked without the exact read.
	giant := parkIngest(t, a, "never-extracted", 9)
	parkDrain(t, an, 5)
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, giant); n != 1 {
		t.Fatalf("never-extracted session over the cap: %d parked records, want 1", n)
	}
}

// A unit that used its whole budget before runs after the fresh units of its class, and
// status names the stalled class while it holds units, then clears it.
func TestWorkerStalledUnitRunsAfterFreshUnits(t *testing.T) {
	a, an := openTestAnalytics(t)
	t.Cleanup(an.cancel)
	l := defaultWorkerLimits
	l.legacy, l.expensive, l.extended = 3*time.Second, 100*time.Millisecond, time.Second
	an.worker.limits = &l
	var mu sync.Mutex
	var order []string
	mode := "stall"
	an.worker.hook = func(ctx context.Context, stage string) error {
		if stage != "work_session" {
			return nil
		}
		mu.Lock()
		m := mode
		mu.Unlock()
		dl, _ := ctx.Deadline()
		// Only the staller runs on the extended budget, so the budget tells the units apart.
		if m == "stall" || m == "order" && time.Until(dl) > 500*time.Millisecond {
			order = append(order, "staller")
			<-ctx.Done()
			return ctx.Err()
		}
		order = append(order, "fresh")
		return nil
	}
	staller := queueWork(t, an, "session", "claude-code:staller", 0)
	start := time.Now()
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	st := parkStatus(t, a)
	stalls, _ := st["stalled_classes"].([]map[string]any)
	if len(stalls) != 1 || stalls[0]["kind"] != "session" || stalls[0]["held_units"] != 1 || stalls[0]["journal_entries"] != int64(1) {
		t.Fatalf("stalled_classes after a stall: %v", st["stalled_classes"])
	}
	since, _ := stalls[0]["since"].(time.Time)
	if since.Before(start.Add(-time.Second)) || since.After(time.Now()) {
		t.Fatalf("stall since %v, pass started %v", since, start)
	}

	workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE id=$1`, staller.id)
	fresh := queueWork(t, an, "session", "claude-code:fresh", 0)
	mu.Lock()
	mode, order = "order", nil
	mu.Unlock()
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	if len(order) != 2 || order[0] != "fresh" || order[1] != "staller" {
		t.Fatalf("run order %v, want the fresh unit before the earlier staller", order)
	}
	if workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE id=$1`, fresh.id) != 0 {
		t.Fatal("fresh unit not acknowledged")
	}
	st = parkStatus(t, a)
	stalls, _ = st["stalled_classes"].([]map[string]any)
	if len(stalls) != 1 || !stalls[0]["since"].(time.Time).Equal(since) {
		t.Fatalf("a stall carried on should keep its first time: %v", st["stalled_classes"])
	}
	if byKind, _ := st["journal_backlog_by_kind"].(map[string]int64); byKind["session"] != 1 {
		t.Fatalf("journal_backlog_by_kind=%v", st["journal_backlog_by_kind"])
	}

	workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE id=$1`, staller.id)
	mu.Lock()
	mode = "pass"
	mu.Unlock()
	if _, err := an.step(); err != nil {
		t.Fatal(err)
	}
	if st = parkStatus(t, a); len(st["stalled_classes"].([]map[string]any)) != 0 {
		t.Fatalf("stall not cleared after a clean pass: %v", st["stalled_classes"])
	}
}
