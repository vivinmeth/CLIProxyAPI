package archive

import (
	"context"
	"testing"
	"time"
)

func TestWorkerDeadlineBudgetAndExclusions(t *testing.T) {
	for _, tc := range []struct {
		name                                                    string
		kind                                                    string
		err                                                     error
		unitExpired, parentExpired, stopping, lifecycleCanceled bool
		wantCount                                               int
	}{
		{name: "own_deadline", kind: "session", err: context.DeadlineExceeded, unitExpired: true, wantCount: 1},
		{name: "proxy_deadline", kind: "proxy", err: context.DeadlineExceeded, unitExpired: true, wantCount: 1},
		{name: "parent_deadline", kind: "session", err: context.DeadlineExceeded, unitExpired: true, parentExpired: true},
		{name: "stop", kind: "session", err: context.DeadlineExceeded, unitExpired: true, stopping: true},
		{name: "lifecycle_cancel", kind: "session", err: context.DeadlineExceeded, unitExpired: true, lifecycleCanceled: true},
		{name: "foreign_deadline_error", kind: "session", err: context.DeadlineExceeded},
		{name: "canceled", kind: "session", err: context.Canceled},
		{name: "unknown_commit", kind: "session", err: &unknownCommit{context.DeadlineExceeded}, unitExpired: true},
		{name: "raw_deadline", kind: "request", err: context.DeadlineExceeded, unitExpired: true},
		{name: "legacy_deadline", kind: "requests_truncate", err: context.DeadlineExceeded, unitExpired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := defaultWorkerLimits
			an := &analytics{ctx: context.Background()}
			an.worker.limits = &l
			if tc.lifecycleCanceled {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				an.ctx = ctx
			}
			an.worker.stopping.Store(tc.stopping)
			unitCtx := &workerDeadlineContext{Context: context.Background(), done: make(chan struct{})}
			parent := &workerDeadlineContext{Context: context.Background(), done: make(chan struct{})}
			an.worker.hook = func(context.Context, string) error {
				if tc.unitExpired {
					unitCtx.expire()
				}
				if tc.parentExpired {
					parent.expire()
				}
				return tc.err
			}
			u := &journalUnit{entries: []journalEntry{{kind: tc.kind, ref: "ref"}}, parent: parent}
			if got := an.unitBudget(u); got != l.expensive {
				t.Fatalf("initial budget %v", got)
			}
			an.executeUnit(unitCtx, u)
			if got := an.worker.deadlineDeferrals[journalRef{tc.kind, "ref"}]; got != tc.wantCount {
				t.Fatalf("deadline count=%d, want %d", got, tc.wantCount)
			}
			wantBudget := l.expensive
			if tc.wantCount > 0 {
				wantBudget = l.extended
			}
			if got := an.unitBudget(u); got != wantBudget {
				t.Fatalf("retry budget=%v, want %v", got, wantBudget)
			}
			other := &journalUnit{entries: []journalEntry{{kind: tc.kind, ref: "other"}}}
			if got := an.unitBudget(other); got != l.expensive {
				t.Fatal("one ref changed another ref's budget")
			}
			other.entries[0].kind, other.entries[0].ref = "thread", "ref"
			if got := an.unitBudget(other); got != l.expensive {
				t.Fatal("one kind changed another kind's budget")
			}
		})
	}
}

func TestWorkerDeadlineConfiguredCeiling(t *testing.T) {
	for _, cap := range []int{1, 2, 4} {
		l := defaultWorkerLimits
		l.deadlineDeferrals = cap
		an := &analytics{ctx: context.Background()}
		an.worker.limits = &l
		var ctx *workerDeadlineContext
		an.worker.hook = func(context.Context, string) error {
			ctx.expire()
			return ctx.Err()
		}
		for try := 1; try <= cap; try++ {
			ctx = &workerDeadlineContext{Context: context.Background(), done: make(chan struct{})}
			u := &journalUnit{entries: []journalEntry{{kind: "proxy", ref: "configured-cap"}}}
			an.executeUnit(ctx, u)
			if u.deadlineExhausted != (try == cap) {
				t.Fatalf("configured cap %d, try %d: exhausted=%v", cap, try, u.deadlineExhausted)
			}
		}
	}
}

func TestWorkerDeadlineConfig(t *testing.T) {
	for _, tc := range []struct {
		name, expensive, extended, cap string
		wantExpensive, wantExtended    time.Duration
		wantCap                        int
	}{
		{"defaults", "", "", "", 30 * time.Second, 5 * time.Minute, 3},
		{"custom", "2s", "20s", "4", 2 * time.Second, 20 * time.Second, 4},
		{"invalid", "bad", "-1s", "0", 30 * time.Second, 5 * time.Minute, 3},
		{"bounds", "30m", "31m", "101", 30 * time.Second, 5 * time.Minute, 3},
		{"ensure_larger", "6m", "5m", "1", 6 * time.Minute, 30 * time.Minute, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TMX_ANALYTICS_EXPENSIVE_TIMEOUT", tc.expensive)
			t.Setenv("TMX_ANALYTICS_EXTENDED_TIMEOUT", tc.extended)
			t.Setenv("TMX_ANALYTICS_DEADLINE_DEFERRALS", tc.cap)
			l := workerLimitsFromEnv()
			if l.expensive != tc.wantExpensive || l.extended != tc.wantExtended || l.deadlineDeferrals != tc.wantCap {
				t.Fatalf("limits=%+v", l)
			}
		})
	}
}

// Optional real-DB proof: two throwaway DSNs, as documented in AGENTS.TMX.md. Timers are
// already expired at creation, so the test never depends on wall-clock scheduling or sleeps.
func TestWorkerSessionDeadlineDeferralsPersistFailed(t *testing.T) {
	a, an := openTestAnalytics(t)
	l := defaultWorkerLimits
	l.expensive, l.extended = -time.Second, -time.Second
	an.worker.limits = &l
	t.Cleanup(an.cancel)
	in := SessionIngest{Harness: "claude-code", ExternalID: "deadline-source", Messages: []MessageIngest{
		{ExternalID: "m1", Seq: 1, Role: "user", Message: []byte(`{"role":"user","content":"source remains"}`)},
	}}
	if _, err := a.IngestSession(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	var id int64
	if err := a.db.QueryRow(`SELECT id FROM ` + journalTable + ` WHERE kind='session'`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	an.worker.hook = func(ctx context.Context, stage string) error {
		if stage == "work_session" {
			return ctx.Err()
		}
		return nil
	}
	for try := 1; try <= l.deadlineDeferrals; try++ {
		workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE id=$1`, id)
		if _, err := an.step(); err != nil {
			t.Fatal(err)
		}
		if try < l.deadlineDeferrals {
			if attempts, deferred := queueState(t, an, id); attempts != 0 || !deferred {
				t.Fatal("deadline retry lost deferral semantics")
			}
		}
	}
	if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE journal_id=$1`, id); n != 1 {
		t.Fatal("terminal record missing")
	}
	if n := workerCount(t, an, `SELECT count(*) FROM `+journalTable+` WHERE id=$1`, id); n != 0 {
		t.Fatal("terminal journal row retained")
	}
	key := journalRef{"session", SessionKey(in.Harness, in.ExternalID)}
	if an.worker.deadlineDeferrals[key] != l.deadlineDeferrals {
		t.Fatal("terminal finalization lost its deadline cap")
	}
	var sources int
	if err := a.db.QueryRow(`SELECT count(*) FROM tmx_archive.sessions WHERE harness=$1 AND external_id=$2`, in.Harness, in.ExternalID).Scan(&sources); err != nil || sources != 1 {
		t.Fatalf("source not preserved: count=%d err=%v", sources, err)
	}
	if _, err := a.AnalyticsBackfill(context.Background()); err != nil {
		t.Fatal(err)
	}
	if an.worker.deadlineDeferrals[key] != 0 {
		t.Fatal("Backfill did not clear the replayed ref's deadline cap")
	}
}
