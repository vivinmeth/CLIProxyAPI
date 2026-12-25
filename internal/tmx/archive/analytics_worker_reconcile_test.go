package archive

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

// FLT-1216: a full request reconciliation has its own budget (reconcile), apart from the
// enclosing legacy budget, so a large table finishes once instead of deferring and restarting.

func TestWorkerReconcileBudgetConfig(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"", 2 * time.Hour},
		{"3h", 3 * time.Hour},
		{" 45m ", 45 * time.Minute},
		{"10m", 10 * time.Minute},
		{"24h", 24 * time.Hour},
		{"25h", 2 * time.Hour},
		{"bad", 2 * time.Hour},
		{"0s", 2 * time.Hour},
		{"-1s", 2 * time.Hour},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("TMX_ANALYTICS_RECONCILE_TIMEOUT", tc.value)
			l := workerLimitsFromEnv()
			if l.reconcile != tc.want {
				t.Fatalf("reconcile=%v, want %v", l.reconcile, tc.want)
			}
			if l.legacy != 30*time.Minute || l.expensive != 30*time.Second || l.extended != 5*time.Minute {
				t.Fatalf("the reconcile setting moved other budgets: %+v", l)
			}
		})
	}
}

// A reconcile that outlasts the legacy budget but not its own completes in one pass and is
// acknowledged once; maintenance after it still gets a fresh legacy budget. Fails on a08dd4938,
// where the reconcile ran on the legacy budget and deferred.
func TestWorkerReconcileOutlastsLegacyBudget(t *testing.T) {
	f := newInterleaveFixture(t)
	l := defaultWorkerLimits
	l.legacy = 100 * time.Millisecond
	l.reconcile = 10 * time.Second
	l.rawInterval = time.Hour
	f.an.worker.limits = &l
	f.journal = []journalEntry{{id: 10, kind: "requests_truncate", ref: "*"}, {id: 20, kind: "session", ref: "after"}}
	reconciles, sessions := 0, 0
	f.an.worker.hook = func(ctx context.Context, stage string) error {
		switch stage {
		case "work_requests_truncate":
			reconciles++
			select {
			case <-time.After(3 * l.legacy): // past the legacy budget
			case <-ctx.Done():
				return ctx.Err()
			}
			f.an.reqMirror = nil // the fixture serves no full-table read
		case "work_session":
			sessions++
			if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > l.expensive {
				t.Fatal("a session after the reconcile ran without its own unit budget")
			}
			return errors.New("synthetic session error")
		}
		return nil
	}
	for i := 0; i < 3 && slices.Contains(journalIDs(f), 10); i++ {
		if _, err := f.an.step(); err != nil {
			t.Fatal(err)
		}
		if i == 0 && !slices.Contains(f.acked, 10) {
			t.Fatalf("reconcile past the legacy budget did not complete in its first step (acked %v)", f.acked)
		}
	}
	acks := 0
	for _, id := range f.acked {
		if id == 10 {
			acks++
		}
	}
	if reconciles != 1 || acks != 1 {
		t.Fatalf("reconcile ran %d times, acked %v; want once", reconciles, f.acked)
	}
	if sessions != 1 {
		t.Fatalf("session after a long reconcile ran %d times, want 1", sessions)
	}
	if len(f.an.worker.deadlineDeferrals) != 0 {
		t.Fatal("a completed reconcile changed deadline counts")
	}
	t.Logf("reconcile ran %s against a %s legacy budget, completed once, acked %v", 3*l.legacy, l.legacy, f.acked)
}

func journalIDs(f *interleaveFixture) []int64 {
	ids := make([]int64, 0, len(f.journal))
	for _, e := range f.journal {
		ids = append(ids, e.id)
	}
	return ids
}

// A reconcile past its own budget still defers, outside the deadline cap, as before: it is
// never acknowledged or failed however often it times out.
func TestWorkerReconcilePastOwnBudgetDefers(t *testing.T) {
	f := newInterleaveFixture(t)
	l := defaultWorkerLimits
	l.reconcile = 100 * time.Millisecond
	l.rawInterval = time.Hour
	f.an.worker.limits = &l
	f.journal = []journalEntry{{id: 10, kind: "requests_truncate", ref: "*"}}
	runs := 0
	f.an.worker.hook = func(ctx context.Context, stage string) error {
		if stage != "work_requests_truncate" {
			return nil
		}
		runs++
		if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > l.reconcile {
			return errors.New("reconcile ran without its own budget")
		}
		<-ctx.Done()
		return ctx.Err()
	}
	steps := l.deadlineDeferrals + 2
	for i := 0; i < steps; i++ {
		if _, err := f.an.step(); err != nil {
			t.Fatal(err)
		}
	}
	if runs != steps || len(f.acked) != 0 || len(f.journal) != 1 {
		t.Fatalf("runs=%d acked=%v journal=%v; want %d deferred runs, nothing acknowledged", runs, f.acked, f.journal, steps)
	}
	if got := f.an.worker.deferred.Load(); got != int64(steps) {
		t.Fatalf("deferred=%d, want %d", got, steps)
	}
	if len(f.an.worker.deadlineDeferrals) != 0 {
		t.Fatal("reconcile deadlines entered the deadline cap")
	}
	t.Logf("%d reconciles past a %s budget: all deferred, none failed or acknowledged", steps, l.reconcile)
}

// The reconcile budget changes nothing for other units: their own budgets and the deadline cap
// stay as they were.
func TestWorkerReconcileBudgetLeavesOtherUnitsCapped(t *testing.T) {
	l := defaultWorkerLimits
	l.reconcile = time.Hour
	an := &analytics{ctx: context.Background()}
	an.worker.limits = &l
	var ctx *workerDeadlineContext
	an.worker.hook = func(context.Context, string) error {
		ctx.expire()
		return ctx.Err()
	}
	for _, kind := range []string{"session", "proxy", "thread", "commit", "prompt", "attachment", "pull_request"} {
		u := &journalUnit{entries: []journalEntry{{kind: kind, ref: "capped"}}}
		if got := an.unitBudget(u); got != l.expensive {
			t.Fatalf("%s budget %v, want %v", kind, got, l.expensive)
		}
		for try := 1; try <= l.deadlineDeferrals; try++ {
			ctx = &workerDeadlineContext{Context: context.Background(), done: make(chan struct{})}
			u = &journalUnit{entries: []journalEntry{{kind: kind, ref: "capped"}}}
			if try > 1 && an.unitBudget(u) != l.extended {
				t.Fatalf("%s retry %d budget %v, want %v", kind, try, an.unitBudget(u), l.extended)
			}
			an.executeUnit(ctx, u)
			if u.deadlineExhausted != (try == l.deadlineDeferrals) {
				t.Fatalf("%s try %d: exhausted=%v", kind, try, u.deadlineExhausted)
			}
		}
	}

	// In a step, a unit after a reconcile keeps its own budget, not the reconcile's.
	f := newInterleaveFixture(t)
	fl := defaultWorkerLimits
	fl.reconcile = time.Hour
	fl.rawInterval = time.Hour
	f.an.worker.limits = &fl
	f.journal = []journalEntry{{id: 10, kind: "requests_truncate", ref: "*"}, {id: 20, kind: "proxy", ref: "p"}}
	var reconcileLeft, proxyLeft time.Duration
	f.an.worker.hook = func(ctx context.Context, stage string) error {
		dl, _ := ctx.Deadline()
		switch stage {
		case "work_requests_truncate":
			reconcileLeft = time.Until(dl)
			f.an.reqMirror = nil
		case "work_proxy":
			proxyLeft = time.Until(dl)
			return errors.New("synthetic proxy error")
		}
		return nil
	}
	if _, err := f.an.step(); err != nil {
		t.Fatal(err)
	}
	if reconcileLeft <= fl.legacy || proxyLeft > fl.expensive || proxyLeft <= 0 {
		t.Fatalf("reconcile had %s left, proxy %s; want over %s and at most %s", reconcileLeft, proxyLeft, fl.legacy, fl.expensive)
	}
	t.Logf("reconcile budget %s left; proxy unit %s left (cap %s); every other kind exhausts at %d deadlines",
		reconcileLeft.Round(time.Second), proxyLeft.Round(time.Millisecond), fl.expensive, l.deadlineDeferrals)
}
