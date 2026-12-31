package archive

import (
	"context"
	"errors"
	"testing"

	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

// A controllable deadline context, not a timer or sleep. Err changes only when the test says
// this unit used its entire budget. Its lifecycle/maintenance parent remains live.
type workerDeadlineContext struct {
	context.Context
	expired bool
	done    chan struct{}
}

func (c *workerDeadlineContext) Err() error {
	if c.expired {
		return context.DeadlineExceeded
	}
	return nil
}
func (c *workerDeadlineContext) Done() <-chan struct{} { return c.done }
func (c *workerDeadlineContext) expire() {
	c.expired = true
	close(c.done)
}

// This regression uses only APIs present on 12617bd, so the identical file runs against main.
// The work boundary models a session that cannot finish in either allotted budget. The
// finalizer boundary checks that the real failed-record path precedes any primary DB access.
func TestWorkerSessionDeadlineDeferralsStop(t *testing.T) {
	t.Setenv("TMX_ANALYTICS_DEADLINE_DEFERRALS", "3")
	logger := log.StandardLogger()
	previousHooks := logger.ReplaceHooks(make(log.LevelHooks))
	previousLevel := logger.GetLevel()
	logger.SetLevel(log.WarnLevel)
	logs := logtest.NewGlobal()
	t.Cleanup(func() {
		logger.ReplaceHooks(previousHooks)
		logger.SetLevel(previousLevel)
	})
	// The fixture serves the size judgment an exhausted session gets before its terminal record
	// (FLT-1279): an empty message set, within the cap, so the terminal path follows.
	an := newInterleaveFixture(t).an
	var unitCtx *workerDeadlineContext
	writes := 0
	recordBoundary := errors.New("observed terminal record boundary")
	an.worker.hook = func(_ context.Context, stage string) error {
		switch stage {
		case "work_session":
			writes++
			unitCtx.expire()
			return unitCtx.Err()
		case "sql_failed_record":
			return recordBoundary
		}
		return nil
	}
	var u *journalUnit
	for try := 1; try <= 3; try++ {
		unitCtx = &workerDeadlineContext{Context: context.Background(), done: make(chan struct{})}
		// Duplicate selected rows for one ref consume one deadline deferral, not two.
		u = &journalUnit{entries: []journalEntry{
			{id: 1, kind: "session", ref: "claude-code:oversized"},
			{id: 2, kind: "session", ref: "claude-code:oversized"},
		}}
		an.executeUnit(unitCtx, u)
		want := workDeferred
		if try == 3 {
			want = workFailed
		}
		if u.outcome != want {
			t.Fatalf("session after deadline deferral %d: outcome=%d, want %d (failed after 3, not deferred forever)", try, u.outcome, want)
		}
	}
	if err := an.finalizeWork(context.Background(), []*journalUnit{u}); !errors.Is(err, recordBoundary) {
		t.Fatalf("deadline ceiling did not route to terminal failed record: %v", err)
	}
	// A finalization outage must not cause another expensive transaction or another warning.
	unitCtx = &workerDeadlineContext{Context: context.Background(), done: make(chan struct{})}
	u = &journalUnit{entries: []journalEntry{{id: 1, kind: "session", ref: "claude-code:oversized"}}}
	an.executeUnit(unitCtx, u)
	if u.outcome != workFailed || writes != 3 {
		t.Fatalf("terminal replay reran expensive work: outcome=%d writes=%d", u.outcome, writes)
	}
	entries := logs.AllEntries()
	if len(entries) != 1 || entries[0].Level != log.WarnLevel ||
		entries[0].Data["kind"] != "session" || entries[0].Data["ref"] != "claude-code:oversized" || len(entries[0].Data) != 2 {
		t.Fatalf("expected one warning with only kind/ref, got %+v", entries)
	}
	t.Log("3 deadline deferrals: deferred, deferred, failed; terminal finalization selected; replay did not rerun session")
}
