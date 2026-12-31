package archive

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
)

// This in-process driver lets the real finalizer reach a successful COMMIT without a DB.
// It proves the RAM state transitions and replay locking, not PostgreSQL persistence.
type workerReplayConnector struct {
	exec func(string, []driver.NamedValue) (driver.Result, error)
}

func (c workerReplayConnector) Connect(context.Context) (driver.Conn, error) {
	return workerReplayConn{c}, nil
}
func (workerReplayConnector) Driver() driver.Driver { return workerReplayDriver{} }

type workerReplayDriver struct{}

func (workerReplayDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use connector")
}

type workerReplayConn struct{ workerReplayConnector }

func (workerReplayConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (workerReplayConn) Close() error              { return nil }
func (workerReplayConn) Begin() (driver.Tx, error) { return workerReplayTx{}, nil }
func (c workerReplayConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return c.exec(query, args)
}

type workerReplayTx struct{}

func (workerReplayTx) Commit() error   { return nil }
func (workerReplayTx) Rollback() error { return nil }

func TestWorkerFailedRefStaysCappedUntilBackfillReplay(t *testing.T) {
	for _, kind := range []string{"session", "proxy"} {
		t.Run(kind, func(t *testing.T) {
			l := defaultWorkerLimits
			l.deadlineDeferrals = 2
			an := &analytics{ctx: context.Background()}
			an.worker.limits = &l
			key := journalRef{kind, "live-ref"}
			other := journalRef{"thread", "unrelated"}
			var unitCtx *workerDeadlineContext
			writes, replays := 0, 0
			replayError := errors.New("synthetic enqueue failure")
			failReplay := false
			// Queries serve only the size judgment an exhausted session gets before its terminal
			// record (FLT-1279): an empty message set, within the cap.
			sizeQuery := func(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
				if strings.HasPrefix(q, "SELECT external_id, seq, parent_id, ts, role, model, message, usage,") {
					return &interleaveRows{cols: []string{"external_id", "seq", "parent_id", "ts", "role", "model", "message", "usage", "metadata"}}, nil
				}
				return nil, errors.New("unexpected fixture query: " + q)
			}
			db := sql.OpenDB(interleaveConnector{query: sizeQuery, workerReplayConnector: workerReplayConnector{exec: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.HasPrefix(query, "INSERT INTO "+journalTable+" ") {
					if an.mu.TryLock() {
						an.mu.Unlock()
						t.Fatal("Backfill replay did not hold the worker lock")
					}
					if an.worker.deadlineDeferrals[key] != l.deadlineDeferrals {
						t.Fatal("Backfill cleared the cap before queuing its replay")
					}
					if len(args) != 2 || args[0].Value != kind || args[1].Value != key.ref {
						t.Fatalf("wrong replay ref: %+v", args)
					}
					if failReplay {
						return nil, replayError
					}
					replays++
				}
				return driver.RowsAffected(1), nil
			}}})
			t.Cleanup(func() { _ = db.Close() })
			an.db, an.a = db, &Archive{db: db}
			an.worker.hook = func(_ context.Context, stage string) error {
				if stage == "work_"+kind {
					writes++
					unitCtx.expire()
					return unitCtx.Err()
				}
				return nil
			}
			run := func(id int64) *journalUnit {
				unitCtx = &workerDeadlineContext{Context: context.Background(), done: make(chan struct{})}
				u := &journalUnit{entries: []journalEntry{{id: id, kind: kind, ref: key.ref}}}
				an.executeUnit(unitCtx, u)
				return u
			}
			run(1)
			u := run(1)
			if u.outcome != workFailed || !u.deadlineExhausted {
				t.Fatal("ref did not reach its deadline cap")
			}
			if err := an.finalizeWork(context.Background(), []*journalUnit{u}); err != nil {
				t.Fatal(err)
			}
			// A fresh journal ID models a later ingest/capture row after the failed row was
			// acknowledged. It must not restart the expensive session/proxy transaction.
			u = run(2)
			if u.outcome != workFailed || !u.deadlineExhausted || writes != 2 {
				t.Fatalf("new journal row restarted work: outcome=%d writes=%d", u.outcome, writes)
			}
			an.worker.deadlineDeferrals[other] = l.deadlineDeferrals
			failReplay = true
			if err := an.replayJournal(context.Background(), [][2]string{{kind, key.ref}}); !errors.Is(err, replayError) {
				t.Fatalf("replay error=%v", err)
			}
			if an.worker.deadlineDeferrals[key] != l.deadlineDeferrals {
				t.Fatal("failed enqueue rearmed a capped ref")
			}
			failReplay = false
			if err := an.replayJournal(context.Background(), [][2]string{{kind, key.ref}}); err != nil {
				t.Fatal(err)
			}
			if replays != 1 || an.worker.deadlineDeferrals[other] != l.deadlineDeferrals {
				t.Fatal("Backfill replay count wrong or unrelated ref rearmed")
			}
			u = run(3)
			if u.outcome != workDeferred || writes != 3 || an.worker.deadlineDeferrals[key] != 1 {
				t.Fatalf("Backfill did not permit a fresh attempt: outcome=%d writes=%d count=%d", u.outcome, writes, an.worker.deadlineDeferrals[key])
			}
			t.Log("terminal finalize retained cap; fresh row skipped work; Backfill replay reset only its ref under lock")
		})
	}
}
