package archive

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Extend the existing in-process finalizer driver with query results. These tests
// exercise the real step, mirror INSERTs and exact acknowledgments, not PostgreSQL.
type interleaveConnector struct {
	workerReplayConnector
	query func(context.Context, string, []driver.NamedValue) (driver.Rows, error)
}

func (c interleaveConnector) Connect(context.Context) (driver.Conn, error) {
	return interleaveConn{workerReplayConn{c.workerReplayConnector}, c.query}, nil
}

type interleaveConn struct {
	workerReplayConn
	query func(context.Context, string, []driver.NamedValue) (driver.Rows, error)
}

func (c interleaveConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	return c.query(ctx, q, args)
}

type interleaveRows struct {
	cols []string
	data [][]driver.Value
}

func (r *interleaveRows) Columns() []string { return r.cols }
func (r *interleaveRows) Close() error      { return nil }
func (r *interleaveRows) Next(dst []driver.Value) error {
	if len(r.data) == 0 {
		return io.EOF
	}
	copy(dst, r.data[0])
	r.data = r.data[1:]
	return nil
}

type interleaveFixture struct {
	an       *analytics
	journal  []journalEntry
	source   map[int64]string
	mirrored map[int64]string
	acked    []int64
	events   []string
	// newest makes the bounded newest scan "fail" or "hang" until its context ends.
	newest        string
	newestQueries []string
	newestLimits  []int64
	keysetAfter   []int64
}

func interleaveIDs(v driver.Value) []int64 {
	var ids []int64
	for _, s := range strings.Split(strings.Trim(fmt.Sprint(v), "{}"), ",") {
		id, _ := strconv.ParseInt(s, 10, 64)
		ids = append(ids, id)
	}
	return ids
}

func newInterleaveFixture(t *testing.T) *interleaveFixture {
	t.Helper()
	f := &interleaveFixture{source: map[int64]string{}, mirrored: map[int64]string{}}
	db := sql.OpenDB(interleaveConnector{
		workerReplayConnector: workerReplayConnector{exec: func(q string, args []driver.NamedValue) (driver.Result, error) {
			switch {
			case strings.HasPrefix(q, "INSERT INTO requests "):
				for i := 0; i < len(args); i += 2 {
					id := args[i].Value.(int64)
					f.mirrored[id] = args[i+1].Value.(string)
					f.events = append(f.events, fmt.Sprintf("insert:%d", id))
				}
			case strings.HasPrefix(q, "DELETE FROM "+journalTable+" "):
				ids := interleaveIDs(args[0].Value)
				for _, e := range f.journal {
					if slices.Contains(ids, e.id) {
						f.acked = append(f.acked, e.id)
						f.events = append(f.events, fmt.Sprintf("ack:%d", e.id))
					}
				}
				f.journal = slices.DeleteFunc(f.journal, func(e journalEntry) bool { return slices.Contains(ids, e.id) })
				return driver.RowsAffected(len(ids)), nil
			case strings.HasPrefix(q, "DELETE FROM failed "), strings.HasPrefix(q, "UPDATE "+journalTable+" SET attempts="):
				// No prior failures; maintenance's synthetic ordinary errors only retry.
			default:
				return nil, fmt.Errorf("unexpected fixture exec: %s", q)
			}
			return driver.RowsAffected(1), nil
		}},
		query: func(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
			r := &interleaveRows{}
			switch {
			case strings.HasPrefix(q, "WITH classes AS"):
				// Honour each class's LIMIT, like the real lateral selection.
				r.cols = []string{"id", "kind", "ref", "attempts"}
				rawOnly := strings.Contains(q, "ARRAY['request','exchange']")
				entries := slices.Clone(f.journal)
				slices.SortFunc(entries, func(a, b journalEntry) int { return int(a.id - b.id) })
				taken := map[string]int64{}
				var picked []journalEntry
				for _, e := range entries {
					limit := args[1].Value.(int64)
					if e.kind == "session" {
						limit = args[0].Value.(int64)
					}
					if (!rawOnly || e.kind == "request" || e.kind == "exchange") && taken[e.kind] < limit {
						taken[e.kind]++
						picked = append(picked, e)
					}
				}
				slices.SortFunc(picked, func(a, b journalEntry) int { return int(a.id - b.id) })
				for _, e := range picked {
					r.data = append(r.data, []driver.Value{e.id, e.kind, e.ref, int64(e.attempts)})
				}
			case strings.HasPrefix(q, "SELECT id, kind, ref, attempts, not_before IS NULL"):
				// The bounded newest scan: the top LIMIT journal rows of any kind.
				f.newestQueries = append(f.newestQueries, q)
				f.newestLimits = append(f.newestLimits, args[0].Value.(int64))
				switch f.newest {
				case "fail":
					return nil, errors.New("synthetic newest selection failure")
				case "hang":
					<-ctx.Done()
					return nil, ctx.Err()
				}
				r.cols = []string{"id", "kind", "ref", "attempts", "ready"}
				entries := slices.Clone(f.journal)
				slices.SortFunc(entries, func(a, b journalEntry) int { return int(b.id - a.id) })
				for _, e := range entries[:min(len(entries), int(args[0].Value.(int64)))] {
					r.data = append(r.data, []driver.Value{e.id, e.kind, e.ref, int64(e.attempts), true})
				}
			case strings.Contains(q, "FROM unnest($1::text[], $2::bigint[]) AS c(kind, after)"):
				// The keyset window: per listed class, IDs after its cursor, oldest first.
				r.cols = []string{"id", "kind", "ref", "attempts"}
				kinds := strings.Split(strings.ReplaceAll(strings.Trim(fmt.Sprint(args[0].Value), "{}"), `"`, ""), ",")
				after := interleaveIDs(args[1].Value)
				f.keysetAfter = append(f.keysetAfter, after...)
				entries := slices.Clone(f.journal)
				slices.SortFunc(entries, func(a, b journalEntry) int { return int(a.id - b.id) })
				var picked []journalEntry
				for i, kind := range kinds {
					n := int64(0)
					for _, e := range entries {
						if e.kind == kind && e.id > after[i] && n < args[2].Value.(int64) {
							n++
							picked = append(picked, e)
						}
					}
				}
				slices.SortFunc(picked, func(a, b journalEntry) int { return int(a.id - b.id) })
				for _, e := range picked {
					r.data = append(r.data, []driver.Value{e.id, e.kind, e.ref, int64(e.attempts)})
				}
			case strings.HasPrefix(q, `SELECT "id", "model" FROM tmx.requests WHERE id = ANY`):
				r.cols = []string{"id", "model"}
				for _, id := range interleaveIDs(args[0].Value) {
					if model, ok := f.source[id]; ok {
						r.data = append(r.data, []driver.Value{id, model})
					}
				}
			case strings.HasPrefix(q, "SELECT id::text FROM tmx.requests"):
				r.cols = []string{"id"}
				for _, id := range interleaveIDs(args[0].Value) {
					if _, ok := f.source[id]; ok {
						r.data = append(r.data, []driver.Value{fmt.Sprint(id)})
					}
				}
			case strings.HasPrefix(q, "UPDATE "+journalTable+" SET not_before="):
				r.cols = []string{"id"}
				for _, id := range interleaveIDs(args[0].Value) {
					r.data = append(r.data, []driver.Value{id})
				}
			// The session size check (FLT-1279): no parked records and no stored messages, so
			// every fixture session is judged small and runs. A failed check would defer them.
			case strings.HasPrefix(q, "SELECT DISTINCT ref FROM failed"):
				r.cols = []string{"ref"}
			case strings.HasPrefix(q, "SELECT session_id, count(*) FROM "+schema+".session_messages"),
				strings.HasPrefix(q, "SELECT id, CASE WHEN version"):
				r.cols = []string{"id", "n"}
			case strings.HasPrefix(q, "SELECT external_id, seq, parent_id, ts, role, model, message, usage,"):
				// A session's message set: none, within any cap.
				r.cols = []string{"external_id", "seq", "parent_id", "ts", "role", "model", "message", "usage", "metadata"}
			default:
				return nil, fmt.Errorf("unexpected fixture query: %s", q)
			}
			return r, nil
		},
	})
	t.Cleanup(func() { _ = db.Close() })
	f.an = &analytics{ctx: context.Background(), db: db, a: &Archive{db: db}}
	f.an.reqMirror = &mirror{src: db, dst: db, srcTable: "tmx.requests", dstTable: "requests", key: "id", cols: []string{"id", "model"}}
	return f
}

func (f *interleaveFixture) insert(id int64) {
	f.source[id] = "synthetic"
	f.journal = append(f.journal, journalEntry{id: id, kind: "request", ref: fmt.Sprint(id)})
}

// This file uses only APIs present on 45d880466. An interval of 1ns makes each
// boundary due without sleeps: a fake long session pass cannot postpone new request
// INSERTs until the entire pass finishes. The first session adds both a late lower ID
// and a newer same-ref ID, proving the fresh turn still acknowledges exact selections.
func TestWorkerRawInterleavesSessionPass(t *testing.T) {
	t.Setenv("TMX_ANALYTICS_RAW_INTERVAL", "1ns")
	f := newInterleaveFixture(t)
	f.journal = []journalEntry{{id: 10, kind: "session", ref: "first"}, {id: 20, kind: "session", ref: "second"}, {id: 30, kind: "session", ref: "third"}}
	sessions, rawTurns, initialBoundaries := 0, 0, 0
	f.an.worker.hook = func(ctx context.Context, stage string) error {
		switch stage {
		case "raw_finalized":
			initialBoundaries++
		case "work_session":
			sessions++
			if sessions == 2 && slices.Contains(f.acked, int64(100)) {
				t.Fatal("first raw turn swallowed a same-ref ID inserted after selection")
			}
			if sessions > 1 && (f.mirrored[int64(sessions-1)] != "synthetic" || !slices.Contains(f.acked, int64(sessions-1))) {
				t.Fatalf("session %d started before the preceding request INSERT and exact ack; events=%v", sessions, f.events)
			}
			f.insert(int64(sessions))
			return errors.New("synthetic slow maintenance unit")
		case "work_request":
			rawTurns++
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) < 14*time.Second {
				t.Fatal("interleaved raw work did not receive its own 15s budget")
			}
			if rawTurns == 1 {
				f.journal = append(f.journal, journalEntry{id: 100, kind: "request", ref: "1"})
			}
		}
		return nil
	}
	if _, err := f.an.step(); err != nil {
		t.Fatal(err)
	}
	if sessions != 3 || rawTurns != 3 || len(f.mirrored) != 3 {
		t.Fatalf("sessions=%d raw turns=%d inserts=%d", sessions, rawTurns, len(f.mirrored))
	}
	if initialBoundaries != 1 {
		t.Fatal("interleaved raw turns repeated the step's initial finalization boundary")
	}
	if !slices.Equal(f.acked, []int64{1, 100, 2, 3}) {
		t.Fatalf("wrong selected-ID acknowledgments: %v", f.acked)
	}
	if len(f.an.worker.deadlineDeferrals) != 0 {
		t.Fatal("ordinary maintenance errors changed deadline counts")
	}
	t.Log("3 serial session units; each new request INSERT and exact ack completed before the next unit, including a late lower ID and a newer same-ref ID")
}

// Reconcile deliberately remains atomic with respect to raw turns: its streaming
// snapshot must not overwrite an acknowledged newer raw update. After either kind's
// enclosing deadline, the pending raw turn must still have a fresh lifecycle budget.
func TestWorkerRawAfterLongUnitAndExpiredMaintenance(t *testing.T) {
	for _, kind := range []string{"session", "requests_truncate"} {
		t.Run(kind, func(t *testing.T) {
			t.Setenv("TMX_ANALYTICS_RAW_INTERVAL", "1ns")
			f := newInterleaveFixture(t)
			l := workerLimitsFromEnv()
			// The reconcile has its own budget since FLT-1216's second change; expire both.
			l.legacy, l.reconcile, l.raw = 20*time.Millisecond, 20*time.Millisecond, time.Second
			f.an.worker.limits = &l
			f.journal = []journalEntry{{id: 10, kind: kind, ref: "long"}}
			var maintenance context.Context
			f.an.worker.hook = func(ctx context.Context, stage string) error {
				switch stage {
				case "work_" + kind:
					maintenance = ctx
					f.insert(1)
					<-ctx.Done()
					if len(f.mirrored) != 0 {
						t.Fatal("raw turn overlapped the running unit")
					}
					return ctx.Err()
				case "work_request":
					deadline, ok := ctx.Deadline()
					if maintenance == nil || maintenance.Err() == nil || ctx.Err() != nil || !ok || time.Until(deadline) < 900*time.Millisecond {
						t.Fatal("raw turn inherited the expired maintenance budget")
					}
				}
				return nil
			}
			if _, err := f.an.step(); err != nil {
				t.Fatal(err)
			}
			if f.mirrored[1] != "synthetic" || !slices.Equal(f.acked, []int64{1}) || f.an.worker.deferred.Load() != 1 || len(f.an.worker.deadlineDeferrals) != 0 {
				t.Fatalf("raw did not resume after the unit: inserts=%v ack=%v deferred=%d counts=%v", f.mirrored, f.acked, f.an.worker.deferred.Load(), f.an.worker.deadlineDeferrals)
			}
		})
	}
}
