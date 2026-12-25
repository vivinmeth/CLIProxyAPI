package archive

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// FLT-1241: the full request_sessions refresh runs in keyset batches, at most maxLinkDirty
// request ids per call. These tests use only refreshLinks, markLinks and the interleave driver,
// all present on fork 62afdc3f, where one call rebuilt every row in a single statement, so they
// also run (and fail) there.

// linksFixture models requests and request_sessions by id. An upsert of an id links it when its
// request exists and drops its request_sessions row when it is gone, like linkUpsert.
type linksFixture struct {
	an       *analytics
	requests map[int64]bool
	linked   map[int64]bool
	state    map[string]string
	upserted []int64 // ids written since the test last cleared it
	// full-pass ids since the test last cleared it: those a batch query selected, or every id
	// of the single full statement. The changed refs' own upsert is not counted.
	batched []int64
	afters  []int64 // $1 of each full-pass batch query
}

func (f *linksFixture) upsert(ids []int64) {
	for _, id := range ids {
		f.upserted = append(f.upserted, id)
		if f.requests[id] {
			f.linked[id] = true
		} else {
			delete(f.linked, id)
		}
	}
}

func linkLiteralIDs(v driver.Value) []int64 {
	if strings.Trim(fmt.Sprint(v), "{}") == "" {
		return nil
	}
	return interleaveIDs(v)
}

func newLinksFixture(t *testing.T) *linksFixture {
	t.Helper()
	f := &linksFixture{requests: map[int64]bool{}, linked: map[int64]bool{}, state: map[string]string{}}
	db := sql.OpenDB(interleaveConnector{
		workerReplayConnector: workerReplayConnector{exec: func(q string, args []driver.NamedValue) (driver.Result, error) {
			switch {
			case strings.HasPrefix(q, "WITH labels AS"), strings.HasPrefix(q, "SET LOCAL plan_cache_mode"):
			case strings.HasPrefix(q, "WITH ids AS (SELECT id FROM requests UNION SELECT request_id FROM request_sessions)"):
				var all []int64
				for id := range f.requests {
					all = append(all, id)
				}
				for id := range f.linked {
					if !f.requests[id] {
						all = append(all, id)
					}
				}
				f.batched = append(f.batched, all...)
				f.upsert(all)
			case strings.HasPrefix(q, "WITH ids AS (SELECT unnest($1::bigint[]) AS id)"):
				f.upsert(linkLiteralIDs(args[0].Value))
			case strings.HasPrefix(q, "INSERT INTO state "):
				f.state[args[0].Value.(string)] = args[1].Value.(string)
			default:
				return nil, fmt.Errorf("unexpected fixture exec: %s", q)
			}
			return driver.RowsAffected(1), nil
		}},
		query: func(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
			r := &interleaveRows{}
			switch {
			case strings.HasPrefix(q, "SELECT value FROM state WHERE key = $1"):
				r.cols = []string{"value"}
				if v, ok := f.state[args[0].Value.(string)]; ok {
					r.data = append(r.data, []driver.Value{v})
				}
			case strings.HasPrefix(q, "WITH ds AS (SELECT unnest($1::text[]) AS id)"):
				// linkAffected: the changed usage rows themselves are enough here.
				r.cols = []string{"id"}
				for _, id := range linkLiteralIDs(args[1].Value) {
					r.data = append(r.data, []driver.Value{id})
				}
			case strings.Contains(q, "FROM requests WHERE id > $1 AND id <= $2"):
				after, upper, limit := args[0].Value.(int64), args[1].Value.(int64), args[2].Value.(int64)
				f.afters = append(f.afters, after)
				var ids []int64
				for id := range f.requests {
					ids = append(ids, id)
				}
				for id := range f.linked {
					if !f.requests[id] {
						ids = append(ids, id)
					}
				}
				var picked []int64
				for _, id := range ids {
					if id > after && id <= upper {
						picked = append(picked, id)
					}
				}
				slices.Sort(picked)
				r.cols = []string{"id"}
				for _, id := range picked[:min(len(picked), int(limit))] {
					f.batched = append(f.batched, id)
					r.data = append(r.data, []driver.Value{id})
				}
			default:
				return nil, fmt.Errorf("unexpected fixture query: %s", q)
			}
			return r, nil
		},
	})
	t.Cleanup(func() { _ = db.Close() })
	f.an = &analytics{ctx: context.Background(), db: db, a: &Archive{db: db}}
	f.an.reqMirror = &mirror{src: db, dst: db, srcTable: "tmx.requests", dstTable: "requests", key: "id"}
	return f
}

// call runs one refresh turn and returns the distinct ids it wrote.
func (f *linksFixture) call(t *testing.T, force bool) map[int64]bool {
	t.Helper()
	f.upserted, f.batched = nil, nil
	f.an.refreshLinks(force)
	if v := f.an.lastErr.Load(); v != nil {
		t.Fatalf("refresh failed: %v", v)
	}
	batch := map[int64]bool{}
	for _, id := range f.batched {
		batch[id] = true
	}
	if len(batch) > maxLinkDirty {
		t.Fatalf("one refresh turn's full pass wrote %d request ids, want at most %d: the full rebuild must run in batches", len(batch), maxLinkDirty)
	}
	seen := map[int64]bool{}
	for _, id := range f.upserted {
		seen[id] = true
	}
	for id := range batch {
		if !seen[id] {
			t.Fatalf("batch selected id %d but did not write it", id)
		}
	}
	return seen
}

// 50,000 usage rows, a stale request_sessions row of a deleted request, and a row of a request
// deleted mid-range: every turn writes at most the cap, and the turns together visit every id of
// both sources and drop both stale rows.
func TestLinksFullRefreshBatches(t *testing.T) {
	f := newLinksFixture(t)
	for id := int64(1); id <= 50000; id++ {
		f.requests[id] = true
	}
	delete(f.requests, 25000)
	f.linked[25000], f.linked[60001] = true, true
	want := len(f.requests) + 2
	f.an.links = linkDirty{} // as at start

	visited := map[int64]bool{}
	turns := 0
	for ; turns == 0 || f.an.links.full; turns++ {
		if turns > 10 {
			t.Fatalf("full pass did not end after %d turns: visited %d of %d ids", turns, len(visited), want)
		}
		for id := range f.call(t, false) {
			visited[id] = true
		}
	}
	if turns < 3 {
		t.Fatalf("50,002 ids in %d turn(s), want at least 3 batches", turns)
	}
	if len(visited) != want {
		t.Fatalf("visited %d of %d ids", len(visited), want)
	}
	if f.linked[25000] || f.linked[60001] {
		t.Fatal("stale request_sessions rows of deleted requests kept")
	}
	if len(f.linked) != len(f.requests) {
		t.Fatalf("linked %d of %d requests", len(f.linked), len(f.requests))
	}
	// A quiet turn after the pass writes nothing.
	if n := len(f.call(t, false)); n != 0 {
		t.Fatalf("quiet turn after the pass wrote %d ids", n)
	}
}

// Rows written while a pass runs: an update below the cursor comes through the changed refs on
// the next turn, a new row above the top through the pass itself.
func TestLinksFullRefreshCoversWritesDuringPass(t *testing.T) {
	f := newLinksFixture(t)
	for id := int64(1); id <= 50000; id++ {
		f.requests[id] = true
	}
	f.an.links = linkDirty{}
	first := f.call(t, false)
	if !first[5] || first[45000] {
		t.Fatal("first batch is not the lowest ids")
	}
	f.an.markLinks("request", "5") // an update of an id the pass already wrote
	f.requests[70000] = true       // a new usage row
	f.an.markLinks("request", "70000")
	second := f.call(t, false)
	if !second[5] || !second[70000] {
		t.Fatalf("changed rows not written on the next turn: id 5 %v, id 70000 %v", second[5], second[70000])
	}
	for turns := 0; f.an.links.full; turns++ {
		if turns > 10 {
			t.Fatal("full pass did not end")
		}
		f.call(t, false)
	}
	if len(f.linked) != len(f.requests) {
		t.Fatalf("linked %d of %d requests", len(f.linked), len(f.requests))
	}
}

// A restart mid-pass resumes at the saved cursor and wraps round to it, so the pass visits every
// id once more: the restart lost changed refs that may name ids below the cursor.
func TestLinksFullRefreshCursorSurvivesRestart(t *testing.T) {
	f := newLinksFixture(t)
	for id := int64(1); id <= 50000; id++ {
		f.requests[id] = true
	}
	f.an.links = linkDirty{}
	var before int64
	for id := range f.call(t, false) {
		before = max(before, id)
	}
	if !f.an.links.full {
		t.Fatal("pass ended after one batch of 50,000 ids")
	}
	f.an.links = linkDirty{} // restart: RAM is gone, the state table is not
	f.afters = nil
	f.linked = map[int64]bool{} // show the resumed pass rewrites every row
	visited := map[int64]bool{}
	for turns := 0; turns == 0 || f.an.links.full; turns++ {
		if turns > 10 {
			t.Fatal("resumed pass did not end")
		}
		for id := range f.call(t, false) {
			visited[id] = true
		}
	}
	if len(f.afters) == 0 || f.afters[0] != before {
		t.Fatalf("resumed pass started after %v, want the saved cursor %d", f.afters, before)
	}
	if len(visited) != len(f.requests) || len(f.linked) != len(f.requests) {
		t.Fatalf("resumed pass visited %d and linked %d of %d ids", len(visited), len(f.linked), len(f.requests))
	}
}
