package archive

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// FLT-1216 P3: a raw turn drains several windows, newest first. The first two tests use only
// step() and environment settings, so they also run (and fail) on fork 4bca2ff0e, where a turn
// copied one 100-ref window per class, oldest first.

// queueRequests journals one 'request' entry per source row, journal IDs from firstJournal.
func (f *interleaveFixture) queueRequests(firstJournal int64, rows []int64, model string) {
	for i, row := range rows {
		f.source[row] = model
		f.journal = append(f.journal, journalEntry{id: firstJournal + int64(i), kind: "request", ref: fmt.Sprint(row)})
	}
}

func rowRange(first, n int64) []int64 {
	rows := make([]int64, 0, n)
	for i := int64(0); i < n; i++ {
		rows = append(rows, first+i)
	}
	return rows
}

// 5,000 journaled updates of mirrored rows (a bulk statement journals up to bulkJournalRows refs
// per event) sit ahead of 50 new requests, the newest journal IDs. The new requests must land in
// the first turn, also when TMX_ANALYTICS_RAW_WINDOWS=1 allows no keyset window (the newest and
// seed windows always run), and the backlog must still drain with every journal ID
// acknowledged exactly once.
func TestWorkerFreshRequestsBeatUpdateBacklog(t *testing.T) {
	for _, tc := range []struct{ name, windows string }{{"newest_and_seed_only", "1"}, {"default_windows", ""}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TMX_ANALYTICS_RAW_WINDOWS", tc.windows)
			f := newInterleaveFixture(t)
			updates := rowRange(1, 5000)
			f.queueRequests(1, updates, "v2")
			for _, row := range updates {
				f.mirrored[row] = "v1"
			}
			inserts := rowRange(10001, 50)
			f.queueRequests(5001, inserts, "new")
			total := len(f.journal)

			const maxTurns = 1 // the stated bound: new requests land in the first turn
			for turn := 1; turn <= maxTurns; turn++ {
				if _, err := f.an.step(); err != nil {
					t.Fatal(err)
				}
			}
			landed := 0
			for _, row := range inserts {
				if f.mirrored[row] == "new" {
					landed++
				}
			}
			for id := int64(5001); id <= 5050; id++ {
				if !slices.Contains(f.acked, id) {
					t.Fatalf("after %d turn(s), %d of 50 new requests mirrored and journal id %d not acknowledged: they starve behind %d queued updates",
						maxTurns, landed, id, len(updates))
				}
			}
			if landed != len(inserts) {
				t.Fatalf("acknowledged new requests without mirroring them: %d of 50", landed)
			}

			for turn := 0; len(f.journal) > 0; turn++ {
				if turn > 100 {
					t.Fatalf("update backlog did not drain: %d journal entries left", len(f.journal))
				}
				if _, err := f.an.step(); err != nil {
					t.Fatal(err)
				}
			}
			for _, row := range updates {
				if f.mirrored[row] != "v2" {
					t.Fatalf("row %d never re-copied: %q", row, f.mirrored[row])
				}
			}
			seen := map[int64]bool{}
			for _, id := range f.acked {
				if seen[id] {
					t.Fatalf("journal id %d acknowledged twice", id)
				}
				seen[id] = true
			}
			if len(seen) != total {
				t.Fatalf("acknowledged %d of %d journal ids", len(seen), total)
			}
		})
	}
}

// One turn drains more than one 100-ref window within its budget: the newest window first,
// then the seed (oldest IDs), then a keyset window after the seed's last ID.
func TestWorkerRawTurnDrainsSeveralWindows(t *testing.T) {
	f := newInterleaveFixture(t)
	f.queueRequests(1, rowRange(1, 250), "synthetic")
	windows := 0
	f.an.worker.hook = func(_ context.Context, stage string) error {
		if stage == "work_request" {
			windows++
		}
		return nil
	}
	if _, err := f.an.step(); err != nil {
		t.Fatal(err)
	}
	if len(f.mirrored) != 250 || len(f.acked) != 250 || len(f.journal) != 0 {
		t.Fatalf("one turn copied %d of 250 rows and acknowledged %d in %d window(s)", len(f.mirrored), len(f.acked), windows)
	}
	if windows != 3 {
		t.Fatalf("windows=%d, want 3", windows)
	}
	if f.acked[0] != 151 || f.acked[100] != 1 || f.acked[200] != 101 {
		t.Fatalf("window order: newest first, then oldest: acked[0]=%d acked[100]=%d acked[200]=%d", f.acked[0], f.acked[100], f.acked[200])
	}
	if !slices.Equal(f.keysetAfter, []int64{100}) {
		t.Fatalf("keyset cursors %v, want the seed's last ID 100", f.keysetAfter)
	}
}

// 50,000 queued request refs and no exchanges, plus 20 fresh ones: the fresh refs land in turn 1
// through one bounded newest scan, an unfiltered walk of at most journalBatch rows (no WHERE, so
// a sparse or absent class cannot make it walk the backlog), and the seed still drains.
func TestWorkerFreshRequestsSkewedJournal(t *testing.T) {
	f := newInterleaveFixture(t)
	backlog := rowRange(1, 50000)
	f.queueRequests(1, backlog, "v2")
	for _, row := range backlog {
		f.mirrored[row] = "v1"
	}
	fresh := rowRange(100001, 20)
	f.queueRequests(50001, fresh, "new")
	if _, err := f.an.step(); err != nil {
		t.Fatal(err)
	}
	for _, row := range fresh {
		if f.mirrored[row] != "new" {
			t.Fatalf("fresh row %d not mirrored in turn 1", row)
		}
	}
	for id := int64(50001); id <= 50020; id++ {
		if !slices.Contains(f.acked, id) {
			t.Fatalf("fresh journal id %d not acknowledged in turn 1", id)
		}
	}
	for id := int64(1); id <= 100; id++ {
		if !slices.Contains(f.acked, id) {
			t.Fatalf("seed journal id %d not acknowledged in turn 1", id)
		}
	}
	if len(f.newestQueries) != 1 || f.newestLimits[0] > journalBatch || strings.Contains(f.newestQueries[0], "WHERE") {
		t.Fatalf("newest scans=%d limits=%v, want one unfiltered scan of at most %d rows: %q", len(f.newestQueries), f.newestLimits, journalBatch, f.newestQueries)
	}
}

// A newest selection that fails or outlasts its budget never costs the seed: the turn copies
// the oldest window as before P3.
func TestWorkerRawTurnNewestFallsBackToSeed(t *testing.T) {
	for _, mode := range []string{"fail", "hang"} {
		t.Run(mode, func(t *testing.T) {
			f := newInterleaveFixture(t)
			l := workerLimitsFromEnv()
			l.raw = 300 * time.Millisecond
			f.an.worker.limits = &l
			f.newest = mode
			f.queueRequests(1, rowRange(1, 250), "synthetic")
			if _, err := f.an.step(); err != nil {
				t.Fatal(err)
			}
			if len(f.newestQueries) != 1 {
				t.Fatalf("newest scans=%d, want 1", len(f.newestQueries))
			}
			if len(f.acked) < 100 || f.acked[0] != 1 || f.acked[99] != 100 {
				t.Fatalf("seed not copied after the newest selection failed: acked %d, first %v", len(f.acked), f.acked[:min(len(f.acked), 3)])
			}
			if mode == "fail" && len(f.acked) != 250 {
				t.Fatalf("keyset windows did not follow the seed: acked %d of 250", len(f.acked))
			}
		})
	}
}

// The turn admits no keyset window predicted to end past the raw budget: the newest and seed
// windows always run, and at 60% of the budget each leave no room for a third.
func TestWorkerRawTurnStopsAtBudget(t *testing.T) {
	f := newInterleaveFixture(t)
	l := workerLimitsFromEnv()
	l.raw = time.Second
	f.an.worker.limits = &l
	f.queueRequests(1, rowRange(1, 250), "synthetic")
	windows := 0
	f.an.worker.hook = func(_ context.Context, stage string) error {
		if stage == "work_request" {
			windows++
			time.Sleep(600 * time.Millisecond)
		}
		return nil
	}
	if _, err := f.an.step(); err != nil {
		t.Fatal(err)
	}
	if windows != 2 || len(f.acked) != 200 {
		t.Fatalf("windows=%d acked=%d, want the newest and seed windows of 100 each", windows, len(f.acked))
	}
}

// A window that does not complete every unit ends the turn, so a failing database touches one
// window's refs per turn, as before.
func TestWorkerRawTurnStopsOnFailedWindow(t *testing.T) {
	f := newInterleaveFixture(t)
	f.queueRequests(1, rowRange(1, 250), "synthetic")
	windows := 0
	f.an.worker.hook = func(_ context.Context, stage string) error {
		if stage == "work_request" {
			windows++
			return errors.New("synthetic copy failure")
		}
		return nil
	}
	if _, err := f.an.step(); err != nil {
		t.Fatal(err)
	}
	if windows != 1 || len(f.acked) != 0 || len(f.journal) != 250 {
		t.Fatalf("windows=%d acked=%d left=%d, want one failed window and no acknowledgment", windows, len(f.acked), len(f.journal))
	}
}
