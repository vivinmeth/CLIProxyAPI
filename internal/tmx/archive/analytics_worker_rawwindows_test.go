package archive

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
// per event) sit ahead of 50 new requests. The new requests must land in the first turn, also
// when a slow database fits only one window per turn, and the backlog must still drain with
// every journal ID acknowledged exactly once.
func TestWorkerFreshRequestsBeatUpdateBacklog(t *testing.T) {
	for _, tc := range []struct{ name, windows string }{{"one_window_per_turn", "1"}, {"default_windows", ""}} {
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
// then the oldest IDs.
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
}

// The turn admits no window predicted to end past the raw budget: a window taking 60% of it
// leaves no room for a second.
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
	if windows != 1 || len(f.acked) != 100 {
		t.Fatalf("windows=%d acked=%d, want one window of 100", windows, len(f.acked))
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
