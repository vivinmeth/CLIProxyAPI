package archive

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWorkerRawIntervalConfig(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  time.Duration
	}{
		{"", 30 * time.Second},
		{"45s", 45 * time.Second},
		{" 1m ", time.Minute},
		{"30m", 30 * time.Minute},
		{"31m", 30 * time.Second},
		{"bad", 30 * time.Second},
		{"0s", 30 * time.Second},
		{"-1s", 30 * time.Second},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("TMX_ANALYTICS_RAW_INTERVAL", tc.value)
			if got := workerLimitsFromEnv().rawInterval; got != tc.want {
				t.Fatalf("interval=%v, want %v", got, tc.want)
			}
		})
	}
	// Like the other knobs, environment changes do not mutate a running worker.
	t.Setenv("TMX_ANALYTICS_RAW_INTERVAL", "45s")
	an := &analytics{}
	an.limits()
	t.Setenv("TMX_ANALYTICS_RAW_INTERVAL", "1ns")
	if an.limits().rawInterval != 45*time.Second {
		t.Fatal("worker reread the interval after configuration")
	}
}

func TestWorkerRawIntervalNotDue(t *testing.T) {
	f := newInterleaveFixture(t)
	l := defaultWorkerLimits
	l.rawInterval = 30 * time.Minute
	f.an.worker.limits = &l
	f.journal = []journalEntry{{id: 10, kind: "session", ref: "short"}}
	f.an.worker.hook = func(_ context.Context, stage string) error {
		if stage == "work_session" {
			f.insert(1)
			return errors.New("synthetic short unit")
		}
		return nil
	}
	if _, err := f.an.step(); err != nil {
		t.Fatal(err)
	}
	if len(f.mirrored) != 0 || len(f.acked) != 0 {
		t.Fatal("raw turn ran before its interval")
	}
}

func TestWorkerInterleavedRawFailureFinalizesMaintenance(t *testing.T) {
	f := newInterleaveFixture(t)
	l := defaultWorkerLimits
	l.rawInterval = time.Nanosecond
	f.an.worker.limits = &l
	f.journal = []journalEntry{{id: 10, kind: "requests_truncate", ref: "*"}, {id: 20, kind: "session", ref: "unstarted"}}
	rawTurns := 0
	failed := errors.New("synthetic raw finalization failure")
	f.an.worker.hook = func(_ context.Context, stage string) error {
		switch stage {
		case "work_request":
			rawTurns++
		case "work_session":
			t.Fatal("admitted maintenance after a raw failure")
		case "finalize":
			if rawTurns == 1 {
				rawTurns++
				return failed
			}
		case "raw_finalized":
			f.insert(1)
		case "work_requests_truncate":
			// No mirror needed for this successful maintenance fixture.
			f.an.reqMirror = nil
		}
		return nil
	}
	if _, err := f.an.step(); !errors.Is(err, failed) {
		t.Fatalf("raw failure not returned: %v", err)
	}
	if len(f.acked) != 1 || f.acked[0] != 10 {
		t.Fatalf("completed maintenance did not finalize, or raw/unstarted IDs were swallowed: %v", f.acked)
	}
}
