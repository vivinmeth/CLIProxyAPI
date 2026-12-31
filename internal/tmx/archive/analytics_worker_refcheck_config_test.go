package archive

import (
	"testing"
	"time"
)

// The ref-record check's settings (FLT-1279 Sol v2 r2): its own deadline and batch.
func TestWorkerRefCheckConfig(t *testing.T) {
	for _, tc := range []struct {
		name, timeout, batch string
		wantTimeout          time.Duration
		wantBatch            int
	}{
		{"defaults", "", "", 250 * time.Millisecond, defaultRefCheckBatch},
		{"custom", "1s", "50", time.Second, 50},
		{"invalid", "bad", "0", 250 * time.Millisecond, defaultRefCheckBatch},
		{"bounds", "31m", "10001", 250 * time.Millisecond, defaultRefCheckBatch},
		{"largest", "30m", "10000", 30 * time.Minute, maxRefCheckBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TMX_ANALYTICS_REF_CHECK_TIMEOUT", tc.timeout)
			t.Setenv("TMX_ANALYTICS_REF_CHECK_BATCH", tc.batch)
			l := workerLimitsFromEnv()
			if l.refCheck != tc.wantTimeout || l.refCheckBatch != tc.wantBatch {
				t.Fatalf("refCheck=%v refCheckBatch=%d, want %v and %d", l.refCheck, l.refCheckBatch, tc.wantTimeout, tc.wantBatch)
			}
		})
	}
}
