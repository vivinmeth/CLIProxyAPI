package archive

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Analytics uses environment configuration like the archive itself. Read once per worker.
func workerLimitsFromEnv() workerLimits {
	l := defaultWorkerLimits
	duration := func(key string, fallback time.Duration) time.Duration {
		if d, err := time.ParseDuration(strings.TrimSpace(os.Getenv(key))); err == nil && d > 0 && d <= l.legacy {
			return d
		}
		return fallback
	}
	l.rawInterval = duration("TMX_ANALYTICS_RAW_INTERVAL", l.rawInterval)
	l.expensive = duration("TMX_ANALYTICS_EXPENSIVE_TIMEOUT", l.expensive)
	if l.expensive >= l.legacy {
		l.expensive = defaultWorkerLimits.expensive
	}
	l.extended = duration("TMX_ANALYTICS_EXTENDED_TIMEOUT", l.extended)
	if l.extended <= l.expensive {
		l.extended = l.legacy
	}
	// The reconcile budget stands apart from the enclosing 30m one and may exceed it.
	if d, err := time.ParseDuration(strings.TrimSpace(os.Getenv("TMX_ANALYTICS_RECONCILE_TIMEOUT"))); err == nil && d > 0 && d <= maxReconcileBudget {
		l.reconcile = d
	}
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("TMX_ANALYTICS_DEADLINE_DEFERRALS"))); err == nil && n >= 1 && n <= 100 {
		l.deadlineDeferrals = n
	}
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("TMX_ANALYTICS_RAW_WINDOWS"))); err == nil && n >= 1 && n <= 100 {
		l.rawWindows = n
	}
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("TMX_ANALYTICS_SESSION_PARK_MESSAGES"))); err == nil && n >= 1 && n <= maxParkMessages {
		l.parkMessages = n
	}
	l.refCheck = duration("TMX_ANALYTICS_REF_CHECK_TIMEOUT", l.refCheck)
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("TMX_ANALYTICS_REF_CHECK_BATCH"))); err == nil && n >= 1 && n <= maxRefCheckBatch {
		l.refCheckBatch = n
	}
	return l
}
