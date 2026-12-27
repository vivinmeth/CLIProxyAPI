package archive

// Opening analytics (tokenmaxx fork, FLT-1216 F0). The first attempt runs at start, as before;
// when it fails (the analytics Postgres is down, or a schema statement hit its lock timeout) the
// archive keeps retrying in the background with capped, jittered exponential backoff, and starts
// the worker the moment an attempt succeeds. Meanwhile every archive change still queues its
// journal entry (journal, journaling), so nothing is lost while analytics is down.

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/requestlog"
	log "github.com/sirupsen/logrus"
)

const (
	analyticsRetryMin = 5 * time.Second
	analyticsRetryMax = 5 * time.Minute
)

// analyticsOpener is the open state while analytics is configured but not running yet.
type analyticsOpener struct {
	mu       sync.Mutex // guards closed and publishing a.an
	closed   bool
	cancel   context.CancelFunc
	done     chan struct{}
	retryMin time.Duration
	retryMax time.Duration

	attempts  atomic.Int64
	lastErr   atomic.Value // string
	lastStep  atomic.Value // string
	failingAt atomic.Int64 // unix seconds of the first failure, 0 once open
	nextAt    atomic.Int64 // unix seconds of the next attempt
	openedAt  atomic.Int64
}

// ErrAnalyticsNotOpen is returned while TMX_ANALYTICS_DSN is set but the analytics database could
// not be opened yet (the archive keeps retrying). It matches ErrAnalyticsOff, so callers that
// treat analytics as unavailable keep doing so.
var ErrAnalyticsNotOpen = fmt.Errorf("%w: not open yet, retrying", ErrAnalyticsOff)

// analyticsDB returns the running analytics layer (nil while off or still opening).
func (a *Archive) analyticsDB() *analytics { return a.an.Load() }

// journaling reports whether archive changes queue analytics journal entries: when analytics runs,
// and while it is configured but still opening.
func (a *Archive) journaling() bool { return a.an.Load() != nil || a.journalOn.Load() }

// pokeAnalytics wakes the worker after a journal write (no-op while analytics is not running).
func (a *Archive) pokeAnalytics() {
	if an := a.an.Load(); an != nil {
		an.poke()
	}
}

// analyticsDSN is the configured analytics database ("" when analytics is off).
func analyticsDSN() string { return strings.TrimSpace(os.Getenv("TMX_ANALYTICS_DSN")) }

// startAnalytics connects to TMX_ANALYTICS_DSN when set. Failures never disable the archive: the
// open is retried in the background until it succeeds or the archive closes.
func (a *Archive) startAnalytics(ctx context.Context) {
	dsn := analyticsDSN()
	if dsn == "" {
		// Nothing reads the journal: stop the usage-row triggers filling it.
		if rl := requestlog.Default(); rl != nil {
			dropRequestTriggers(ctx, rl.DB(), rl.Schema()+".requests")
		}
		return
	}
	a.journalOn.Store(true)
	op := &analyticsOpener{done: make(chan struct{}), retryMin: analyticsRetryMin, retryMax: analyticsRetryMax}
	var octx context.Context
	octx, op.cancel = context.WithCancel(context.Background())
	a.opener.Store(op)
	if op.attempt(octx, a, dsn) {
		close(op.done)
		return
	}
	go op.retry(octx, a, dsn)
}

// attempt runs one open; true when analytics now runs (or the archive closed meanwhile).
func (op *analyticsOpener) attempt(ctx context.Context, a *Archive, dsn string) bool {
	n := op.attempts.Add(1)
	an, err := openAnalytics(ctx, a, dsn)
	if err != nil {
		if op.failingAt.Load() == 0 {
			op.failingAt.Store(time.Now().Unix())
		}
		// Only our fixed step, class and SQLSTATE leave this function: a driver error can carry
		// the DSN (a password in its query string, a malformed URL quoted back), so neither the
		// status endpoint nor the log ever formats it.
		safe := safeOpenError(err)
		op.lastErr.Store(safe.Error())
		op.lastStep.Store(safe.stage)
		log.WithFields(log.Fields{"attempt": n, "step": safe.stage, "class": safe.class, "sqlstate": safe.state,
			"lock_timeout": safe.class == "lock_timeout"}).Warn("tmx analytics: open failed; retrying")
		return ctx.Err() != nil
	}
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.closed {
		_ = an.db.Close()
		return true
	}
	op.failingAt.Store(0)
	op.lastErr.Store("")
	op.lastStep.Store("")
	op.nextAt.Store(0)
	op.openedAt.Store(time.Now().Unix())
	a.an.Store(an)
	go an.run()
	if n > 1 {
		log.WithField("attempts", n).Info("tmx analytics: on (after retrying)")
	} else {
		log.Info("tmx analytics: on")
	}
	return true
}

// safeOpenError reduces an open failure to fixed text, as safeWorkerError does for the worker:
// the step that failed, a class, and the SQLSTATE when the server sent one. Error() is
// "<step>:<class>[:<SQLSTATE>]"; Unwrap keeps the private cause for in-process diagnosis only.
func safeOpenError(err error) *workerError {
	step := openStep(err)
	if step == "" {
		step = "open"
	}
	step = strings.ReplaceAll(step, " ", "_")
	state := ""
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) {
		candidate := pg.SQLState()
		if len(candidate) == 5 && strings.IndexFunc(candidate, func(r rune) bool { return !(r >= '0' && r <= '9' || r >= 'A' && r <= 'Z') }) == -1 {
			state = candidate
		}
	}
	var parse *pgconn.ParseConfigError
	var connect *pgconn.ConnectError
	class := "error"
	switch {
	case errors.As(err, &parse):
		class = "dsn"
	case state == "55P03":
		class = "lock_timeout"
	case strings.HasPrefix(state, "28"):
		class = "auth"
	case errors.Is(err, context.DeadlineExceeded) || pgconn.Timeout(err):
		class = "timeout"
	case errors.Is(err, context.Canceled):
		class = "canceled"
	case errors.As(err, &connect):
		class = "connect"
	case state != "":
		class = "sql"
	case lostConnection(err):
		class = "connection"
	}
	return &workerError{stage: step, class: class, state: state, cause: err}
}

// retry keeps attempting with capped, jittered exponential backoff until an open succeeds or the
// archive closes.
func (op *analyticsOpener) retry(ctx context.Context, a *Archive, dsn string) {
	defer close(op.done)
	delay := op.retryMin
	for {
		// ±20% jitter so instances (or a restart storm) don't retry in step.
		wait := delay + time.Duration((rand.Float64()*0.4-0.2)*float64(delay))
		op.nextAt.Store(time.Now().Add(wait).Unix())
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if op.attempt(ctx, a, dsn) {
			return
		}
		delay = min(delay*2, op.retryMax)
	}
}

// close stops retrying (archive shutdown) and waits for an attempt in progress to finish.
func (op *analyticsOpener) close() {
	op.mu.Lock()
	op.closed = true
	op.mu.Unlock()
	op.cancel()
	<-op.done
}

// openState is what the status endpoint reports while analytics is configured but not running.
func (op *analyticsOpener) openState() map[string]any {
	lastErr, _ := op.lastErr.Load().(string)
	step, _ := op.lastStep.Load().(string)
	st := map[string]any{
		"state":           "retrying",
		"attempts":        op.attempts.Load(),
		"last_open_error": lastErr,
		"failing_step":    step,
	}
	if at := op.failingAt.Load(); at > 0 {
		st["failing_since"] = time.Unix(at, 0).UTC()
	}
	if at := op.nextAt.Load(); at > 0 {
		st["next_attempt_at"] = time.Unix(at, 0).UTC()
	}
	return st
}

// AnalyticsOpenState reports the open retry state while TMX_ANALYTICS_DSN is set but analytics is
// not running (nil when analytics runs or is not configured).
func (a *Archive) AnalyticsOpenState() map[string]any {
	if a == nil || a.an.Load() != nil {
		return nil
	}
	op := a.opener.Load()
	if op == nil {
		return nil
	}
	return op.openState()
}

// analyticsUnavailable is the error for an analytics call while it is not running.
func (a *Archive) analyticsUnavailable() error {
	if a.journalOn.Load() {
		return ErrAnalyticsNotOpen
	}
	return ErrAnalyticsOff
}

// closeAnalytics stops the open retries and the worker (archive shutdown).
func (a *Archive) closeAnalytics() {
	if op := a.opener.Load(); op != nil {
		op.close()
	}
	if an := a.an.Load(); an != nil {
		an.close()
	}
}
