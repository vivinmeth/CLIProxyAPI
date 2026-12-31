package archive

// Serial journal execution with exact selected-ID outcomes. Raw turns also run between
// maintenance units; analytics writes and primary acknowledgments are separate commits.
import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	log "github.com/sirupsen/logrus"
)

type workerLimits struct {
	legacy, raw, rawInterval, expensive, extended, finalize, deferFor time.Duration
	// reconcile bounds one full request reconciliation (requests_truncate), apart from the
	// legacy budget so a large table finishes in one pass instead of deferring and restarting.
	reconcile         time.Duration
	deadlineDeferrals int
	// rawWindows caps the raw windows (journalBatch/10 refs per raw class each) one raw turn
	// drains; the raw budget bounds the turn's time as well (see rawTurn).
	rawWindows int
	// parkMessages is the most pending messages (those after the unchanged prefix) an imported
	// session may need before the worker parks it instead of extracting it (FLT-1279).
	parkMessages int
	// sizeCheck bounds the cheap size check of one pass's session units (parkOversized).
	sizeCheck time.Duration
}

// defaultReconcileBudget gives prod's 6.56M-row tmx.requests (FLT-1216) 2x headroom at 109k
// rows/min. Prod's pass at 7250e2b97 ran near 205k rows/min (about 32 minutes, just past the old
// 30m cap); a slower database needs TMX_ANALYTICS_RECONCILE_TIMEOUT.
const defaultReconcileBudget = 2 * time.Hour

// maxReconcileBudget is the largest TMX_ANALYTICS_RECONCILE_TIMEOUT accepted.
const maxReconcileBudget = 24 * time.Hour

var defaultWorkerLimits = workerLimits{
	legacy: 30 * time.Minute, raw: 15 * time.Second, rawInterval: 30 * time.Second, expensive: 30 * time.Second,
	extended: 5 * time.Minute, finalize: 10 * time.Second, deferFor: 60 * time.Second,
	reconcile: defaultReconcileBudget, deadlineDeferrals: 3, rawWindows: defaultRawWindows,
	parkMessages: defaultParkMessages, sizeCheck: 15 * time.Second,
}

// defaultParkMessages stays under Prefetch's prefetchMaxBatch (20,000 hashes, counting each
// message's manifest and its leaves), past which the rest of a session is read from R2 one blob
// at a time. FLT-1216's 67,336-message session needed about 47k serial reads (40 to 80 minutes),
// far past the 5-minute extended budget, so it deferred and then dead-lettered.
const defaultParkMessages = 10000

// maxParkMessages is the largest TMX_ANALYTICS_SESSION_PARK_MESSAGES accepted.
const maxParkMessages = 10000000

// parkedError is the failed-row error of a parked session: a fixed code, never a cause.
const parkedError = "parked:size"

// defaultRawWindows lets one raw turn copy up to 2,000 refs per raw class (FLT-1216: one 100-ref
// window per turn left an update backlog ahead of new requests for hours).
const defaultRawWindows = 20

type journalRef struct{ kind, ref string }

type workerState struct {
	configOnce                                                             sync.Once
	configured                                                             workerLimits
	deadlineDeferrals                                                      map[journalRef]int // step's mutex owns this; resets on restart
	limits                                                                 *workerLimits      // immutable once run starts; shortened only by owned tests
	stopping                                                               atomic.Bool
	passes, completedAt, deferred, unknown, unknownKinds, finalizeFailures atomic.Int64
	phase, finalizeCode                                                    atomic.Value // fixed safe codes only
	phaseAt                                                                atomic.Int64
	// parked counts sessions this process parked (new parked records), since boot.
	parked atomic.Int64
	// unparked holds session refs an explicit unpark queued: the next unit of each that reaches
	// the cap decision skips the cap once, and uses the exemption up there, whatever follows.
	// step's mutex owns it; it resets on restart, when they park again.
	unparked map[string]bool
	// sizeStalls counts, per session ref, size checks that used the unit's whole budget
	// (FLT-1279). Like deadlineDeferrals it puts the ref with the known stallers on the extended
	// budget, but it never exhausts and never ends a unit. step's mutex owns it.
	sizeStalls map[journalRef]int
	// stalls is each maintenance class whose last pass with units hit a unit's own deadline.
	stallMu sync.Mutex
	stalls  map[string]classStall
	// Synchronous test boundary, never an abandoned-work goroutine.
	hook func(context.Context, string) error
}

func (an *analytics) limits() workerLimits {
	if an.worker.limits != nil {
		return *an.worker.limits
	}
	an.worker.configOnce.Do(func() { an.worker.configured = workerLimitsFromEnv() })
	return an.worker.configured
}

func (an *analytics) unitBudget(u *journalUnit) time.Duration {
	if an.stalledBefore(u) {
		return an.limits().extended
	}
	return an.limits().expensive
}

// Backfill explicitly rearms replayed refs. Queue and reset under the worker lock so a new
// row cannot be selected while its previous deadline cap still applies. Failed inserts keep
// their cap; ordinary ingest/capture journal writes never rearm a failed ref.
//
// Nothing to queue takes no lock. The lock wait gives up when ctx ends, so a canceled request
// never waits out a worker pass; once held, each ref is queued and its cap reset under it.
func (an *analytics) replayJournal(ctx context.Context, refs [][2]string) error {
	if len(refs) == 0 {
		return nil
	}
	if err := an.lockWorker(ctx); err != nil {
		return err
	}
	defer an.mu.Unlock()
	return an.queueReplayLocked(ctx, refs)
}

// queueReplayLocked queues refs and resets their deadline caps. The caller holds the worker lock.
func (an *analytics) queueReplayLocked(ctx context.Context, refs [][2]string) error {
	for _, ref := range refs {
		if _, err := an.a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref) VALUES ($1, $2)`, ref[0], ref[1]); err != nil {
			return err
		}
		delete(an.worker.deadlineDeferrals, journalRef{ref[0], ref[1]})
		delete(an.worker.sizeStalls, journalRef{ref[0], ref[1]})
	}
	return nil
}

// lockWorker takes the worker lock, or returns ctx's error once ctx ends first. sync.Mutex has
// no context-aware Lock, so it polls TryLock with a short, growing pause.
func (an *analytics) lockWorker(ctx context.Context) error {
	pause := time.Millisecond
	for !an.mu.TryLock() {
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		pause = min(pause*2, 50*time.Millisecond)
	}
	return nil
}

func (an *analytics) phase(code string) {
	an.worker.phaseAt.Store(time.Now().Unix())
	an.worker.phase.Store(code)
}
func (an *analytics) boundary(ctx context.Context, code string) error {
	if an.worker.hook != nil {
		return an.worker.hook(ctx, code)
	}
	return nil
}

// Error() contains only our fixed stage, class and SQLSTATE. Unwrap retains the private
// cause for in-process diagnosis; neither status nor logs format the underlying message.
type workerError struct {
	stage, class, state string
	cause               error
}

func (e *workerError) Error() string {
	code := e.stage + ":" + e.class
	if e.state != "" {
		code += ":" + e.state
	}
	return code
}
func (e *workerError) Unwrap() error { return e.cause }
func safeWorkerError(stage string, err error) error {
	var safe *workerError
	if errors.As(err, &safe) {
		return safe
	}
	class := "error"
	var unknown *unknownCommit
	var rejected *commitRejected
	switch {
	case errors.As(err, &unknown):
		class = "unknown_commit_" + commitCause(unknown.err)
	case errors.As(err, &rejected):
		class = "commit_rejected" // the SQLSTATE follows as the state
	case errors.Is(err, context.DeadlineExceeded):
		class = "timeout"
	case errors.Is(err, context.Canceled):
		class = "canceled"
	case lostConnection(err):
		class = "connection"
	}
	state := ""
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) {
		candidate := pg.SQLState()
		if len(candidate) == 5 && strings.IndexFunc(candidate, func(r rune) bool { return !(r >= '0' && r <= '9' || r >= 'A' && r <= 'Z') }) == -1 {
			state = candidate
		}
	}
	return &workerError{stage: stage, class: class, state: state, cause: err}
}

type journalOutcome uint8

const (
	workUnstarted journalOutcome = iota
	workCompleted
	workDeferred
	workFailed
	workUnknownCommit
	// workParked: an oversized session, recorded as a parked failed row (or already parked) and
	// acknowledged without extraction. It consumes no attempt and never clears failed rows.
	workParked
	// workUnjudged: a session whose size couldn't be judged (any error before the verdict). It
	// defers like a deadline deferral (not_before moves by deferFor) but uses no attempt and no
	// extraction deadline allowance, is never prefetched and never writes a failed row.
	workUnjudged
)

// A unit owns exactly these selected entries, even if a newer same-ref row arrives during work.
type journalUnit struct {
	entries           []journalEntry
	outcome           journalOutcome
	err               error
	proxyKeys         []string
	parent            context.Context // the enclosing maintenance budget, distinct from this unit's deadline
	deadlineExhausted bool
	// ownDeadline: this run used its whole own budget (counted as a deadline deferral).
	ownDeadline bool
	// parkRecord: a workParked unit writes a new parked record; false when one already exists.
	parkRecord bool
}

// A failed COMMIT may have committed. It must be replayed without acknowledging or consuming
// an ordinary-error attempt. All state writes are idempotent; no cross-database transaction exists.
type unknownCommit struct{ err error }

func (e *unknownCommit) Error() string { return "analytics commit outcome unknown" }
func (e *unknownCommit) Unwrap() error { return e.err }

// commitRejected is a COMMIT the server answered with an ERROR. PostgreSQL rolled the
// transaction back, so the outcome is known: the work failed and follows the ordinary attempts,
// backoff and ceiling.
type commitRejected struct{ err error }

func (e *commitRejected) Error() string { return "analytics commit rejected" }
func (e *commitRejected) Unwrap() error { return e.err }

// commitWork commits, and names how a failed COMMIT ended: rejected by the server (rolled
// back), or unknown (lost or missing reply, timeout, or a FATAL/PANIC ending the session, which
// can follow a durable commit record).
func commitWork(tx *sql.Tx) error {
	if err := tx.Commit(); err != nil {
		if serverRejected(err) {
			return &commitRejected{err}
		}
		return &unknownCommit{err}
	}
	return nil
}

// pgSeverity is a server error's unlocalized severity, or "" when err carries none.
func pgSeverity(err error) string {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return ""
	}
	if pg.SeverityUnlocalized != "" {
		return pg.SeverityUnlocalized
	}
	return pg.Severity
}

// serverRejected reports an ERROR: the statement or COMMIT failed and nothing was committed.
func serverRejected(err error) bool { return pgSeverity(err) == "ERROR" }

// commitUnit commits a work unit's analytics transaction (session, thread, commit and PR
// extraction) through commitWork. The owned-test boundary runs after a COMMIT the server
// applied, so a test can report a lost reply while the data has landed.
func (an *analytics) commitUnit(ctx context.Context, tx *sql.Tx) error {
	if err := commitWork(tx); err != nil {
		return err
	}
	if err := an.boundary(ctx, "unit_committed"); err != nil {
		return &unknownCommit{err}
	}
	return nil
}

// lostConnection reports a broken connection, including a FATAL or PANIC that ends the
// session. The server may have applied the write whose reply was lost (an autocommit statement,
// or a COMMIT), so the outcome is unknown. It is the one predicate for every work write.
func lostConnection(err error) bool {
	switch pgSeverity(err) {
	case "FATAL", "PANIC":
		return true
	}
	var network net.Error
	return errors.Is(err, driver.ErrBadConn) || errors.As(err, &network) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// commitCause names a failed COMMIT with a fixed token for diagnosis only. Every case stays an
// unknown outcome and retains its obligations; none is treated as definitely not committed.
// A bare context.Canceled is left to "other": pgx returns it mid-flight as well as before send.
func commitCause(err error) string {
	switch {
	case errors.Is(err, sql.ErrTxDone):
		return "tx_done" // database/sql rolled back after its context ended
	case err == context.DeadlineExceeded, pgconn.SafeToRetry(err):
		return "presend" // database/sql's pre-commit check, or pgconn sent nothing
	case pgconn.Timeout(err):
		return "inflight_timeout"
	case lostConnection(err):
		return "conn"
	}
	return "other"
}

var expensiveKinds = []string{"session", "proxy", "requests_truncate", "thread", "commit", "prompt", "attachment", "pull_request"}

// Each class gets a reserved selection window, so expensive work cannot hide raw mirrors.
// Ten non-session windows (including unknown kinds) sum to journalBatch; session retains its
// sessionBatch ceiling. Explicit ordering applies inside each class and over the result.
func (an *analytics) selectWork(ctx context.Context) ([]journalEntry, error) {
	return an.selectJournalClasses(ctx, `'request','exchange','proxy','requests_truncate','thread','commit',
			'prompt','attachment','pull_request','session','?'`)
}

func (an *analytics) selectRawWork(ctx context.Context) ([]journalEntry, error) {
	return an.selectJournalClasses(ctx, `'request','exchange'`)
}

var rawKinds = []string{"request", "exchange"}

// newestRawScan bounds the newest-first raw selection to this many journal rows of any kind.
const newestRawScan = journalBatch

// selectNewestRaw takes up to journalBatch/10 ready IDs per raw class from the newest
// newestRawScan journal rows, newest first. The scan has no WHERE clause: kind and readiness
// are computed per row and filtered here, so its cost is a primary-key walk of newestRawScan
// rows, whatever the backlog's size or kind mix (the journal's only index is its id key). Raw
// entries older than that window wait for the seed and keyset windows (rawTurn).
func (an *analytics) selectNewestRaw(ctx context.Context) ([]journalEntry, error) {
	rows, err := an.a.db.QueryContext(ctx, `SELECT id, kind, ref, attempts, not_before IS NULL OR not_before <= now()
		FROM `+journalTable+` ORDER BY id DESC LIMIT $1`, newestRawScan)
	if err != nil {
		return nil, err
	}
	taken := map[string]int{}
	var entries []journalEntry
	for rows.Next() {
		var e journalEntry
		var ready bool
		if err = rows.Scan(&e.id, &e.kind, &e.ref, &e.attempts, &ready); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if ready && (e.kind == "request" || e.kind == "exchange") && taken[e.kind] < journalBatch/10 {
			taken[e.kind]++
			entries = append(entries, e)
		}
	}
	if err = closeRows(rows); err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].id < entries[j].id })
	return entries, nil
}

// selectRawAfter is an oldest-first raw window that resumes each listed class after its own
// cursor (keyset), so later windows never walk again over IDs a turn already passed.
func (an *analytics) selectRawAfter(ctx context.Context, kinds []string, after []int64) ([]journalEntry, error) {
	rows, err := an.a.db.QueryContext(ctx, `SELECT j.id, j.kind, j.ref, j.attempts
		FROM unnest($1::text[], $2::bigint[]) AS c(kind, after) CROSS JOIN LATERAL (
			SELECT id, kind, ref, attempts FROM `+journalTable+`
			WHERE kind = c.kind AND id > c.after AND (not_before IS NULL OR not_before <= now())
			ORDER BY id LIMIT $3
		) j ORDER BY j.id`, pgTextArray(kinds), pgInt64Array(after), journalBatch/10)
	if err != nil {
		return nil, err
	}
	return scanJournal(rows)
}

// classes is a fixed SQL list from the two selectors above, never external input.
func (an *analytics) selectJournalClasses(ctx context.Context, classes string) ([]journalEntry, error) {
	rows, err := an.a.db.QueryContext(ctx, `WITH classes AS (
		SELECT unnest(ARRAY[`+classes+`]) AS kind
	) SELECT j.id, j.kind, j.ref, j.attempts FROM classes c CROSS JOIN LATERAL (
		SELECT id, kind, ref, attempts FROM `+journalTable+`
		WHERE (kind = c.kind OR (c.kind = '?' AND kind NOT IN
			('request','exchange','proxy','requests_truncate','thread','commit','prompt','attachment','pull_request','session')))
		AND (not_before IS NULL OR not_before <= now()) ORDER BY id
		LIMIT CASE WHEN c.kind = 'session' THEN $1::bigint ELSE $2::bigint END
	) j ORDER BY j.id`, sessionBatch, journalBatch/10)
	if err != nil {
		return nil, err
	}
	return scanJournal(rows)
}

func scanJournal(rows *sql.Rows) ([]journalEntry, error) {
	var entries []journalEntry
	var err error
	for rows.Next() {
		var e journalEntry
		if err = rows.Scan(&e.id, &e.kind, &e.ref, &e.attempts); err != nil {
			_ = rows.Close()
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, closeRows(rows)
}

// Units and refs keep first-ID order; maps are only used to coalesce, never to schedule.
func makeUnits(entries []journalEntry) map[string][]*journalUnit {
	classes := map[string][]*journalUnit{}
	byRef := map[string]*journalUnit{}
	for _, e := range entries {
		key := e.kind + "\x00" + e.ref
		u := byRef[key]
		if u == nil {
			u = &journalUnit{}
			byRef[key] = u
			classes[e.kind] = append(classes[e.kind], u)
		}
		u.entries = append(u.entries, e)
	}
	return classes
}

func (an *analytics) executeUnit(ctx context.Context, u *journalUnit) {
	e := u.entries[0]
	key := journalRef{e.kind, e.ref}
	limited := false
	for _, kind := range expensiveKinds {
		limited = limited || e.kind == kind && kind != "requests_truncate"
	}
	// capFor is a session's cap decision, made once its message set has loaded (FLT-1279): an
	// unpark's one exemption is used up there, before any prefetch, whatever follows.
	capFor := func(ref string) int {
		if an.worker.unparked[ref] {
			delete(an.worker.unparked, ref)
			return 0
		}
		return an.limits().parkMessages
	}
	if limited && an.worker.deadlineDeferrals[key] >= an.limits().deadlineDeferrals {
		// A session over its cap parks, and one whose size can't be judged defers, before the
		// terminal record: an exhausted extraction allowance never decides a size (FLT-1279).
		if e.kind == "session" {
			if _, err := an.loadJudged(ctx, e.ref, capFor); an.sizeVerdict(ctx, u, err) {
				return
			}
		}
		// A failed finalize must retry the terminal record, never the expensive write.
		u.outcome, u.err, u.deadlineExhausted = workFailed, context.DeadlineExceeded, true
		return
	}
	refs := make([]string, 0, len(u.entries))
	seen := map[string]bool{}
	for _, entry := range u.entries {
		if !seen[entry.ref] {
			refs = append(refs, entry.ref)
			seen[entry.ref] = true
		}
	}
	err := an.boundary(ctx, "work_"+e.kind)
	if err == nil {
		switch e.kind {
		case "request":
			err = an.syncRequestRows(ctx, refs)
		case "exchange":
			_, err = an.exchMirror.copy(ctx, `trace_id = ANY($1::text[])`, pgArray(refs))
			if err == nil {
				err = an.boundary(ctx, "mirror_committed")
			}
			if err == nil {
				u.proxyKeys, err = an.proxyKeysForTraces(ctx, refs)
			}
		case "requests_truncate":
			_, err = an.reconcileAllRequests(ctx)
		case "session":
			// The cap holds on the message set extraction reads (FLT-1279).
			err = an.extractImportedBatch(ctx, refs, capFor)[e.ref]
		case "proxy":
			err = an.extractProxy(ctx, e.ref)
		case "thread":
			err = an.extractThread(ctx, e.ref)
		case "commit":
			err = an.extractCommit(ctx, e.ref)
		case "prompt":
			err = an.extractPrompts(ctx, refs)[e.ref]
		case "attachment":
			_, err = an.attMirror.copy(ctx, `id = ANY($1::text[])`, pgTextArray(refs))
		case "pull_request":
			err = an.extractPullRequest(ctx, e.ref)
		default:
			return // unknown kinds retain their obligations
		}
	}
	u.err = err
	if an.sizeVerdict(ctx, u, err) {
		return
	}
	// Only a definite error becomes workFailed, the one outcome that consumes an attempt and,
	// at the ceiling, dead-letters and acknowledges. Exhausted own deadlines also take that
	// terminal path below. Definite errors include a COMMIT the server rejected
	// (commitRejected: it rolled back). An unknown COMMIT or a lost connection is retained like
	// a deferral: not_before moves by deferFor, attempts stay unchanged, and it never reaches
	// the ceiling.
	var unknown *unknownCommit
	switch {
	case errors.As(err, &unknown):
		u.outcome = workUnknownCommit
	case err == nil:
		u.outcome = workCompleted
	case ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		u.outcome = workDeferred
	case lostConnection(err):
		u.outcome = workUnknownCommit
	default:
		u.outcome = workFailed
	}
	parent := u.parent
	if parent == nil {
		parent = an.ctx
	}
	if limited && u.outcome == workDeferred && ctx.Err() == context.DeadlineExceeded &&
		(parent == nil || parent.Err() == nil) && !an.worker.stopping.Load() &&
		(an.ctx == nil || an.ctx.Err() == nil) {
		if an.worker.deadlineDeferrals == nil {
			an.worker.deadlineDeferrals = make(map[journalRef]int)
		}
		an.worker.deadlineDeferrals[key]++
		u.ownDeadline = true
		if an.worker.deadlineDeferrals[key] >= an.limits().deadlineDeferrals {
			u.outcome, u.deadlineExhausted = workFailed, true
			log.WithFields(log.Fields{"kind": e.kind, "ref": e.ref}).Warn("tmx analytics: unit deadline deferrals exhausted")
		}
	}
}

// rawTurn drains raw windows, each finalizing only its own selected IDs, with fresh
// lifecycle-rooted budgets even when the maintenance context has expired. Callers hold the
// worker lock throughout.
//
// seed is the oldest-first raw window: the step's own selection, or for an interleaved turn a
// fresh one taken here. The seed window always runs, as the only window did before FLT-1216
// P3. When a raw class filled its seed window (a backlog), up to three kinds of window run:
//
//  1. newest: selectNewestRaw's bounded scan of the newest journal rows. It runs first, so the
//     newest ready raw IDs (fresh requests, unless more than journalBatch/10 newer raw entries
//     of their class or more than newestRawScan newer journal rows sit above them) do not wait
//     behind a backlog of journaled updates (a bulk statement journals up to bulkJournalRows
//     refs per event). If it fails or times out, the turn goes on with the seed.
//  2. seed: minus the IDs the newest window acknowledged.
//  3. keyset: oldest-first windows that resume after the seed's last ID, only for classes
//     that filled their previous window.
//
// Order is safe because both raw mirrors copy the source row's state at copy time (upsert, or
// delete when gone): a newer entry synced first leaves its older same-ref entries as separate
// obligations, which re-copy current state later.
//
// A keyset window starts only while the last window completed every unit, the turn has run
// fewer than rawWindows windows (the newest and seed windows count, and always run), and the
// elapsed time plus the slowest window so far stays within the raw budget. Each window keeps
// the per-class and selection budgets one window always had, so a turn can run past the raw
// budget by the windows it must run plus one admitted late. Any failed, deferred or unknown
// outcome ends the turn, so an outage touches no more than one window's refs per turn.
func (an *analytics) rawTurn(seed map[string][]*journalUnit) ([]*journalUnit, error) {
	l := an.limits()
	start := time.Now()
	running := func() bool { return an.ctx.Err() == nil && !an.worker.stopping.Load() }
	if seed == nil {
		an.phase("select_raw")
		selectCtx, selectCancel := context.WithTimeout(an.ctx, l.raw)
		fresh, err := an.selectRawWork(selectCtx)
		selectCancel()
		if err != nil {
			return nil, safeWorkerError("select_raw", err)
		}
		seed = makeUnits(fresh)
	}
	// Each class's keyset cursor starts after its last seed ID; only full classes continue.
	var active []string
	var after []int64
	for _, kind := range rawKinds {
		n, last := 0, int64(0)
		for _, u := range seed[kind] {
			for _, e := range u.entries {
				n++
				last = max(last, e.id)
			}
		}
		if n >= journalBatch/10 {
			active, after = append(active, kind), append(after, last)
		}
	}

	var all []*journalUnit
	var slowest time.Duration
	windows := 0
	// run executes and finalizes one window; false ends the turn.
	run := func(classes map[string][]*journalUnit, began time.Time) (bool, error) {
		windows++
		units := an.rawWindow(classes)
		all = append(all, units...)
		if err := an.finalizePhase(units); err != nil {
			return false, err
		}
		for _, u := range units {
			if u.outcome != workCompleted {
				return false, nil
			}
		}
		slowest = max(slowest, time.Since(began))
		return true, nil
	}

	if len(active) > 0 && running() {
		began := time.Now()
		an.phase("select_raw")
		selectCtx, selectCancel := context.WithTimeout(an.ctx, l.raw)
		newest, err := an.selectNewestRaw(selectCtx)
		selectCancel()
		switch {
		case err != nil:
			log.WithField("error", safeWorkerError("select_newest", err).Error()).Warn("tmx analytics: newest raw selection failed, using the oldest window")
		case len(newest) > 0:
			ok, errRun := run(makeUnits(newest), began)
			if errRun != nil || !ok {
				return all, errRun
			}
			done := map[int64]bool{}
			for _, e := range newest {
				done[e.id] = true
			}
			seed = withoutIDs(seed, done)
		}
	}
	if !running() {
		return all, nil
	}
	if ok, err := run(seed, time.Now()); err != nil || !ok {
		return all, err
	}
	for len(active) > 0 && windows < l.rawWindows && running() && time.Since(start)+slowest <= l.raw {
		began := time.Now()
		an.phase("select_raw")
		selectCtx, selectCancel := context.WithTimeout(an.ctx, l.raw)
		entries, err := an.selectRawAfter(selectCtx, active, after)
		selectCancel()
		if err != nil {
			// The seed window, all a turn did before P3, has run; the next turn resumes.
			log.WithField("error", safeWorkerError("select_keyset", err).Error()).Warn("tmx analytics: keyset raw selection failed, ending the raw turn")
			return all, nil
		}
		classes := makeUnits(entries)
		var nextActive []string
		var nextAfter []int64
		for i, kind := range active {
			n, last := 0, after[i]
			for _, u := range classes[kind] {
				for _, e := range u.entries {
					n++
					last = max(last, e.id)
				}
			}
			if n >= journalBatch/10 {
				nextActive, nextAfter = append(nextActive, kind), append(nextAfter, last)
			}
		}
		active, after = nextActive, nextAfter
		if ok, errRun := run(classes, began); errRun != nil || !ok {
			return all, errRun
		}
	}
	return all, nil
}

// withoutIDs drops the given journal IDs from a window's units, keeping first-ID order.
func withoutIDs(classes map[string][]*journalUnit, ids map[int64]bool) map[string][]*journalUnit {
	kept := map[string][]*journalUnit{}
	for kind, us := range classes {
		for _, u := range us {
			left := &journalUnit{}
			for _, e := range u.entries {
				if !ids[e.id] {
					left.entries = append(left.entries, e)
				}
			}
			if len(left.entries) > 0 {
				kept[kind] = append(kept[kind], left)
			}
		}
	}
	return kept
}

// rawWindow copies one window's raw classes, one unit per class, each on its own raw budget.
func (an *analytics) rawWindow(classes map[string][]*journalUnit) []*journalUnit {
	var raw []*journalUnit
	for _, kind := range rawKinds {
		if len(classes[kind]) == 0 {
			continue
		}
		u := &journalUnit{}
		for _, group := range classes[kind] {
			u.entries = append(u.entries, group.entries...)
		}
		raw = append(raw, u)
		if an.ctx.Err() != nil || an.worker.stopping.Load() {
			break
		}
		an.phase("raw")
		unitCtx, unitCancel := context.WithTimeout(an.ctx, an.limits().raw)
		an.executeUnit(unitCtx, u)
		unitCancel()
		an.keepLinkDirt(u)
	}
	return raw
}

// Raw classes have reserved windows and commit their bookkeeping first, then again at
// due boundaries between serial maintenance units; under a backlog each raw turn drains
// several windows, the newest IDs first (rawTurn). A running unit is never interrupted:
// an extended session can delay the next turn by its full budget. Full reconciliation
// runs as one unit with its own budget (reconcile, default 2h) and snapshot (interleaving
// its batches could overwrite a raw update after acknowledgment). Whole-table
// link/attribution refresh is unchanged.
func (an *analytics) step() (bool, error) {
	an.mu.Lock()
	defer an.mu.Unlock()
	if an.worker.stopping.Load() || an.ctx.Err() != nil {
		return false, nil
	}
	an.lastRunUnix.Store(time.Now().Unix())
	an.phase("select")
	defer an.phase("idle")
	ctx, cancel := context.WithTimeout(an.ctx, an.limits().legacy)
	defer cancel()
	entries, err := an.selectWork(ctx)
	if err != nil {
		return false, safeWorkerError("select", err)
	}
	classes := makeUnits(entries)
	var unknownKinds int64
	for kind, us := range classes {
		known := kind == "request" || kind == "exchange"
		for _, k := range expensiveKinds {
			known = known || kind == k
		}
		if !known {
			for _, u := range us {
				unknownKinds += int64(len(u.entries))
			}
		}
	}
	an.worker.unknownKinds.Store(unknownKinds) // selected snapshot gauge, never an error/event count
	if len(entries) == 0 {
		return false, nil
	}

	raw, err := an.rawTurn(classes)
	if err != nil {
		return false, err
	}
	// Preserve the once-per-step startup boundary used by owned integration tests.
	if err = an.boundary(an.ctx, "raw_finalized"); err != nil {
		return false, safeWorkerError("raw_boundary", err)
	}
	lastRaw := time.Now()
	// Fresh selection sees requests arriving during this maintenance pass, without
	// selecting its still-unacknowledged maintenance IDs a second time.
	interleave := func() error {
		if an.worker.stopping.Load() || an.ctx.Err() != nil || time.Since(lastRaw) < an.limits().rawInterval {
			return nil
		}
		_, errTurn := an.rawTurn(nil)
		lastRaw = time.Now()
		return errTurn
	}

	// Oversized sessions are parked and acknowledged before any maintenance unit runs, so none
	// of them is prefetched or extracted, and sessions the size check couldn't judge defer
	// (FLT-1279).
	sized, rest := an.parkOversized(classes["session"])
	classes["session"] = rest
	if err = an.finalizePhase(sized); err != nil {
		return false, err
	}

	// Keep the whole reconcile first in maintenance, with its own budget (reconcile): it starts
	// before, and does not spend, the enclosing legacy budget the other units share. A reconcile
	// past its budget defers as before, outside the deadline cap. Other extraction units retain
	// bounded individual turns and explicit outcomes.
	var legacy []*journalUnit
	var rawErr error
	run := func(u *journalUnit, parent context.Context, budget time.Duration) {
		an.phase("maintenance")
		unitCtx, unitCancel := context.WithTimeout(parent, budget)
		u.parent = parent
		an.executeUnit(unitCtx, u)
		unitCancel()
		an.keepLinkDirt(u)
		// Also check after the last unit, or the one that exhausts its parent.
		// A raw failure stops admission, but completed maintenance still finalizes.
		rawErr = interleave()
	}
	for _, u := range classes["requests_truncate"] {
		legacy = append(legacy, u)
		if rawErr != nil || an.worker.stopping.Load() {
			continue
		}
		run(u, an.ctx, an.limits().reconcile)
	}
	legacyCtx, legacyCancel := context.WithTimeout(an.ctx, an.limits().legacy)
	defer legacyCancel()
	// A stalled unit or class never runs ahead of the units behind it (FLT-1279, ruling 930).
	// Units run in three tiers, each in class and selection order, while the shared budget lasts:
	//  1. fresh units of classes that haven't stalled in this pass;
	//  2. fresh units of a class that stalled in this pass (one of its units used its whole own
	//     budget): they wait behind the later classes' fresh units, never behind a known staller;
	//  3. known stallers: units whose ref used its whole budget in an earlier pass (they run on
	//     the extended budget).
	// Units the budget doesn't reach stay unacknowledged for the next pass, as before.
	stalled := map[string]bool{}
	var deferredFresh, known []*journalUnit
	admit := func(u *journalUnit) {
		if rawErr != nil || legacyCtx.Err() != nil || an.worker.stopping.Load() {
			return
		}
		run(u, legacyCtx, an.unitBudget(u))
		if u.ownDeadline {
			stalled[u.entries[0].kind] = true
		}
	}
	for _, kind := range maintenanceKinds {
		for _, u := range classes[kind] {
			legacy = append(legacy, u)
			switch {
			case an.stalledBefore(u):
				known = append(known, u)
			case stalled[kind]:
				deferredFresh = append(deferredFresh, u)
			default:
				admit(u)
			}
		}
	}
	for _, u := range deferredFresh {
		admit(u)
	}
	for _, u := range known {
		admit(u)
	}
	if err = an.finalizePhase(legacy); err != nil {
		return false, err
	}
	an.recordStalls(classes, stalled)
	if rawErr != nil {
		return false, rawErr
	}
	an.worker.passes.Add(1)
	an.worker.completedAt.Store(time.Now().Unix())
	// An exchange ack may have inserted proxy obligations; another selection sees those.
	return len(raw)+len(sized)+len(legacy) > 0 && !an.worker.stopping.Load(), nil
}

// maintenanceKinds is the serial maintenance order after the reconcile.
var maintenanceKinds = []string{"thread", "commit", "prompt", "attachment", "pull_request", "session", "proxy"}

// stalledBefore reports a unit whose ref used its whole budget in an earlier pass, in its
// extraction or in its size check.
func (an *analytics) stalledBefore(u *journalUnit) bool {
	key := journalRef{u.entries[0].kind, u.entries[0].ref}
	return an.worker.deadlineDeferrals[key] > 0 || an.worker.sizeStalls[key] > 0
}

// sizeVerdict settles a session unit its size check ended (FLT-1279) and reports whether err
// was one: over the cap it parks; not judged (any error before the verdict) it defers as
// workUnjudged, with no attempt and no extraction deadline allowance used. A size check that
// used the unit's whole own budget still stalls the unit and its class (ownDeadline), and
// counts in sizeStalls, so the ref runs with the known stallers on the extended budget.
func (an *analytics) sizeVerdict(ctx context.Context, u *journalUnit, err error) bool {
	e := u.entries[0]
	var oversized *parkedSizeError
	var unjudged *sizeUnjudgedError
	switch {
	case errors.As(err, &oversized):
		// Over the cap on the set it was about to prefetch: parked, nothing of it prefetched.
		u.outcome, u.parkRecord, u.err = workParked, true, nil
		log.WithFields(log.Fields{"kind": "session", "ref": e.ref, "pending": oversized.pending, "cap": oversized.cap}).Warn("tmx analytics: parked an oversized session")
	case errors.As(err, &unjudged):
		u.outcome, u.err = workUnjudged, err
		parent := u.parent
		if parent == nil {
			parent = an.ctx
		}
		if ctx.Err() == context.DeadlineExceeded && (parent == nil || parent.Err() == nil) &&
			!an.worker.stopping.Load() && (an.ctx == nil || an.ctx.Err() == nil) {
			if an.worker.sizeStalls == nil {
				an.worker.sizeStalls = make(map[journalRef]int)
			}
			an.worker.sizeStalls[journalRef{e.kind, e.ref}]++
			u.ownDeadline = true
		}
		log.WithFields(log.Fields{"kind": "session", "ref": e.ref, "error": safeWorkerError("size_check", unjudged.err).Error()}).Warn("tmx analytics: session size not judged, deferring it")
	default:
		return false
	}
	return true
}

// classStall is one maintenance class's stall, kept for /tmx/analytics/status.
type classStall struct {
	since, updated time.Time
	held           int // units of its last pass not completed (deferred, failed, unknown or unreached)
}

// recordStalls updates each class that had units in this pass: a stalled class keeps its first
// stall time and records the units it still holds; a class is cleared only when every one of
// its units ran in this pass without a stall. A class with no units in the pass, or with units
// the pass never started (an earlier class used the shared budget), keeps its state.
func (an *analytics) recordStalls(classes map[string][]*journalUnit, stalled map[string]bool) {
	now := time.Now()
	an.worker.stallMu.Lock()
	defer an.worker.stallMu.Unlock()
	for _, kind := range maintenanceKinds {
		units := classes[kind]
		if len(units) == 0 {
			continue
		}
		if !stalled[kind] {
			ranAll := true
			for _, u := range units {
				ranAll = ranAll && u.outcome != workUnstarted
			}
			if ranAll {
				delete(an.worker.stalls, kind)
			}
			continue
		}
		held := 0
		for _, u := range units {
			if u.outcome != workCompleted {
				held++
			}
		}
		if an.worker.stalls == nil {
			an.worker.stalls = map[string]classStall{}
		}
		st, ok := an.worker.stalls[kind]
		if !ok {
			st.since = now
		}
		st.updated, st.held = now, held
		an.worker.stalls[kind] = st
	}
}

// parkOversized is the cheap first size check of a pass's session units, before any of them
// runs. One with a parked record already is acknowledged again without a new one, so a parked
// session comes back only through an explicit unpark. One whose total messages exceed its
// stored copy by more than parkMessages is parked: its pending work, the messages after the
// prefix analytics holds unchanged, is at least that. A unit the check can't judge (a failed or
// timed-out query) defers like a budget deferral, with no attempt used; a ref known to be
// parked stays parked whatever else fails. Parked and deferred units come back as settled, to
// finalize at once; the rest run, and extraction holds the cap on the exact message set it is
// about to prefetch (checkPending), inside each unit's own budget, so no unit's exact-prefix
// read can spend another's. It reads only counts and parked refs, never a message row or blob.
func (an *analytics) parkOversized(units []*journalUnit) (settled, rest []*journalUnit) {
	if len(units) == 0 {
		return nil, units
	}
	l := an.limits()
	an.phase("size_check")
	ctx, cancel := context.WithTimeout(an.ctx, l.sizeCheck)
	defer cancel()
	var refs []string
	for _, u := range units {
		if !an.worker.unparked[u.entries[0].ref] {
			refs = append(refs, u.entries[0].ref)
		}
	}
	if len(refs) == 0 {
		return nil, units
	}
	checkFailed := func(err error) {
		log.WithField("error", safeWorkerError("size_check", err).Error()).Warn("tmx analytics: session size check failed, deferring the sessions it couldn't judge")
	}
	// isParked stays nil when the parked records can't be read: then no ref can be judged.
	var isParked map[string]bool
	already, err := queryStrings(ctx, an.db, `SELECT DISTINCT ref FROM failed
		WHERE kind = 'session' AND error = $1 AND ref = ANY($2::text[])`, parkedError, pgTextArray(refs))
	if err != nil {
		checkFailed(err)
	} else {
		isParked = map[string]bool{}
		for _, ref := range already {
			isParked[ref] = true
		}
	}
	// The stored copy bounds pending work from below: the unchanged prefix is never longer than
	// it, so a session whose total exceeds its stored messages by more than the cap is parked
	// without reading its rows (one never extracted, or extracted by an older version, stores 0).
	sized := false
	var total, stored map[string]int
	if isParked != nil {
		if total, err = countByID(ctx, an.a.db, `SELECT session_id, count(*) FROM `+schema+`.session_messages
			WHERE session_id = ANY($1::text[]) GROUP BY session_id`, pgTextArray(refs)); err == nil {
			stored, err = countByID(ctx, an.db, `SELECT id, CASE WHEN version = $2 THEN messages ELSE 0 END FROM sessions
				WHERE id = ANY($1::text[])`, pgTextArray(refs), analyticsVersion)
		}
		if err != nil {
			checkFailed(err)
		} else {
			sized = true
		}
	}
	for _, u := range units {
		ref := u.entries[0].ref
		switch {
		case an.worker.unparked[ref]:
		case isParked[ref]:
			u.outcome, u.parkRecord = workParked, false
		case !sized:
			u.outcome = workUnjudged
		case total[ref]-stored[ref] > l.parkMessages:
			u.outcome, u.parkRecord = workParked, true
			log.WithFields(log.Fields{"kind": "session", "ref": ref, "pending_at_least": total[ref] - stored[ref], "cap": l.parkMessages}).Warn("tmx analytics: parked an oversized session")
		}
		if u.outcome == workUnstarted {
			rest = append(rest, u)
		} else {
			settled = append(settled, u)
		}
	}
	return settled, rest
}

// countByID reads (id, count) rows into a map.
func countByID(ctx context.Context, db *sql.DB, query string, args ...any) (map[string]int, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	out := map[string]int{}
	for rows.Next() {
		var id string
		var n int
		if err = rows.Scan(&id, &n); err != nil {
			_ = rows.Close()
			return nil, err
		}
		out[id] = n
	}
	return out, closeRows(rows)
}

// UnparkResult reports what an unpark queued.
type UnparkResult struct {
	Unparked int      `json:"unparked"`
	Refs     []string `json:"refs"`
}

// AnalyticsUnpark is the explicit replay of parked sessions (POST /tmx/analytics/unpark): it
// queues each parked session again (all of them, or only refs) and lets the next unit of each
// that reaches the cap decision skip the cap once. The exemption is used up at that decision,
// before any prefetch, whatever follows (a deferral, a failure, an unknown commit or a failed
// acknowledgment); a unit that never reaches the decision keeps it. Parked records stay until
// the session extracts, when the usual cleanup removes them; until then a later unit parks it
// again without a new record. The exemption lives in memory: after a restart before the unit
// reaches the decision, the session parks again.
func (a *Archive) AnalyticsUnpark(ctx context.Context, refs []string) (*UnparkResult, error) {
	an := a.analyticsDB()
	if an == nil {
		return nil, a.analyticsUnavailable()
	}
	if err := an.lockWorker(ctx); err != nil {
		return nil, err
	}
	defer an.mu.Unlock()
	q := `SELECT DISTINCT ref FROM failed WHERE kind = 'session' AND error = $1`
	args := []any{parkedError}
	if len(refs) > 0 {
		q += ` AND ref = ANY($2::text[])`
		args = append(args, pgTextArray(refs))
	}
	found, err := queryStrings(ctx, an.db, q+` ORDER BY ref`, args...)
	if err != nil {
		return nil, err
	}
	replay := make([][2]string, 0, len(found))
	for _, ref := range found {
		replay = append(replay, [2]string{"session", ref})
	}
	if err = an.queueReplayLocked(ctx, replay); err != nil {
		return nil, err
	}
	if an.worker.unparked == nil {
		an.worker.unparked = map[string]bool{}
	}
	for _, ref := range found {
		an.worker.unparked[ref] = true
	}
	an.poke()
	if found == nil {
		found = []string{}
	}
	return &UnparkResult{Unparked: len(found), Refs: found}, nil
}

// stallStatus lists stalled classes that still hold journal entries (all of them when the
// per-kind backlog is unknown), by kind.
func (an *analytics) stallStatus(backlog map[string]int64, known bool) []map[string]any {
	an.worker.stallMu.Lock()
	defer an.worker.stallMu.Unlock()
	kinds := make([]string, 0, len(an.worker.stalls))
	for kind := range an.worker.stalls {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	out := []map[string]any{}
	now := time.Now()
	for _, kind := range kinds {
		st := an.worker.stalls[kind]
		if known && backlog[kind] == 0 {
			continue
		}
		entry := map[string]any{
			"kind":         kind,
			"since":        st.since.UTC(),
			"stalled_secs": int64(now.Sub(st.since).Seconds()),
			"held_units":   st.held,
			"updated":      st.updated.UTC(),
		}
		if known {
			entry["journal_entries"] = backlog[kind]
		}
		out = append(out, entry)
	}
	return out
}

func (an *analytics) keepLinkDirt(u *journalUnit) {
	// Mark before primary commit, since an acknowledged-but-unknown commit cannot be
	// replayed to recover RAM dirt. A restart independently schedules a full link refresh.
	if u.outcome == workCompleted {
		for _, e := range u.entries {
			an.markLinks(e.kind, e.ref)
		}
	}
	if u.outcome == workFailed && !u.deadlineExhausted {
		an.setErr(safeWorkerError("work", u.err))
	}
}

func (an *analytics) finalizePhase(units []*journalUnit) error {
	admitted := false
	for _, u := range units {
		admitted = admitted || u.outcome != workUnstarted
	}
	if !admitted {
		return nil
	}
	an.phase("finalize")
	// Shutdown cancels work, but does not inherit an expired work context. Close joins the
	// worker before closing either database. Context-blind local calls can delay this point.
	ctx, cancel := context.WithTimeout(context.Background(), an.limits().finalize)
	defer cancel()
	if err := an.finalizeWork(ctx, units); err != nil {
		an.worker.finalizeFailures.Add(1)
		return err
	}
	return nil
}

// finalizeWork executes at most six set-based writes, plus BEGIN/COMMIT: terminal records,
// old-failure cleanup, deferred rows, retries, proxy obligations and exact acknowledgments.
// A terminal analytics record and successful cleanup precede every primary acknowledgment.
func (an *analytics) finalizeWork(ctx context.Context, units []*journalUnit) error {
	fail := func(stage string, err error) error {
		safe := safeWorkerError(stage, err)
		an.worker.finalizeCode.Store(safe.Error())
		return safe
	}
	if err := an.boundary(ctx, "finalize"); err != nil {
		return fail("finalize_unavailable", err)
	}
	var done, deferred, retries, failedIDs, failedKinds, failedRefs, failedErrors, clearKinds, clearRefs []string
	var unknownIDs []string
	keys := map[string]bool{}
	for _, u := range units {
		for _, e := range u.entries {
			id := fmt.Sprint(e.id)
			switch u.outcome {
			case workCompleted:
				done = append(done, id)
				for _, k := range u.proxyKeys {
					keys[k] = true
				}
				switch e.kind {
				case "session", "proxy", "thread", "commit", "prompt", "attachment", "pull_request":
					clearKinds = append(clearKinds, e.kind)
					clearRefs = append(clearRefs, e.ref)
				}
			case workParked:
				// One parked record per unit, on its first entry, however many rows it holds.
				if u.parkRecord && e.id == u.entries[0].id {
					failedIDs = append(failedIDs, id)
					failedKinds = append(failedKinds, e.kind)
					failedRefs = append(failedRefs, e.ref)
					failedErrors = append(failedErrors, parkedError)
				}
				done = append(done, id)
			case workDeferred, workUnknownCommit, workUnjudged:
				deferred = append(deferred, id)
				if u.outcome == workUnknownCommit {
					unknownIDs = append(unknownIDs, id)
				}
			case workFailed:
				if u.deadlineExhausted || e.attempts+1 >= maxAttempts {
					failedIDs = append(failedIDs, id)
					failedKinds = append(failedKinds, e.kind)
					failedRefs = append(failedRefs, e.ref)
					failedErrors = append(failedErrors, safeWorkerError("work", u.err).Error())
					done = append(done, id)
				} else {
					retries = append(retries, id)
				}
			}
		}
	}
	idsArray := func(ids []string) string { return "{" + strings.Join(ids, ",") + "}" }
	if len(failedIDs) > 0 {
		if err := an.boundary(ctx, "sql_failed_record"); err != nil {
			return fail("finalize_failed_record", err)
		}
		if _, err := an.db.ExecContext(ctx, `INSERT INTO failed (journal_id,kind,ref,error)
   SELECT * FROM unnest($1::bigint[],$2::text[],$3::text[],$4::text[])
   ON CONFLICT (journal_id) DO UPDATE SET error=EXCLUDED.error,failed_at=now()`,
			idsArray(failedIDs), pgTextArray(failedKinds), pgTextArray(failedRefs), pgTextArray(failedErrors)); err != nil {
			return fail("finalize_failed_record", err)
		}
		if err := an.boundary(ctx, "failed_record_committed"); err != nil {
			return fail("finalize_failed_record_unknown", err)
		}
	}
	if len(clearKinds) > 0 {
		if err := an.boundary(ctx, "sql_cleanup"); err != nil {
			return fail("finalize_cleanup", err)
		}
		if _, err := an.db.ExecContext(ctx, `DELETE FROM failed f USING unnest($1::text[],$2::text[]) c(kind,ref)
   WHERE f.kind=c.kind AND f.ref=c.ref`, pgTextArray(clearKinds), pgTextArray(clearRefs)); err != nil {
			return fail("finalize_cleanup", err)
		}
	}
	tx, err := an.a.db.BeginTx(ctx, nil)
	if err != nil {
		return fail("finalize_primary_begin", err)
	}
	defer func() { _ = tx.Rollback() }()
	var deferredCount, unknownCount int64
	if len(deferred) > 0 {
		if err = an.boundary(ctx, "sql_defer"); err != nil {
			return fail("finalize_defer", err)
		}
		// RETURNING counts only rows actually retained; attempts remain unchanged.
		rows, errD := tx.QueryContext(ctx, `UPDATE `+journalTable+` SET not_before=now()+($2*interval '1 second')
   WHERE id=ANY($1::bigint[]) RETURNING id`, idsArray(deferred), an.limits().deferFor.Seconds())
		if errD != nil {
			return fail("finalize_defer", errD)
		}
		unknownSet := map[string]bool{}
		for _, id := range unknownIDs {
			unknownSet[id] = true
		}
		for rows.Next() {
			var id int64
			if errD = rows.Scan(&id); errD != nil {
				_ = rows.Close()
				return fail("finalize_defer", errD)
			}
			deferredCount++
			if unknownSet[fmt.Sprint(id)] {
				unknownCount++
			}
		}
		if errD = closeRows(rows); errD != nil {
			return fail("finalize_defer", errD)
		}
	}
	if len(retries) > 0 {
		if err = an.boundary(ctx, "sql_retry"); err != nil {
			return fail("finalize_retry", err)
		}
		if _, err = tx.ExecContext(ctx, `UPDATE `+journalTable+` SET attempts=attempts+1,
   not_before=now()+make_interval(mins=>attempts+1) WHERE id=ANY($1::bigint[])`, idsArray(retries)); err != nil {
			return fail("finalize_retry", err)
		}
	}
	if len(keys) > 0 {
		ordered := make([]string, 0, len(keys))
		for k := range keys {
			ordered = append(ordered, k)
		}
		sort.Strings(ordered)
		if err = an.boundary(ctx, "sql_proxy_handoff"); err != nil {
			return fail("finalize_proxy_handoff", err)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind,ref) SELECT 'proxy',unnest($1::text[])`, pgTextArray(ordered)); err != nil {
			return fail("finalize_proxy_handoff", err)
		}
	}
	var acknowledged int64
	if len(done) > 0 {
		if err = an.boundary(ctx, "sql_ack"); err != nil {
			return fail("finalize_ack", err)
		}
		result, errA := tx.ExecContext(ctx, `DELETE FROM `+journalTable+` WHERE id=ANY($1::bigint[])`, idsArray(done))
		if errA != nil {
			return fail("finalize_ack", errA)
		}
		acknowledged, errA = result.RowsAffected()
		if errA != nil {
			return fail("finalize_ack", errA)
		}
	}
	if err = an.boundary(ctx, "primary_before_commit"); err != nil {
		return fail("finalize_primary_unknown", err)
	}
	if err = commitWork(tx); err != nil {
		return fail("finalize_primary_unknown", err)
	}
	if err = an.boundary(ctx, "primary_committed"); err != nil {
		return fail("finalize_primary_unknown", err)
	}
	an.processed.Add(acknowledged)
	an.worker.deferred.Add(deferredCount)
	an.worker.unknown.Add(unknownCount)
	for _, u := range units {
		if u.outcome == workCompleted || u.outcome == workParked {
			for _, e := range u.entries {
				delete(an.worker.deadlineDeferrals, journalRef{e.kind, e.ref})
				delete(an.worker.sizeStalls, journalRef{e.kind, e.ref})
			}
		}
		if u.outcome == workParked && u.parkRecord {
			an.worker.parked.Add(1)
		}
		if u.outcome == workCompleted && u.entries[0].kind == "proxy" {
			an.extracted.Add(1)
		}
	}
	an.worker.finalizeCode.Store("ok")
	return nil
}
