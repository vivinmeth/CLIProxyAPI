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
}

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
	e := u.entries[0]
	if an.worker.deadlineDeferrals[journalRef{e.kind, e.ref}] > 0 {
		return an.limits().extended
	}
	return an.limits().expensive
}

// Backfill explicitly rearms replayed refs. Queue and reset under the worker lock so a new
// row cannot be selected while its previous deadline cap still applies. Failed inserts keep
// their cap; ordinary ingest/capture journal writes never rearm a failed ref.
func (an *analytics) replayJournal(ctx context.Context, refs [][2]string) error {
	an.mu.Lock()
	defer an.mu.Unlock()
	for _, ref := range refs {
		if _, err := an.a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref) VALUES ($1, $2)`, ref[0], ref[1]); err != nil {
			return err
		}
		delete(an.worker.deadlineDeferrals, journalRef{ref[0], ref[1]})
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
)

// A unit owns exactly these selected entries, even if a newer same-ref row arrives during work.
type journalUnit struct {
	entries           []journalEntry
	outcome           journalOutcome
	err               error
	proxyKeys         []string
	parent            context.Context // the enclosing maintenance budget, distinct from this unit's deadline
	deadlineExhausted bool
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
			'prompt','attachment','pull_request','session','?'`, "")
}

// selectRawWork selects one raw window: up to journalBatch/10 ready IDs per raw class, oldest
// first, or newest first when newest is set (see rawTurn).
func (an *analytics) selectRawWork(ctx context.Context, newest bool) ([]journalEntry, error) {
	order := ""
	if newest {
		order = " DESC"
	}
	return an.selectJournalClasses(ctx, `'request','exchange'`, order)
}

// classes and order are fixed SQL from the selectors above, never external input. order picks
// which IDs each class window takes; the result is in ID order either way.
func (an *analytics) selectJournalClasses(ctx context.Context, classes, order string) ([]journalEntry, error) {
	rows, err := an.a.db.QueryContext(ctx, `WITH classes AS (
		SELECT unnest(ARRAY[`+classes+`]) AS kind
	) SELECT j.id, j.kind, j.ref, j.attempts FROM classes c CROSS JOIN LATERAL (
		SELECT id, kind, ref, attempts FROM `+journalTable+`
		WHERE (kind = c.kind OR (c.kind = '?' AND kind NOT IN
			('request','exchange','proxy','requests_truncate','thread','commit','prompt','attachment','pull_request','session')))
		AND (not_before IS NULL OR not_before <= now()) ORDER BY id`+order+`
		LIMIT CASE WHEN c.kind = 'session' THEN $1::bigint ELSE $2::bigint END
	) j ORDER BY j.id`, sessionBatch, journalBatch/10)
	if err != nil {
		return nil, err
	}
	var entries []journalEntry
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
	if limited && an.worker.deadlineDeferrals[key] >= an.limits().deadlineDeferrals {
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
			err = an.extractImportedBatch(ctx, refs)[e.ref]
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
// The first window takes each raw class's newest ready IDs, later windows the oldest
// (FLT-1216): a large backlog of journaled updates (a bulk statement journals up to
// bulkJournalRows refs per event) then delays fresh requests by at most one turn, whatever its
// size, while the oldest refs still drain every turn that has time for a second window. Order
// is safe because both raw mirrors copy the source row's state at copy time (upsert, or delete
// when gone): a newer entry synced first leaves its older same-ref entries as separate
// obligations, which re-copy current state later. seed is the step's own selection; it is
// used as the first window when no raw class filled its window there, since it then already
// holds every ready raw ID and a newest selection would return the same rows.
//
// Another window starts only while the last one completed every unit, filled a class window
// (more may be ready), the turn has run fewer than rawWindows windows, and the elapsed time
// plus the slowest window so far stays within the raw budget. Each window keeps the per-class
// and selection budgets one window always had; a window admitted near the budget's end can
// therefore run past it, by at most one window's budgets. Any failed, deferred or unknown
// outcome ends the turn, so an outage touches no more refs per turn than before.
func (an *analytics) rawTurn(seed map[string][]*journalUnit) ([]*journalUnit, error) {
	l := an.limits()
	start := time.Now()
	var all []*journalUnit
	var slowest time.Duration
	for window := 0; window < max(l.rawWindows, 1); window++ {
		if an.ctx.Err() != nil || an.worker.stopping.Load() {
			break
		}
		began := time.Now()
		classes := seed
		if window > 0 || seed == nil || rawWindowFull(seed) {
			an.phase("select_raw")
			selectCtx, selectCancel := context.WithTimeout(an.ctx, l.raw)
			entries, err := an.selectRawWork(selectCtx, window == 0)
			selectCancel()
			if err != nil {
				return all, safeWorkerError("select_raw", err)
			}
			classes = makeUnits(entries)
		}
		units := an.rawWindow(classes)
		all = append(all, units...)
		if err := an.finalizePhase(units); err != nil {
			return all, err
		}
		if !rawWindowFull(classes) {
			break
		}
		for _, u := range units {
			if u.outcome != workCompleted {
				return all, nil
			}
		}
		slowest = max(slowest, time.Since(began))
		if time.Since(start)+slowest > l.raw {
			break
		}
	}
	return all, nil
}

// rawWindow copies one window's raw classes, one unit per class, each on its own raw budget.
func (an *analytics) rawWindow(classes map[string][]*journalUnit) []*journalUnit {
	var raw []*journalUnit
	for _, kind := range []string{"request", "exchange"} {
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

// rawWindowFull reports whether a raw class filled its selection window, so more of it may be
// ready behind the selected IDs.
func rawWindowFull(classes map[string][]*journalUnit) bool {
	for _, kind := range []string{"request", "exchange"} {
		n := 0
		for _, u := range classes[kind] {
			n += len(u.entries)
		}
		if n >= journalBatch/10 {
			return true
		}
	}
	return false
}

// Raw classes have reserved windows and commit their bookkeeping first, then again at
// due boundaries between serial maintenance units; each raw turn drains several windows,
// newest first (rawTurn). A running unit is never interrupted:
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
	for _, kind := range []string{"thread", "commit", "prompt", "attachment", "pull_request", "session", "proxy"} {
		for _, u := range classes[kind] {
			legacy = append(legacy, u)
			if rawErr != nil || legacyCtx.Err() != nil || an.worker.stopping.Load() {
				continue
			}
			run(u, legacyCtx, an.unitBudget(u))
		}
	}
	if err = an.finalizePhase(legacy); err != nil {
		return false, err
	}
	if rawErr != nil {
		return false, rawErr
	}
	an.worker.passes.Add(1)
	an.worker.completedAt.Store(time.Now().Unix())
	// An exchange ack may have inserted proxy obligations; another selection sees those.
	return len(raw)+len(legacy) > 0 && !an.worker.stopping.Load(), nil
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
			case workDeferred, workUnknownCommit:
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
		if u.outcome == workCompleted {
			for _, e := range u.entries {
				delete(an.worker.deadlineDeferrals, journalRef{e.kind, e.ref})
			}
		}
		if u.outcome == workCompleted && u.entries[0].kind == "proxy" {
			an.extracted.Add(1)
		}
	}
	an.worker.finalizeCode.Store("ok")
	return nil
}
