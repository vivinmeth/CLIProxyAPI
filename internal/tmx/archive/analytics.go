package archive

// Analytics is the derived, rebuildable query layer (tokenmaxx fork): every archived session —
// imported transcripts and proxied traffic — extracted into a separate Postgres
// (TMX_ANALYTICS_DSN) as sessions / messages / items, plus mirrors of tmx.requests and
// tmx_archive.exchanges. R2 + the archive index stay the source of truth; nothing here is
// needed to rebuild them, and everything here can be rebuilt from them (POST
// /tmx/analytics/backfill).
//
// Changes reach it through tmx_archive.analytics_journal, written in the same transaction as the
// archive change (session ingest / replace / delete, exchange capture). The worker reads the
// journal, looks at the current archive state for each entry and rewrites the session from its
// first changed message, so replays are harmless and live proxied sessions only append.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/pgtext"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/requestlog"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
)

// trgmIndexSQL: substring search over every item, plus a small one over prose (kind = 'text':
// user/assistant/system text) — tool outputs are most of the bytes and make prose searches with
// common trigrams recheck far more rows. Both carry ts (btree_gin), so a search of a recent window
// only rechecks that window's candidates (AnalyticsSearch widens the window until it has enough).
// The ts-less indexes they replace are dropped once these exist.
var trgmIndexSQL = []string{
	`CREATE INDEX IF NOT EXISTS items_text_ts_trgm_idx ON items USING gin (text gin_trgm_ops, ts)`,
	`CREATE INDEX IF NOT EXISTS items_prose_ts_trgm_idx ON items USING gin (text gin_trgm_ops, ts) WHERE kind = 'text'`,
	`DROP INDEX IF EXISTS items_text_trgm_idx, items_prose_trgm_idx`,
	// skill_invocations' three sources, each a handful of rows found by a filter that otherwise
	// reads every tool call (the predicates match the view's word for word, or the planner
	// can't use them).
	`CREATE INDEX IF NOT EXISTS items_skill_tool_idx ON items (session_id) WHERE kind = 'tool_call' AND lower(name) = 'skill'`,
	`CREATE INDEX IF NOT EXISTS items_skill_command_idx ON items (session_id)
		WHERE kind = 'text' AND role = 'user' AND text LIKE '%<command-name>%'`,
	`CREATE INDEX IF NOT EXISTS items_skill_file_idx ON items (session_id)
		WHERE kind = 'tool_call' AND data::text LIKE '%/skills/%SKILL.md%'`,
}

// deferredIndexes are the indexes trgmIndexSQL creates; at start, any missing over a filled
// items table are built by the worker instead (minutes, not to hold up startup).
var deferredIndexes = []string{"items_text_ts_trgm_idx", "items_prose_ts_trgm_idx", "items_skill_tool_idx",
	"items_skill_command_idx", "items_skill_file_idx"}

// trgmIndexNames are every trigram index on items, current and replaced (a backfill drops them all).
const trgmIndexNames = `items_text_ts_trgm_idx, items_prose_ts_trgm_idx, items_text_trgm_idx, items_prose_trgm_idx`

const (
	// analyticsVersion is bumped when extraction changes; sessions extracted by an older version
	// are rewritten on the next backfill.
	analyticsVersion  = 2
	journalTable      = schema + ".analytics_journal"
	journalBatch      = 1000
	sessionBatch      = 100 // imported sessions per step (see step)
	analyticsPoll     = 3 * time.Second
	prefetchChunkMsgs = 5000
	maxAttempts       = 3
	insertParamLimit  = 60000
	// writeSession inserts once this much message/item content (or this many messages) is produced.
	writeChunkBytes = 16 << 20
	writeChunkMsgs  = 500
)

type analytics struct {
	a  *Archive
	db *sql.DB

	reqMirror  *mirror // tmx.requests -> requests (nil when the request log is off)
	exchMirror *mirror // tmx_archive.exchanges -> exchanges
	attMirror  *mirror // tmx_archive.session_attachments -> session_attachments

	wake chan struct{}
	stop chan struct{}
	done chan struct{}

	processed   atomic.Int64
	links       linkDirty // request_sessions rows to bring up to date (run loop only)
	extracted   atomic.Int64
	failures    atomic.Int64
	backfilling atomic.Bool
	idxMu       sync.Mutex // trigram index state + DDL (backfill vs deferred build)
	ctx         context.Context
	cancel      context.CancelFunc
	lastErr     atomic.Value // string
	lastRunUnix atomic.Int64
	mu          sync.Mutex // serialises step() and backfill bookkeeping

	worker workerState

	review reviewState // the writable review schema (review.go)
}

// openAnalytics connects and brings the schema up to date (startAnalytics retries it). The ping
// has 15 s; every schema statement runs only when the catalog shows it is needed, each with its
// own short context and lock timeout (analytics_ddl.go), so a held lock fails the attempt fast.
func openAnalytics(ctx context.Context, a *Archive, dsn string) (*analytics, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, stepErr("connect", err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	pingCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err = db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, stepErr("ping", err)
	}
	an := &analytics{a: a, db: db, wake: make(chan struct{}, 1), stop: make(chan struct{}),
		done: make(chan struct{})}
	an.ctx, an.cancel = context.WithCancel(context.Background())
	an.phase("idle")
	an.worker.finalizeCode.Store("not_run")
	if err = an.ensureSchema(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return an, nil
}

func (an *analytics) ensureSchema(ctx context.Context) error {
	stmts := []string{
		`CREATE EXTENSION IF NOT EXISTS pg_trgm`,
		`CREATE EXTENSION IF NOT EXISTS btree_gin`,
		`CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS sessions (
			id           TEXT PRIMARY KEY,           -- imported: <harness>:<external_id>; proxied: proxy:<client session id>
			kind         TEXT NOT NULL,              -- imported | proxy
			harness      TEXT NOT NULL DEFAULT '',
			external_id  TEXT NOT NULL DEFAULT '',   -- the client's own session id
			alt_ids      TEXT[] NOT NULL DEFAULT '{}', -- proxy: canonical session ids (tmx.requests.session_id)
			machine      TEXT NOT NULL DEFAULT '',
			project      TEXT NOT NULL DEFAULT '',
			cwd          TEXT NOT NULL DEFAULT '',
			title        TEXT NOT NULL DEFAULT '',
			via_proxy    BOOLEAN,
			shadowed_by  TEXT,                       -- proxy session also imported: the imported session id
			started_at   TIMESTAMPTZ,
			ended_at     TIMESTAMPTZ,
			model        TEXT NOT NULL DEFAULT '',
			messages     INTEGER NOT NULL DEFAULT 0,
			items        INTEGER NOT NULL DEFAULT 0,
			exchanges    INTEGER NOT NULL DEFAULT 0,
			trace_id     TEXT NOT NULL DEFAULT '',   -- proxy: the exchange the messages come from
			metadata     JSONB NOT NULL DEFAULT '{}',
			version      INTEGER NOT NULL,
			extracted_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
		`CREATE INDEX IF NOT EXISTS sessions_started_idx ON sessions (started_at DESC)`,
		`CREATE INDEX IF NOT EXISTS sessions_harness_idx ON sessions (harness, machine)`,
		`CREATE INDEX IF NOT EXISTS sessions_external_idx ON sessions (external_id)`,
		`CREATE INDEX IF NOT EXISTS sessions_alt_idx ON sessions USING gin (alt_ids)`,
		`CREATE TABLE IF NOT EXISTS messages (
			session_id  TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
			seq         INTEGER NOT NULL,            -- position in the session, 0-based
			source_seq  BIGINT NOT NULL DEFAULT 0,   -- imported: the harness's seq
			external_id TEXT NOT NULL DEFAULT '',
			parent_id   TEXT NOT NULL DEFAULT '',
			ts          TIMESTAMPTZ,
			role        TEXT NOT NULL DEFAULT '',
			model       TEXT NOT NULL DEFAULT '',
			message     JSONB,                       -- as stored, media replaced by "tmx-media:<sha256>"
			usage       JSONB,
			metadata    JSONB NOT NULL DEFAULT '{}',
			blob        TEXT NOT NULL DEFAULT '',    -- archive blob (manifest / element / response) for R2 lookups
			digest      TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (session_id, seq)
		)`,
		`CREATE TABLE IF NOT EXISTS items (
			session_id TEXT NOT NULL,
			seq        INTEGER NOT NULL,
			idx        INTEGER NOT NULL,
			role       TEXT NOT NULL DEFAULT '',     -- system | user | assistant | tool | event
			kind       TEXT NOT NULL DEFAULT '',     -- text | thinking | tool_call | tool_result | image | other
			name       TEXT NOT NULL DEFAULT '',     -- tool name
			call_id    TEXT NOT NULL DEFAULT '',
			is_error   BOOLEAN NOT NULL DEFAULT FALSE,
			text       TEXT NOT NULL DEFAULT '',     -- capped at 64 KiB per item
			data       JSONB,                        -- untruncated structure: tool_call arguments, raw "other" block
			ts         TIMESTAMPTZ,
			model      TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (session_id, seq, idx),
			FOREIGN KEY (session_id, seq) REFERENCES messages (session_id, seq) ON DELETE CASCADE
		)`,
		`ALTER TABLE items ADD COLUMN IF NOT EXISTS data JSONB`,
		`CREATE INDEX IF NOT EXISTS messages_external_idx ON messages (session_id, external_id)`,
		`CREATE INDEX IF NOT EXISTS items_kind_name_idx ON items (kind, name)`,
		`DROP INDEX IF EXISTS items_call_idx`,
		// Joins a tool_call to its tool_result within the session.
		`CREATE INDEX IF NOT EXISTS items_session_call_idx ON items (session_id, call_id) WHERE call_id <> ''`,
		`CREATE INDEX IF NOT EXISTS items_ts_idx ON items (ts)`,
		`CREATE TABLE IF NOT EXISTS failed (
			journal_id BIGINT PRIMARY KEY,
			kind       TEXT NOT NULL,
			ref        TEXT NOT NULL,
			error      TEXT NOT NULL,
			failed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
		)`,
	}
	if err := execDDLAll(ctx, an.db, stmts); err != nil {
		return stepErr("schema", err)
	}
	// The trigram index is dropped while a backfill runs (maintaining it per insert is most of
	// the cost) and rebuilt once the journal is drained; see buildDeferredIndexes.
	sctx, scancel := context.WithTimeout(ctx, ddlCheckTimeout)
	defer scancel()
	if pending, err := an.getState(sctx, "trgm_index"); err != nil {
		return stepErr("schema", err)
	} else if pending != "pending" {
		// Building a missing index over a filled items table takes minutes: leave that to the
		// worker (buildDeferredIndexes) rather than holding up startup. items is read only when
		// an index is missing, under the lock timeout.
		var missing, filled bool
		cctx, cancel := context.WithTimeout(ctx, ddlCheckTimeout)
		err = an.db.QueryRowContext(cctx, `SELECT EXISTS (SELECT 1 FROM unnest($1::text[]) n WHERE to_regclass(n) IS NULL)`,
			pgArray(deferredIndexes)).Scan(&missing)
		cancel()
		if err == nil && missing {
			err = withLockTimeout(ctx, an.db, ddlCheckTimeout, func(tctx context.Context, tx *sql.Tx) error {
				return tx.QueryRowContext(tctx, `SELECT EXISTS (SELECT 1 FROM items)`).Scan(&filled)
			})
		}
		if err != nil {
			return stepErr("schema", err)
		}
		if missing && filled {
			if err = an.setState(sctx, "trgm_index", "pending"); err != nil {
				return stepErr("schema", err)
			}
		} else if err = execDDLAll(ctx, an.db, trgmIndexSQL); err != nil {
			return stepErr("schema", err)
		}
	}
	// Old versions read the journal with a cursor (and could skip late commits); the entries they
	// left behind are simply replayed — extraction is idempotent.
	dctx, dcancel := context.WithTimeout(ctx, ddlCheckTimeout)
	defer dcancel()
	if _, err := an.db.ExecContext(dctx, `DELETE FROM state WHERE key IN ('journal_id', 'requests_id', 'requests_recon_id')`); err != nil {
		return stepErr("schema", err)
	}
	var err error
	if an.exchMirror, err = ensureMirror(ctx, an.a.db, an.db, schema, "exchanges", "exchanges", "trace_id",
		[]string{"ts", "session_id", "client_session_id"}); err != nil {
		return stepErr("exchanges mirror", err)
	}
	if err = an.ensurePromptSchema(ctx); err != nil {
		return stepErr("prompts schema", err)
	}
	if rl := requestlog.Default(); rl != nil {
		if an.reqMirror, err = ensureMirror(ctx, rl.DB(), an.db, rl.Schema(), "requests", "requests", "id",
			[]string{"ts", "session_id", "trace_id", "import_ref", "source, ts"}); err != nil {
			return stepErr("requests mirror", err)
		}
		if err = installRequestTriggers(ctx, rl.DB(), rl.Schema()+".requests"); errors.Is(err, errJournalNotBeside) {
			log.WithError(err).Warn("tmx analytics: tmx.requests is not in the archive database; usage rows are not mirrored")
			an.reqMirror = nil
		} else if err != nil {
			// A lock timeout behind the start's bulk updates, or any other failure: retry the open
			// rather than run without request mirroring.
			return stepErr("request triggers", err)
		}
	}
	if err = an.ensureViews(ctx); err != nil {
		return stepErr("views", err)
	}
	an.ensureReview(ctx) // after the views: its grants cover the recreated ones
	return nil
}

// ensureViews (re)creates the views over requests, in one transaction so readers never see them
// missing. Nothing runs when the catalog already matches (viewGroup).
func (an *analytics) ensureViews(ctx context.Context) error {
	// Dependents first: thread_usage reads session_usage.
	stmts := append([]string{`DROP VIEW IF EXISTS pr_outcomes, pr_tasks, pr_sessions, pr_threads, pr_commit_links,
		tasks, commit_tasks, session_tasks, thread_roots, thread_usage, skill_invocations, user_prompts, session_threads, session_tree`},
		threadSchemaSQL...)
	stmts = append(stmts, commitSchemaSQL...)
	stmts = append(stmts, prSchemaSQL...)
	if an.reqMirror != nil {
		stmts = append(stmts, analyticsViewsSQL...)
	}
	stmts = append(stmts, threadViewsSQL...)
	stmts = append(stmts, taskViewsSQL...)
	stmts = append(stmts, prViewsSQL...)
	if an.reqMirror != nil {
		stmts = append(stmts, threadUsageSQL...)
		stmts = append(stmts, tasksSQL...)
	}
	return newViewGroup("ddl_views:public", stmts).apply(ctx, an.db)
}

// journal records an archive change for the analytics worker. ex is the caller's transaction
// (or the archive DB), so the entry commits together with the change. It queues while analytics
// is configured but still opening too, so no change is lost while it is down.
func (a *Archive) journal(ctx context.Context, ex interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, kind, ref string) error {
	if !a.journaling() {
		return nil
	}
	_, err := ex.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref) VALUES ($1, $2)`, kind, ref)
	if err == nil {
		a.pokeAnalytics()
	}
	return err
}

func (an *analytics) poke() {
	select {
	case an.wake <- struct{}{}:
	default:
	}
}

func (an *analytics) close() {
	an.worker.stopping.Store(true)
	an.cancel() // stop admission and cancel work; earn bounded bookkeeping once work yields
	close(an.stop)
	<-an.done
	_ = an.db.Close()
}

func (an *analytics) run() {
	defer close(an.done)
	tick := time.NewTicker(analyticsPoll)
	defer tick.Stop()
	for {
		select {
		case <-an.stop:
			return
		case <-tick.C:
		case <-an.wake:
			// Let a burst of journal entries (one per streamed turn) land before reading them.
			timer := time.NewTimer(500 * time.Millisecond)
			select {
			case <-timer.C:
			case <-an.stop:
				timer.Stop()
				return
			}
		}
		for {
			more, err := an.step()
			if err != nil {
				an.setErr(err)
				break
			}
			if an.worker.stopping.Load() {
				return
			}
			if !more {
				an.buildDeferredIndexes()
				an.refreshLinks(false)
				break
			}
			select {
			case <-an.stop:
				return
			default:
			}
		}
	}
}

func (an *analytics) setErr(err error) {
	err = safeWorkerError("worker", err)
	an.lastErr.Store(err.Error())
	if an.failures.Add(1)%20 == 1 {
		log.WithError(err).Warn("tmx analytics: step failed")
	}
}

func (an *analytics) getState(ctx context.Context, key string) (string, error) {
	var v string
	err := an.db.QueryRowContext(ctx, `SELECT value FROM state WHERE key = $1`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}

func (an *analytics) setState(ctx context.Context, key, value string) error {
	_, err := an.db.ExecContext(ctx, `INSERT INTO state (key, value) VALUES ($1, $2)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, key, value)
	return err
}

func (an *analytics) stateInt(ctx context.Context, key string) (int64, error) {
	v, err := an.getState(ctx, key)
	if err != nil || v == "" {
		return 0, err
	}
	var n int64
	_, err = fmt.Sscan(v, &n)
	return n, err
}

type journalEntry struct {
	id        int64
	kind, ref string
	attempts  int
}

// buildDeferredIndexes rebuilds the trigram index after a backfill has drained the journal.
func (an *analytics) buildDeferredIndexes() {
	an.idxMu.Lock()
	defer an.idxMu.Unlock()
	ctx, cancel := context.WithTimeout(an.ctx, 2*time.Hour)
	defer cancel()
	if v, err := an.getState(ctx, "trgm_index"); err != nil || v != "pending" || an.backfilling.Load() {
		return
	}
	var backlog int64
	if an.a.db.QueryRowContext(ctx, `SELECT count(*) FROM `+journalTable+` WHERE attempts = 0
		AND (not_before IS NULL OR not_before <= now())
		AND kind IN ('session','proxy','thread','commit','prompt','attachment','pull_request')`).Scan(&backlog) != nil || backlog > 0 {
		return
	}
	conn, err := an.db.Conn(ctx)
	if err != nil {
		an.setErr(err)
		return
	}
	defer func() { _ = conn.Close() }()
	start := time.Now()
	_, _ = conn.ExecContext(ctx, `SET maintenance_work_mem = '512MB'`)
	for _, stmt := range trgmIndexSQL {
		if _, err = conn.ExecContext(ctx, stmt); err != nil {
			an.setErr(fmt.Errorf("trigram index: %w", err))
			return
		}
	}
	_ = an.setState(ctx, "trgm_index", "built")
	log.Infof("tmx analytics: trigram index built in %s", time.Since(start).Round(time.Second))
}

// bulkJournalRows is the most rows one trigger event (INSERT, UPDATE or DELETE) of a bulk
// statement (tmx.analytics_bulk = 'on') journals one entry each; a larger event journals a full
// reconcile instead. The limit is per event, not per statement: an INSERT … ON CONFLICT DO UPDATE
// fires the INSERT and UPDATE statement triggers separately, each with its own transition table,
// so a bulk upsert can journal up to twice the limit in rows (3,000 + 3,000 gives 6,000 entries)
// or two reconciles (5,001 + 5,001). Both stay correct: every changed row is covered, and a step
// collapses reconciles into one. A bulk upsert writer that wants at most one reconcile keeps each
// statement's rows under the limit. Counting across both events would need per-statement state
// the two firings share, which PL/pgSQL has no safe key for.
const bulkJournalRows = 5000

// installRequestTriggers journals every inserted, updated or deleted tmx.requests row (statement
// triggers with transition tables), in the writer's own transaction. Needs the journal in the same
// database as tmx.requests (prod: one DB).
//
// The function reads only the transition table each trigger already declares (new_rows on INSERT
// and UPDATE, old_rows on DELETE), so replacing it is safe while older triggers or writers run.
// Per-row entries key on the row's id after the statement: no writer changes tmx.requests.id (a
// BIGSERIAL key outside every UPDATE and upsert column list), so new ids are the changed rows.
func installRequestTriggers(ctx context.Context, db *sql.DB, table string) error {
	var ok bool
	cctx, cancel := context.WithTimeout(ctx, ddlCheckTimeout)
	err := db.QueryRowContext(cctx, `SELECT to_regclass($1) IS NOT NULL`, journalTable).Scan(&ok)
	cancel()
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: %s not found next to %s", errJournalNotBeside, journalTable, table)
	}
	stmts := []string{
		`CREATE OR REPLACE FUNCTION ` + schema + `.analytics_journal_requests() RETURNS trigger LANGUAGE plpgsql AS $$
		DECLARE
			n bigint;
		BEGIN
			-- One entry per statement (never skipped because one is pending: a reconcile already
			-- running would miss this statement's rows); a step collapses them into one reconcile.
			IF TG_OP = 'TRUNCATE' THEN
				INSERT INTO ` + journalTable + ` (kind, ref) VALUES ('requests_truncate', '*');
				RETURN NULL;
			END IF;
			-- Bulk statements (the request log's pricing pass, the billing backfill at every start)
			-- journal nothing when they change nothing, a row each up to the limit, and one full
			-- reconcile above it: hundreds of thousands of entries would hold live usage back.
			-- Counting stops at the first row past the limit.
			IF current_setting('tmx.analytics_bulk', true) = 'on' THEN
				IF TG_OP = 'DELETE' THEN
					SELECT count(*) INTO n FROM (SELECT 1 FROM old_rows LIMIT ` + fmt.Sprint(bulkJournalRows+1) + `) s;
				ELSE
					SELECT count(*) INTO n FROM (SELECT 1 FROM new_rows LIMIT ` + fmt.Sprint(bulkJournalRows+1) + `) s;
				END IF;
				IF n = 0 THEN
					RETURN NULL;
				ELSIF n > ` + fmt.Sprint(bulkJournalRows) + ` THEN
					INSERT INTO ` + journalTable + ` (kind, ref) VALUES ('requests_truncate', '*');
					RETURN NULL;
				END IF;
			END IF;
			IF TG_OP = 'DELETE' THEN
				INSERT INTO ` + journalTable + ` (kind, ref) SELECT 'request', id::text FROM old_rows;
			ELSE
				INSERT INTO ` + journalTable + ` (kind, ref) SELECT 'request', id::text FROM new_rows;
			END IF;
			RETURN NULL;
		END $$`,
		`CREATE OR REPLACE TRIGGER analytics_journal_ins AFTER INSERT ON ` + table +
			` REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION ` + schema + `.analytics_journal_requests()`,
		`CREATE OR REPLACE TRIGGER analytics_journal_upd AFTER UPDATE ON ` + table +
			` REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION ` + schema + `.analytics_journal_requests()`,
		`CREATE OR REPLACE TRIGGER analytics_journal_del AFTER DELETE ON ` + table +
			` REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT EXECUTE FUNCTION ` + schema + `.analytics_journal_requests()`,
		`CREATE OR REPLACE TRIGGER analytics_journal_trunc AFTER TRUNCATE ON ` + table +
			` FOR EACH STATEMENT EXECUTE FUNCTION ` + schema + `.analytics_journal_requests()`,
	}
	// Each runs only when its catalog definition differs, under the lock timeout: CREATE OR
	// REPLACE TRIGGER waits on every writer of tmx.requests (the start's bulk updates included).
	return execDDLAll(ctx, db, stmts)
}

// errJournalNotBeside: tmx.requests is in another database than the journal (usage rows can't be
// journaled by trigger; analytics runs without the requests mirror).
var errJournalNotBeside = errors.New("analytics journal is not in the request log's database")

// dropRequestTriggers stops journaling tmx.requests (analytics turned off).
func dropRequestTriggers(ctx context.Context, db *sql.DB, table string) {
	for _, t := range []string{"analytics_journal_ins", "analytics_journal_upd", "analytics_journal_del", "analytics_journal_trunc"} {
		_, _ = db.ExecContext(ctx, `DROP TRIGGER IF EXISTS `+t+` ON `+table)
	}
}

// syncRequestRows copies the given tmx.requests rows; ids no longer in the source are deleted.
func (an *analytics) syncRequestRows(ctx context.Context, ids []string) error {
	if an.reqMirror == nil {
		return nil
	}
	arr := "{" + strings.Join(ids, ",") + "}"
	if _, err := an.reqMirror.copy(ctx, `id = ANY($1::bigint[])`, arr); err != nil {
		return err
	}
	present := map[string]bool{}
	rows, err := an.reqMirror.src.QueryContext(ctx, `SELECT id::text FROM `+an.reqMirror.srcTable+` WHERE id = ANY($1::bigint[])`, arr)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			_ = rows.Close()
			return err
		}
		present[id] = true
	}
	if err = closeRows(rows); err != nil {
		return err
	}
	var gone []string
	for _, id := range ids {
		if !present[id] {
			gone = append(gone, id)
		}
	}
	if len(gone) > 0 {
		_, err = an.db.ExecContext(ctx, `DELETE FROM requests WHERE id = ANY($1::bigint[])`, "{"+strings.Join(gone, ",")+"}")
	}
	return err
}

// reconcileAllRequests makes the requests copy equal to tmx.requests: upserts everything and
// deletes copies whose source row is gone (backfill).
func (an *analytics) reconcileAllRequests(ctx context.Context) (int, error) {
	if an.reqMirror == nil {
		return 0, nil
	}
	n, err := an.reqMirror.copy(ctx, `TRUE`)
	if err != nil {
		return n, err
	}
	src := map[int64]bool{}
	rows, err := an.reqMirror.src.QueryContext(ctx, `SELECT id FROM `+an.reqMirror.srcTable)
	if err != nil {
		return n, err
	}
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			_ = rows.Close()
			return n, err
		}
		src[id] = true
	}
	if err = closeRows(rows); err != nil {
		return n, err
	}
	rows, err = an.db.QueryContext(ctx, `SELECT id FROM requests`)
	if err != nil {
		return n, err
	}
	var gone []string
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			_ = rows.Close()
			return n, err
		}
		if !src[id] {
			gone = append(gone, fmt.Sprint(id))
		}
	}
	if err = closeRows(rows); err != nil {
		return n, err
	}
	for start := 0; start < len(gone); start += 5000 {
		end := min(start+5000, len(gone))
		if _, err = an.db.ExecContext(ctx, `DELETE FROM requests WHERE id = ANY($1::bigint[])`,
			"{"+strings.Join(gone[start:end], ",")+"}"); err != nil {
			return n, err
		}
	}
	return n, nil
}

// proxyKeysForTraces maps captured exchanges to their proxy session keys.
func (an *analytics) proxyKeysForTraces(ctx context.Context, traces []string) ([]string, error) {
	rows, err := an.a.db.QueryContext(ctx, `SELECT DISTINCT CASE WHEN client_session_id <> '' THEN client_session_id
		ELSE session_id END FROM `+schema+`.exchanges WHERE trace_id = ANY($1::text[]) AND method = 'POST'`, pgArray(traces))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var keys []string
	for rows.Next() {
		var k string
		if err = rows.Scan(&k); err != nil {
			return nil, err
		}
		if k != "" {
			keys = append(keys, k)
		}
	}
	return keys, rows.Err()
}

// ---- extraction ----

// msgRow is one message as it should be stored.
type msgRow struct {
	sourceSeq            int64
	externalID, parentID string
	ts                   *time.Time
	role, model          string
	usage, metadata      []byte
	blob                 string
	digest               string
	// produce returns the stored message JSON and its items; only called for rows being written.
	produce func() (json.RawMessage, []ConvItem, error)
}

type sessionRow struct {
	id, kind, harness, externalID string
	altIDs                        []string
	machine, project, cwd, title  string
	viaProxy                      *bool
	shadowedBy                    *string
	startedAt, endedAt            *time.Time
	model                         string
	exchanges                     int
	traceID                       string
	metadata                      []byte
}

// writeSession stores the session row and rewrites messages from the first one whose digest
// changed (all of them when the session was extracted by an older version). All in one
// transaction; messages are produced and inserted a chunk at a time so a huge session never sits
// in memory whole.
func (an *analytics) writeSession(ctx context.Context, s sessionRow, msgs []msgRow) error {
	first, existingLen, sameVersion, err := an.storedPrefix(ctx, s.id, msgs)
	if err != nil {
		return err
	}
	unchanged := sameVersion && first == len(msgs) && existingLen == len(msgs)

	tx, err := an.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	alt := s.altIDs
	if alt == nil {
		alt = []string{}
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO sessions (id, kind, harness, external_id, alt_ids, machine,
		project, cwd, title, via_proxy, shadowed_by, started_at, ended_at, model, messages, exchanges, trace_id,
		metadata, version, extracted_at)
		VALUES ($1,$2,$3,$4,$5::text[],$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19, now())
		ON CONFLICT (id) DO UPDATE SET kind = EXCLUDED.kind, harness = EXCLUDED.harness,
			external_id = EXCLUDED.external_id, alt_ids = EXCLUDED.alt_ids, machine = EXCLUDED.machine,
			project = EXCLUDED.project, cwd = EXCLUDED.cwd, title = EXCLUDED.title, via_proxy = EXCLUDED.via_proxy,
			shadowed_by = EXCLUDED.shadowed_by, started_at = EXCLUDED.started_at, ended_at = EXCLUDED.ended_at,
			model = EXCLUDED.model, messages = EXCLUDED.messages, exchanges = EXCLUDED.exchanges,
			trace_id = EXCLUDED.trace_id, metadata = EXCLUDED.metadata, version = EXCLUDED.version,
			extracted_at = now()`,
		s.id, s.kind, s.harness, s.externalID, pgArray(alt), cleanText(s.machine), cleanText(s.project),
		cleanText(s.cwd), cleanText(s.title), s.viaProxy, s.shadowedBy, s.startedAt, s.endedAt, s.model,
		len(msgs), s.exchanges, s.traceID, jsonOrEmpty(s.metadata), analyticsVersion); err != nil {
		return fmt.Errorf("session row: %w", err)
	}
	if !unchanged {
		if _, err = tx.ExecContext(ctx, `DELETE FROM messages WHERE session_id = $1 AND seq >= $2`, s.id, first); err != nil {
			return err
		}
		var mrows, irows [][]any
		pending := 0
		flush := func() error {
			if err := insertRows(ctx, tx, "messages", []string{"session_id", "seq", "source_seq", "external_id",
				"parent_id", "ts", "role", "model", "message", "usage", "metadata", "blob", "digest"}, mrows, ""); err != nil {
				return fmt.Errorf("messages: %w", err)
			}
			if err := insertRows(ctx, tx, "items", []string{"session_id", "seq", "idx", "role", "kind", "name", "call_id",
				"is_error", "text", "data", "ts", "model"}, irows, ""); err != nil {
				return fmt.Errorf("items: %w", err)
			}
			mrows, irows, pending = nil, nil, 0
			return nil
		}
		for seq := first; seq < len(msgs); seq++ {
			m := msgs[seq]
			msg, items, errP := m.produce()
			if errP != nil {
				return errP
			}
			mrows = append(mrows, []any{s.id, seq, m.sourceSeq, cleanText(m.externalID), cleanText(m.parentID), m.ts,
				m.role, m.model, nullableJSON(msg), nullableJSON(m.usage), jsonOrEmpty(m.metadata), m.blob, m.digest})
			pending += len(msg)
			for j, it := range items {
				ts := it.TS
				if ts == nil {
					ts = m.ts
				}
				irows = append(irows, []any{s.id, seq, j, it.Role, it.Kind, cleanText(it.Name), cleanText(it.CallID),
					it.IsError, cleanText(it.Text), nullableJSON([]byte(it.Data)), ts, it.Model})
				pending += len(it.Text) + len(it.Data)
			}
			if pending >= writeChunkBytes || len(mrows) >= writeChunkMsgs {
				if err = flush(); err != nil {
					return err
				}
			}
		}
		if err = flush(); err != nil {
			return err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE sessions SET items = (SELECT count(*) FROM items WHERE session_id = $1)
		WHERE id = $1`, s.id); err != nil {
		return err
	}
	return an.commitUnit(ctx, tx)
}

// storedPrefix compares msgs with the messages analytics holds for session id: first is the
// length of the prefix whose digests are unchanged (0 when an older version extracted it),
// existingLen the number of stored messages compared, sameVersion whether the stored session (if
// any) has the current extraction version.
func (an *analytics) storedPrefix(ctx context.Context, id string, msgs []msgRow) (first, existingLen int, sameVersion bool, err error) {
	existing := map[int]string{}
	var storedVersion sql.NullInt64
	if err = an.db.QueryRowContext(ctx, `SELECT version FROM sessions WHERE id = $1`, id).Scan(&storedVersion); err != nil &&
		!errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, err
	}
	err = nil
	sameVersion = !storedVersion.Valid || storedVersion.Int64 == analyticsVersion
	if sameVersion {
		rows, errQ := an.db.QueryContext(ctx, `SELECT seq, digest FROM messages WHERE session_id = $1`, id)
		if errQ != nil {
			return 0, 0, false, errQ
		}
		for rows.Next() {
			var seq int
			var d string
			if errQ = rows.Scan(&seq, &d); errQ != nil {
				_ = rows.Close()
				return 0, 0, false, errQ
			}
			existing[seq] = d
		}
		if errQ = closeRows(rows); errQ != nil {
			return 0, 0, false, errQ
		}
	}
	for first < len(msgs) && existing[first] == msgs[first].digest && existing[first] != "" {
		first++
	}
	return first, len(existing), sameVersion, nil
}

// unchangedPrefix is storedPrefix's first: messages before it need no rewrite.
func (an *analytics) unchangedPrefix(ctx context.Context, id string, msgs []msgRow) (int, error) {
	first, _, _, err := an.storedPrefix(ctx, id, msgs)
	return first, err
}

func (an *analytics) deleteSession(ctx context.Context, id string) error {
	_, err := an.db.ExecContext(ctx, `DELETE FROM sessions WHERE id = $1`, id)
	return err
}

// parkedSizeError reports a session whose pending work is over the park cap (FLT-1279): the
// worker parks it instead of extracting it.
type parkedSizeError struct{ pending, cap int }

func (e *parkedSizeError) Error() string {
	return fmt.Sprintf("session has %d pending messages, over the park cap of %d", e.pending, e.cap)
}

// sizeUnjudgedError is any error before a session's size verdict: loading its message set, or
// reading the stored count or the exact prefix (FLT-1279). The worker defers such a unit as its
// own outcome: no attempt, no extraction deadline allowance, no prefetch and no failed row.
type sizeUnjudgedError struct{ err error }

func (e *sizeUnjudgedError) Error() string { return "session size not judged" }
func (e *sizeUnjudgedError) Unwrap() error { return e.err }

// importedSet is one imported session's message set, read once: its size is checked, its
// manifests prefetched and its messages written from the same rows.
type importedSet struct {
	msgs  []msgRow
	model string
}

// loadJudged reads one imported session's message set and judges its size on that set. capFor
// is the cap decision, made only once the set has loaded: it returns the session's cap, 0 for
// none (the worker consumes an unpark's one exemption there). With capFor nil no cap applies.
// It fails with *parkedSizeError over the cap, and with *sizeUnjudgedError for any error before
// the verdict; nothing is prefetched either way.
func (an *analytics) loadJudged(ctx context.Context, id string, capFor func(string) int) (importedSet, error) {
	msgs, model, err := an.importedMessages(ctx, id)
	if err != nil {
		if capFor != nil {
			return importedSet{}, &sizeUnjudgedError{err}
		}
		return importedSet{}, err
	}
	if capFor != nil {
		if parkCap := capFor(id); parkCap > 0 {
			if err = an.checkPending(ctx, id, msgs, parkCap); err != nil {
				var oversized *parkedSizeError
				if !errors.As(err, &oversized) {
					err = &sizeUnjudgedError{err}
				}
				return importedSet{}, err
			}
		}
	}
	return importedSet{msgs: msgs, model: model}, nil
}

// extractImportedBatch extracts imported sessions, warming the read cache per chunk of sessions
// so blobs come out of R2 a pack span at a time. Each session's message rows are read once and
// judged on that set (loadJudged, with capFor): a session over its cap or not judged fails
// before anything of it is prefetched; the set that passes is the one prefetched and written.
// Returns the sessions that failed.
func (an *analytics) extractImportedBatch(ctx context.Context, ids []string, capFor func(string) int) map[string]error {
	failed := map[string]error{}
	for start := 0; start < len(ids); {
		var manifests []string
		loaded := map[string]importedSet{}
		end := start
		for end < len(ids) && (end == start || len(manifests) < prefetchChunkMsgs) {
			id := ids[end]
			end++
			set, err := an.loadJudged(ctx, id, capFor)
			if err != nil {
				failed[id] = err
				continue
			}
			loaded[id] = set
			for _, m := range set.msgs {
				manifests = append(manifests, m.blob)
			}
		}
		if len(loaded) == 0 {
			start = end
			continue
		}
		// Owned tests count prefetches here; parked and unjudged sessions never reach it.
		if err := an.boundary(ctx, "prefetch_session"); err != nil {
			for id := range loaded {
				failed[id] = err
			}
			start = end
			continue
		}
		an.a.prefetchBodiesOpt(ctx, manifests, false)
		for _, id := range ids[start:end] {
			set, ok := loaded[id]
			if !ok {
				continue
			}
			if err := an.extractImported(ctx, id, set); err != nil {
				failed[id] = err
			} else {
				an.extracted.Add(1)
			}
		}
		start = end
	}
	return failed
}

// checkPending fails with a *parkedSizeError when msgs, an imported session's current message
// set, holds more than parkCap messages after the prefix analytics holds unchanged. Total
// messages bound pending work from above, so a set within the cap needs no read. The stored
// copy bounds it from below (the unchanged prefix is never longer), so a set over the stored
// count by more than the cap parks without reading digests; only the rest pays for the exact
// prefix, the same read writeSession makes.
func (an *analytics) checkPending(ctx context.Context, id string, msgs []msgRow, parkCap int) error {
	if len(msgs) <= parkCap {
		return nil
	}
	var stored int
	err := an.db.QueryRowContext(ctx, `SELECT CASE WHEN version = $2 THEN messages ELSE 0 END FROM sessions
		WHERE id = $1`, id, analyticsVersion).Scan(&stored)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	pending := len(msgs) - stored
	if pending <= parkCap {
		first, errP := an.unchangedPrefix(ctx, id, msgs)
		if errP != nil {
			return errP
		}
		pending = len(msgs) - first
	}
	if pending > parkCap {
		return &parkedSizeError{pending: pending, cap: parkCap}
	}
	return nil
}

func (an *analytics) extractImported(ctx context.Context, id string, set importedSet) error {
	s := sessionRow{id: id, kind: "imported"}
	var started, ended sql.NullTime
	var via sql.NullBool
	err := an.a.db.QueryRowContext(ctx, `SELECT harness, external_id, machine, project, cwd, title, via_proxy,
		started_at, ended_at, metadata FROM `+schema+`.sessions WHERE id = $1`, id).Scan(&s.harness, &s.externalID,
		&s.machine, &s.project, &s.cwd, &s.title, &via, &started, &ended, &s.metadata)
	if errors.Is(err, sql.ErrNoRows) {
		// Deleted: drop it, un-shadow its proxied twin, drop its usage copies.
		var ext string
		_ = an.db.QueryRowContext(ctx, `SELECT external_id FROM sessions WHERE id = $1`, id).Scan(&ext)
		if err = an.deleteSession(ctx, id); err != nil {
			return err
		}
		if ext != "" {
			_, _ = an.db.ExecContext(ctx, `UPDATE sessions SET shadowed_by = NULL WHERE id = $1 AND shadowed_by = $2`,
				"proxy:"+ext, id)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if via.Valid {
		s.viaProxy = &via.Bool
	}
	s.startedAt, s.endedAt = nullTimePtr(started), nullTimePtr(ended)
	if set.model != "" {
		s.model = set.model
	}
	if err = an.writeSession(ctx, s, set.msgs); err != nil {
		return err
	}
	// Its proxied twin (same client session id) is shadowed by this transcript.
	_, err = an.db.ExecContext(ctx, `UPDATE sessions SET shadowed_by = $1 WHERE id = $2`, id, "proxy:"+s.externalID)
	return err
}

// importedMessages reads an imported session's message rows from the archive index, with their
// digests and lazy producers (no blob is read until produce runs), and the last non-empty model.
func (an *analytics) importedMessages(ctx context.Context, id string) ([]msgRow, string, error) {
	rows, err := an.a.db.QueryContext(ctx, `SELECT external_id, seq, parent_id, ts, role, model, message, usage,
		metadata FROM `+schema+`.session_messages WHERE session_id = $1 ORDER BY seq, ts, external_id`, id)
	if err != nil {
		return nil, "", err
	}
	var msgs []msgRow
	var lastModel string
	for rows.Next() {
		var m msgRow
		var ts sql.NullTime
		var usage []byte
		if err = rows.Scan(&m.externalID, &m.sourceSeq, &m.parentID, &ts, &m.role, &m.model, &m.blob, &usage,
			&m.metadata); err != nil {
			_ = rows.Close()
			return nil, "", err
		}
		m.ts, m.usage = nullTimePtr(ts), usage
		m.digest = digestOf(m.blob, string(usage), string(m.metadata), m.externalID, m.parentID, m.role, m.model,
			fmt.Sprint(m.sourceSeq), timeKey(m.ts))
		blob, role, model, ts2 := m.blob, m.role, m.model, m.ts
		m.produce = func() (json.RawMessage, []ConvItem, error) {
			body, errB := an.a.rebuildBodyNoMedia(ctx, blob)
			if errB != nil {
				return nil, nil, errB
			}
			msg := gjson.GetBytes(body, "message")
			items := normalizeMessage(msg, role)
			for i := range items {
				items[i].TS = ts2
				if model != "" && items[i].Role == "assistant" {
					items[i].Model = model
				}
			}
			return json.RawMessage(msg.Raw), items, nil
		}
		if m.model != "" {
			lastModel = m.model
		}
		msgs = append(msgs, m)
	}
	if err = closeRows(rows); err != nil {
		return nil, "", err
	}
	return msgs, lastModel, nil
}

type proxyExchange struct {
	traceID          string
	url              string
	ts               time.Time
	finished         sql.NullTime
	status           int
	requestBytes     int64
	reqBody, resBody string
	sessionID        string
}

// extractProxy rebuilds a proxied session (key = the client's session id, or the canonical one)
// from the exchange with the largest successful request plus its response — the same choice
// GET /tmx/archive/conversation makes.
func (an *analytics) extractProxy(ctx context.Context, key string) error {
	id := "proxy:" + key
	rows, err := an.a.db.QueryContext(ctx, `SELECT trace_id, url, ts, finished_at, status, request_bytes, request_body,
		response_body, session_id, client_session_id FROM `+schema+`.exchanges
		WHERE (client_session_id = $1 OR session_id = $1) AND method = 'POST' ORDER BY ts`, key)
	if err != nil {
		return err
	}
	var exch []proxyExchange
	alt := map[string]bool{}
	for rows.Next() {
		var e proxyExchange
		var client string
		if err = rows.Scan(&e.traceID, &e.url, &e.ts, &e.finished, &e.status, &e.requestBytes, &e.reqBody, &e.resBody,
			&e.sessionID, &client); err != nil {
			_ = rows.Close()
			return err
		}
		// The session_id match only counts for exchanges without a client id of their own.
		if client != "" && client != key {
			continue
		}
		exch = append(exch, e)
		if e.sessionID != "" && e.sessionID != key {
			alt[e.sessionID] = true
		}
	}
	if err = closeRows(rows); err != nil {
		return err
	}
	if len(exch) == 0 {
		return an.deleteSession(ctx, id)
	}
	s := sessionRow{id: id, kind: "proxy", externalID: key, exchanges: len(exch)}
	for k := range alt {
		s.altIDs = append(s.altIDs, k)
	}
	sort.Strings(s.altIDs)
	first, last := exch[0].ts, exch[len(exch)-1].ts
	if exch[len(exch)-1].finished.Valid {
		last = exch[len(exch)-1].finished.Time
	}
	s.startedAt, s.endedAt = &first, &last
	var shadow string
	if errS := an.a.db.QueryRowContext(ctx, `SELECT id FROM `+schema+`.sessions WHERE external_id = $1
		ORDER BY updated_at DESC LIMIT 1`, key).Scan(&shadow); errS == nil {
		s.shadowedBy = &shadow
	}

	best := -1
	for i, e := range exch {
		if e.status >= 200 && e.status < 300 && (best < 0 || e.requestBytes >= exch[best].requestBytes) {
			best = i
		}
	}
	var msgs []msgRow
	if best >= 0 {
		b := exch[best]
		s.traceID = b.traceID
		if rl := requestlog.Default(); rl != nil {
			_ = rl.DB().QueryRowContext(ctx, `SELECT harness, machine FROM `+rl.Schema()+`.requests
				WHERE trace_id = $1 ORDER BY id LIMIT 1`, b.traceID).Scan(&s.harness, &s.machine)
		}
		an.a.prefetchBodiesOpt(ctx, []string{b.reqBody}, false)
		an.a.blobs.Prefetch(ctx, []string{b.resBody})
		if msgs, s.model, err = an.proxyMessages(ctx, b); err != nil {
			return err
		}
		for _, m := range msgs {
			if m.role == "user" && s.title == "" {
				if _, items, errP := m.produce(); errP == nil {
					for _, it := range items {
						if it.Kind == "text" && strings.TrimSpace(it.Text) != "" {
							s.title = truncateRunes(strings.TrimSpace(it.Text), 120)
							break
						}
					}
				}
			}
		}
	}
	return an.writeSession(ctx, s, msgs)
}

// proxyMessages splits the request into one message per system block / conversation element and
// appends the response as the final assistant message.
func (an *analytics) proxyMessages(ctx context.Context, e proxyExchange) ([]msgRow, string, error) {
	var msgs []msgRow
	ts := e.ts
	model := ""
	if e.reqBody != "" {
		body, err := an.a.rebuildBodyNoMedia(ctx, e.reqBody)
		if err != nil {
			return nil, "", err
		}
		elementBlobs := map[string][]string{}
		if raw, errM := an.a.blobs.Get(ctx, e.reqBody); errM == nil {
			var mf Manifest
			if json.Unmarshal(raw, &mf) == nil {
				for _, k := range mf.Keys {
					if k.Array {
						elementBlobs[k.Key] = k.Items
					}
				}
			}
		}
		root := gjson.ParseBytes(body)
		model = requestModel(body, e.url)
		add := func(role, blob string, raw gjson.Result, conv func() []ConvItem) {
			rawCopy := raw.Raw
			msgs = append(msgs, msgRow{role: role, model: model, ts: &ts, blob: blob,
				digest:  digestOf(blob, HashOf([]byte(rawCopy)), role),
				produce: func() (json.RawMessage, []ConvItem, error) { return json.RawMessage(rawCopy), conv(), nil }})
		}
		if sys := root.Get("system"); sys.Exists() {
			add("system", "", sys, func() []ConvItem { return contentItems(sys, "system") })
		}
		if ins := root.Get("instructions"); ins.Type == gjson.String && ins.String() != "" {
			text := ins.String()
			add("system", "", ins, func() []ConvItem { return []ConvItem{item("system", "text", text, "")} })
		}
		for _, key := range []string{"messages", "input", "contents"} {
			v := root.Get(key)
			if v.Type == gjson.String {
				text := v.String()
				add("user", "", v, func() []ConvItem { return []ConvItem{item("user", "text", text, "")} })
				continue
			}
			blobs := elementBlobs[key]
			i := 0
			v.ForEach(func(_, m gjson.Result) bool {
				blob := ""
				if i < len(blobs) {
					blob = blobs[i]
				}
				i++
				mm := m
				role := firstNonEmptyStr(m.Get("role").String(), "event")
				if role == "model" {
					role = "assistant"
				}
				add(role, blob, mm, func() []ConvItem { return normalizeMessage(mm, "") })
				return true
			})
		}
	}
	if e.resBody != "" {
		resp, err := an.a.blobs.Get(ctx, e.resBody)
		if err != nil {
			return nil, "", err
		}
		done := e.ts
		if e.finished.Valid {
			done = e.finished.Time
		}
		items := responseItems(resp)
		for i := range items {
			items[i].Model = model
		}
		msgs = append(msgs, msgRow{role: "assistant", model: model, ts: &done, blob: e.resBody,
			digest: digestOf(e.resBody, e.traceID, "response"),
			produce: func() (json.RawMessage, []ConvItem, error) {
				out, _ := json.Marshal(map[string]any{"role": "assistant", "response_of": e.traceID})
				return out, items, nil
			}})
	}
	return msgs, model, nil
}

// ---- backfill & status ----

// BackfillResult reports what a backfill queued.
type BackfillResult struct {
	Sessions    int64  `json:"sessions"`
	Proxy       int64  `json:"proxy_sessions"`
	Threads     int64  `json:"threads"`
	Commits     int64  `json:"commits"`
	Prompts     int64  `json:"prompts"`
	Attachments int64  `json:"attachments"`
	PRs         int64  `json:"pull_requests"`
	Exchanges   int64  `json:"exchanges"`
	RequestRows int    `json:"request_rows"`    // tmx.requests rows copied (copies of deleted rows are removed)
	Replayed    int    `json:"replayed"`        // failed entries + sessions deleted from the archive
	Since       string `json:"since,omitempty"` // targeted replay (AnalyticsBackfillSince)
}

// importedGhosts lists imported sessions in analytics that the archive no longer has.
func (an *analytics) importedGhosts(ctx context.Context) ([]string, error) {
	have := map[string]bool{}
	rows, err := an.a.db.QueryContext(ctx, `SELECT id FROM `+schema+`.sessions`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		have[id] = true
	}
	if err = closeRows(rows); err != nil {
		return nil, err
	}
	rows, err = an.db.QueryContext(ctx, `SELECT id FROM sessions WHERE kind = 'imported'`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		if !have[id] {
			out = append(out, id)
		}
	}
	return out, rows.Err()
}

// ErrAnalyticsOff is returned when TMX_ANALYTICS_DSN is not configured.
var ErrAnalyticsOff = errors.New("analytics is off (TMX_ANALYTICS_DSN)")

// AnalyticsBackfill queues every archived session (imported and proxied) for extraction, copies
// every captured exchange and restarts the tmx.requests copy from the beginning. Idempotent.
func (a *Archive) AnalyticsBackfill(ctx context.Context) (*BackfillResult, error) {
	an := a.analyticsDB()
	if an == nil {
		return nil, a.analyticsUnavailable()
	}
	an.backfilling.Store(true)
	defer an.backfilling.Store(false)
	res := &BackfillResult{}
	an.idxMu.Lock()
	err := an.setState(ctx, "trgm_index", "pending")
	if err == nil {
		_, err = an.db.ExecContext(ctx, `DROP INDEX IF EXISTS `+trgmIndexNames)
	}
	an.idxMu.Unlock()
	if err != nil {
		return nil, err
	}
	// Replay what failed before, and drop imported sessions the archive no longer has (a delete
	// whose journal entry failed): extractImported deletes them. Parked sessions keep their
	// records: only an unpark brings one back (AnalyticsUnpark), and the session entries queued
	// below are parked again by the worker without a new record.
	var replay [][2]string
	var replayedFailed []string
	rows, err := an.db.QueryContext(ctx, `SELECT journal_id, kind, ref FROM failed WHERE error <> $1`, parkedError)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var jid int64
		var k, r string
		if err = rows.Scan(&jid, &k, &r); err != nil {
			_ = rows.Close()
			return nil, err
		}
		replay = append(replay, [2]string{k, r})
		replayedFailed = append(replayedFailed, fmt.Sprint(jid))
	}
	if err = closeRows(rows); err != nil {
		return nil, err
	}
	ghosts, err := an.importedGhosts(ctx)
	if err != nil {
		return nil, err
	}
	for _, g := range ghosts {
		replay = append(replay, [2]string{"session", g})
	}
	threadGhosts, err := an.threadGhosts(ctx)
	if err != nil {
		return nil, err
	}
	for _, g := range threadGhosts {
		replay = append(replay, [2]string{"thread", g})
	}
	commitGhosts, err := an.commitGhosts(ctx)
	if err != nil {
		return nil, err
	}
	for _, g := range commitGhosts {
		replay = append(replay, [2]string{"commit", g})
	}
	if err = an.replayJournal(ctx, replay); err != nil {
		return nil, err
	}
	res.Replayed = len(replay)
	// Sessions, then every proxied session, are queued before the exchanges are copied, so no
	// exchange is in the mirror while the work it owes downstream exists nowhere
	// (recoverAbsentExchanges). Proxy extraction reads the archive's exchanges, not the mirror's,
	// so the order costs nothing.
	tag, err := a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref)
		SELECT 'session', id FROM `+schema+`.sessions ORDER BY started_at NULLS LAST, id`)
	if err != nil {
		return nil, err
	}
	res.Sessions, _ = tag.RowsAffected()
	tag, err = a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref)
		SELECT DISTINCT 'proxy', CASE WHEN client_session_id <> '' THEN client_session_id ELSE session_id END
		FROM `+schema+`.exchanges WHERE method = 'POST' AND (client_session_id <> '' OR session_id <> '')`)
	if err != nil {
		return nil, err
	}
	res.Proxy, _ = tag.RowsAffected()
	n, errX := an.exchMirror.copy(ctx, `TRUE`)
	if errX != nil {
		return nil, fmt.Errorf("exchanges: %w", errX)
	}
	res.Exchanges = int64(n)
	tag, err = a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref) SELECT 'thread', id FROM `+schema+`.threads`)
	if err != nil {
		return nil, err
	}
	res.Threads, _ = tag.RowsAffected()
	tag, err = a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref) SELECT 'commit', id FROM `+schema+`.commits`)
	if err != nil {
		return nil, err
	}
	res.Commits, _ = tag.RowsAffected()
	tag, err = a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref) SELECT 'prompt', id FROM `+schema+`.prompt_history`)
	if err != nil {
		return nil, err
	}
	res.Prompts, _ = tag.RowsAffected()
	n, errA := an.attMirror.copy(ctx, `TRUE`)
	if errA != nil {
		return nil, fmt.Errorf("attachments: %w", errA)
	}
	res.Attachments = int64(n)
	tag, err = a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref) SELECT 'pull_request', id FROM `+schema+`.pull_requests`)
	if err != nil {
		return nil, err
	}
	res.PRs, _ = tag.RowsAffected()
	// Under the worker lock: a row mirrored by step() during the scan must not be judged absent.
	an.mu.Lock()
	res.RequestRows, err = an.reconcileAllRequests(ctx)
	an.mu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("requests: %w", err)
	}
	if len(replayedFailed) > 0 {
		// A row the worker turned parked since the scan above (the same journal id, upserted) is
		// no longer a failure to replay: it stays, as every parked record does.
		_, _ = an.db.ExecContext(ctx, `DELETE FROM failed WHERE journal_id = ANY($1::bigint[]) AND error <> $2`,
			"{"+strings.Join(replayedFailed, ",")+"}", parkedError)
	}
	an.poke()
	return res, nil
}

// AnalyticsBackfillSince is a targeted replay (POST /tmx/analytics/backfill?since=): it queues
// only what the archive changed at or after since — sessions by updated_at, proxied sessions by
// exchange ts or finished_at, and threads, commits, prompts, attachments and pull requests by
// ingested_at (their archive write time) — plus every exchange the mirror lacks, whatever its
// time, with its proxied session (recoverAbsentExchanges: a spooled exchange stored during an outage
// keeps the time it ran), and imported sessions, threads and commits the archive no longer has
// (deletes are found by absence, not by time). Unlike the full backfill it leaves
// the trigram indexes, the failed entries and the tmx.requests copy alone: usage rows are journaled
// by trigger even while analytics is down. A zero since runs the full backfill.
func (a *Archive) AnalyticsBackfillSince(ctx context.Context, since time.Time) (*BackfillResult, error) {
	if since.IsZero() {
		return a.AnalyticsBackfill(ctx)
	}
	an := a.analyticsDB()
	if an == nil {
		return nil, a.analyticsUnavailable()
	}
	since = since.UTC()
	res := &BackfillResult{Since: since.Format(time.RFC3339Nano)}
	var replay [][2]string
	for kind, list := range map[string]func(context.Context) ([]string, error){
		"session": an.importedGhosts, "thread": an.threadGhosts, "commit": an.commitGhosts} {
		ghosts, err := list(ctx)
		if err != nil {
			return nil, err
		}
		for _, g := range ghosts {
			replay = append(replay, [2]string{kind, g})
		}
	}
	sort.Slice(replay, func(i, j int) bool {
		return replay[i][0] < replay[j][0] || (replay[i][0] == replay[j][0] && replay[i][1] < replay[j][1])
	})
	if err := an.replayJournal(ctx, replay); err != nil {
		return nil, err
	}
	res.Replayed = len(replay)
	copied, queued, err := an.recoverAbsentExchanges(ctx)
	res.Exchanges, res.Proxy = copied, int64(len(queued))
	if err != nil {
		return nil, fmt.Errorf("exchanges: %w", err)
	}
	// Proxied sessions to extract again, past those the walk queued: sessions with an exchange
	// at or after since, and those of every exchange whose journal entry is still pending (a walk
	// stopped between its copy and its proxy queue leaves one; so does any exchange the worker
	// has not reached yet).
	more, err := queryStrings(ctx, a.db, `SELECT k FROM (
			SELECT CASE WHEN client_session_id <> '' THEN client_session_id ELSE session_id END AS k
			FROM `+schema+`.exchanges WHERE method = 'POST' AND (client_session_id <> '' OR session_id <> '')
				AND (ts >= $1 OR finished_at >= $1)
			UNION
			SELECT CASE WHEN e.client_session_id <> '' THEN e.client_session_id ELSE e.session_id END
			FROM `+journalTable+` j JOIN `+schema+`.exchanges e ON e.trace_id = j.ref
			WHERE j.kind = 'exchange' AND e.method = 'POST' AND (e.client_session_id <> '' OR e.session_id <> '')
		) s ORDER BY k`, since)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(more))
	for _, k := range more {
		if !queued[k] {
			keys = append(keys, k)
		}
	}
	if len(keys) > 0 {
		tag, errP := a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref)
			SELECT 'proxy', k FROM unnest($1::text[]) WITH ORDINALITY AS u(k, n) ORDER BY n`, pgTextArray(keys))
		if errP != nil {
			return nil, errP
		}
		n, _ := tag.RowsAffected()
		res.Proxy += n
	}
	queue := []struct {
		dst *int64
		sql string
	}{
		{&res.Sessions, `SELECT 'session', id FROM ` + schema + `.sessions WHERE updated_at >= $1 ORDER BY started_at NULLS LAST, id`},
		{&res.Threads, `SELECT 'thread', id FROM ` + schema + `.threads WHERE ingested_at >= $1`},
		{&res.Commits, `SELECT 'commit', id FROM ` + schema + `.commits WHERE ingested_at >= $1`},
		{&res.Prompts, `SELECT 'prompt', id FROM ` + schema + `.prompt_history WHERE ingested_at >= $1`},
		{&res.PRs, `SELECT 'pull_request', id FROM ` + schema + `.pull_requests WHERE ingested_at >= $1`},
	}
	for _, q := range queue {
		tag, errQ := a.db.ExecContext(ctx, `INSERT INTO `+journalTable+` (kind, ref) `+q.sql, since)
		if errQ != nil {
			return nil, errQ
		}
		*q.dst, _ = tag.RowsAffected()
	}
	n, err := an.attMirror.copy(ctx, `ingested_at >= $1`, since)
	if err != nil {
		return nil, fmt.Errorf("attachments: %w", err)
	}
	res.Attachments = int64(n)
	an.poke()
	return res, nil
}

// exchangeReplayPage is how many archive exchange keys one step of the since walk reads.
const exchangeReplayPage = 2000

// recoverAbsentExchanges copies every archive exchange the analytics mirror lacks into it, and
// queues the proxied session of each one it copies. It returns how many exchanges it copied and
// the proxy keys it queued. The archive keys exchanges by trace_id, an opaque text id, so no key
// or time bounds what an outage left behind: a spooled exchange is stored with the time it ran,
// hours or days before the write. But exchanges are insert-only (storeExchange inserts ON
// CONFLICT DO NOTHING; nothing updates them), so a mirror row, once there, equals its archive
// row, and "absent from the mirror" is exactly the set to copy.
//
// The walk reads trace ids in primary-key order a page at a time (trace_id > last, through the
// primary key's index), asks the mirror which of them it holds, and copies the rest. It can't
// miss a row: every row present when the walk passes its key is read once and copied unless the
// mirror has it; a row inserted behind the walk is inserted while analytics runs (this only runs
// then), so it journals itself and the worker copies it. A row the worker copies meanwhile is
// either seen as present or copied again by the same idempotent upsert.
//
// Mirror presence is never the only record of work still owed. For each page, the missing keys
// first get 'exchange' journal entries, then the rows are copied, then one archive transaction
// queues their proxied sessions and deletes those entries. A stop at any point leaves each copied
// exchange either with its proxy queued or with its entry pending; the worker turns a pending
// entry into the proxy (copy, then proxy handoff and acknowledgment in one transaction), and so
// does the next since call (AnalyticsBackfillSince queues the sessions of pending entries).
func (an *analytics) recoverAbsentExchanges(ctx context.Context) (int64, map[string]bool, error) {
	var copied int64
	queued := map[string]bool{}
	pageSQL := `SELECT trace_id FROM ` + schema + `.exchanges ORDER BY trace_id LIMIT ` + fmt.Sprint(exchangeReplayPage)
	var args []any
	for {
		page, err := queryStrings(ctx, an.a.db, pageSQL, args...)
		if err != nil {
			return copied, queued, err
		}
		if len(page) == 0 {
			return copied, queued, nil
		}
		// The first page has no lower bound, so even an empty trace id is read.
		pageSQL = `SELECT trace_id FROM ` + schema + `.exchanges WHERE trace_id > $1 ORDER BY trace_id LIMIT ` + fmt.Sprint(exchangeReplayPage)
		args = []any{page[len(page)-1]}
		heldList, err := queryStrings(ctx, an.db, `SELECT trace_id FROM exchanges WHERE trace_id = ANY($1::text[])`, pgTextArray(page))
		if err != nil {
			return copied, queued, err
		}
		held := make(map[string]bool, len(heldList))
		for _, id := range heldList {
			held[id] = true
		}
		absent := make([]string, 0, len(page)-len(held))
		for _, id := range page {
			if !held[id] {
				absent = append(absent, id)
			}
		}
		if len(absent) > 0 {
			keys, errR := an.recoverExchangePage(ctx, absent)
			if errR != nil {
				return copied, queued, errR
			}
			copied += int64(len(absent))
			for _, k := range keys {
				queued[k] = true
			}
		}
		if len(page) < exchangeReplayPage {
			return copied, queued, nil
		}
	}
}

// recoverExchangePage records, copies and hands off one page of missing exchanges, in that order
// (recoverAbsentExchanges); it returns the proxy keys it queued.
func (an *analytics) recoverExchangePage(ctx context.Context, absent []string) ([]string, error) {
	ids, err := queryStrings(ctx, an.a.db, `INSERT INTO `+journalTable+` (kind, ref)
		SELECT 'exchange', r FROM unnest($1::text[]) WITH ORDINALITY AS u(r, n) ORDER BY n RETURNING id::text`, pgTextArray(absent))
	if err != nil {
		return nil, err
	}
	if _, err = an.exchMirror.copy(ctx, `trace_id = ANY($1::text[])`, pgTextArray(absent)); err != nil {
		return nil, err
	}
	tx, err := an.a.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	keys, err := queryStrings(ctx, tx, `INSERT INTO `+journalTable+` (kind, ref)
		SELECT 'proxy', k FROM (SELECT DISTINCT CASE WHEN client_session_id <> '' THEN client_session_id ELSE session_id END AS k
			FROM `+schema+`.exchanges WHERE trace_id = ANY($1::text[]) AND method = 'POST'
				AND (client_session_id <> '' OR session_id <> '')) s ORDER BY k RETURNING ref`, pgTextArray(absent))
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM `+journalTable+` WHERE id = ANY($1::bigint[])`, "{"+strings.Join(ids, ",")+"}"); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return keys, nil
}

// queryStrings returns a one-column query's rows as strings.
func queryStrings(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, query string, args ...any) ([]string, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var s string
		if err = rows.Scan(&s); err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, s)
	}
	return out, closeRows(rows)
}

// AnalyticsStatus reports progress and counts.
func (a *Archive) AnalyticsStatus(ctx context.Context) (map[string]any, error) {
	an := a.analyticsDB()
	if an == nil {
		return nil, a.analyticsUnavailable()
	}
	// One scan gives the total and the per-kind backlog (FLT-1279: a stalled class shows its own).
	var backlog, retrying int64
	byKindBacklog := map[string]int64{}
	backlogKnown := false
	if rows, err := a.db.QueryContext(ctx, `SELECT kind, count(*), count(*) FILTER (WHERE attempts > 0)
		FROM `+journalTable+` GROUP BY kind`); err == nil {
		backlogKnown = true
		for rows.Next() {
			var k string
			var n, r int64
			if rows.Scan(&k, &n, &r) != nil {
				backlogKnown = false
				break
			}
			byKindBacklog[k] = n
			backlog += n
			retrying += r
		}
		if closeRows(rows) != nil {
			backlogKnown = false
		}
	}
	var parkedSessions int64 = -1 // -1: the count could not be read
	_ = an.db.QueryRowContext(ctx, `SELECT count(DISTINCT ref) FROM failed WHERE kind = 'session' AND error = $1`,
		parkedError).Scan(&parkedSessions)
	counts := map[string]int64{}
	for _, t := range []string{"sessions", "messages", "items", "exchanges", "requests", "failed", "prompt_history", "session_attachments"} {
		if t == "requests" && an.reqMirror == nil {
			continue
		}
		var n int64
		// Estimates for the big tables keep this cheap; exact counts for the small ones.
		q := `SELECT count(*) FROM ` + t
		if t == "items" || t == "messages" || t == "requests" {
			q = `SELECT GREATEST(reltuples, 0)::bigint FROM pg_class WHERE relname = '` + t + `'`
		}
		if err := an.db.QueryRowContext(ctx, q).Scan(&n); err == nil {
			counts[t] = n
		}
	}
	byKind := map[string]int64{}
	if rows, err := an.db.QueryContext(ctx, `SELECT kind, count(*) FROM sessions GROUP BY kind`); err == nil {
		for rows.Next() {
			var k string
			var n int64
			if rows.Scan(&k, &n) == nil {
				byKind[k] = n
			}
		}
		_ = rows.Close()
	}
	lastErr, _ := an.lastErr.Load().(string)
	trgm, _ := an.getState(ctx, "trgm_index")
	if trgm == "" {
		trgm = "built"
	}
	return map[string]any{
		"enabled":                 true,
		"version":                 analyticsVersion,
		"journal_backlog":         backlog,
		"journal_retrying":        retrying,
		"journal_backlog_by_kind": byKindBacklog,
		"parked_sessions":         parkedSessions,
		"sessions_parked":         an.worker.parked.Load(),
		"session_park_messages":   an.limits().parkMessages,
		"stalled_classes":         an.stallStatus(byKindBacklog, backlogKnown),
		"counts":                  counts,
		"sessions_by_kind":        byKind,
		"processed":               an.processed.Load(),
		"extracted":               an.extracted.Load(),
		"failures":                an.failures.Load(),
		"last_error":              lastErr,
		"last_run":                time.Unix(an.lastRunUnix.Load(), 0).UTC(),
		"completed_passes":        an.worker.passes.Load(),
		"last_completed_pass":     time.Unix(an.worker.completedAt.Load(), 0).UTC(),
		"worker_phase":            an.worker.phase.Load(),
		"worker_phase_since":      time.Unix(an.worker.phaseAt.Load(), 0).UTC(),
		"budget_deferrals":        an.worker.deferred.Load(),
		"unknown_outcomes":        an.worker.unknown.Load(),
		"unknown_kinds_selected":  an.worker.unknownKinds.Load(),
		"finalization_failures":   an.worker.finalizeFailures.Load(),
		"finalization_code":       an.worker.finalizeCode.Load(),
		"backfilling":             an.backfilling.Load(),
		"trgm_index":              trgm,
	}, nil
}

// ---- mirrors ----

// mirror copies a source table into the analytics DB with the same columns (picked up from the
// catalog, so new columns follow automatically) and upserts by key.
type mirror struct {
	src, dst *sql.DB
	srcTable string // schema-qualified
	dstTable string
	key      string
	cols     []string
}

func ensureMirror(ctx context.Context, src, dst *sql.DB, srcSchema, srcName, dstTable, key string, indexes []string) (*mirror, error) {
	cctx, cancel := context.WithTimeout(ctx, ddlCheckTimeout)
	defer cancel()
	rows, err := src.QueryContext(cctx, `SELECT a.attname, format_type(a.atttypid, a.atttypmod)
		FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum`,
		srcSchema, srcName)
	if err != nil {
		return nil, err
	}
	type col struct{ name, typ string }
	var cols []col
	for rows.Next() {
		var c col
		if err = rows.Scan(&c.name, &c.typ); err != nil {
			_ = rows.Close()
			return nil, err
		}
		cols = append(cols, c)
	}
	if err = closeRows(rows); err != nil {
		return nil, err
	}
	m := &mirror{src: src, dst: dst, srcTable: srcSchema + "." + srcName, dstTable: dstTable, key: key}
	var keyType string
	for _, c := range cols {
		m.cols = append(m.cols, c.name)
		if c.name == key {
			keyType = c.typ
		}
	}
	if keyType == "" {
		return nil, fmt.Errorf("mirror %s: no column %s", m.srcTable, key)
	}
	stmts := []string{`CREATE TABLE IF NOT EXISTS ` + dstTable + ` (` + quoteIdent(key) + ` ` + keyType + ` PRIMARY KEY)`}
	for _, c := range cols {
		if c.name == key {
			continue
		}
		stmts = append(stmts, `ALTER TABLE `+dstTable+` ADD COLUMN IF NOT EXISTS `+quoteIdent(c.name)+` `+c.typ)
	}
	for _, ix := range indexes {
		name := dstTable + "_" + strings.NewReplacer(", ", "_", " ", "_").Replace(ix) + "_idx"
		stmts = append(stmts, `CREATE INDEX IF NOT EXISTS `+name+` ON `+dstTable+` (`+ix+`)`)
	}
	if err = execDDLAll(ctx, dst, stmts); err != nil {
		return nil, err
	}
	return m, nil
}

// copy upserts the source rows matching where. Returns how many rows were copied.
func (m *mirror) copy(ctx context.Context, where string, args ...any) (int, error) {
	quoted := make([]string, len(m.cols))
	for i, c := range m.cols {
		quoted[i] = quoteIdent(c)
	}
	rows, err := m.src.QueryContext(ctx, `SELECT `+strings.Join(quoted, ", ")+` FROM `+m.srcTable+` WHERE `+where, args...)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	set := make([]string, 0, len(m.cols))
	for _, c := range m.cols {
		if c != m.key {
			set = append(set, quoteIdent(c)+" = EXCLUDED."+quoteIdent(c))
		}
	}
	conflict := ` ON CONFLICT (` + quoteIdent(m.key) + `) DO UPDATE SET ` + strings.Join(set, ", ")
	var batch [][]any
	total := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if errI := insertRows(ctx, m.dst, m.dstTable, quoted, batch, conflict); errI != nil {
			return errI
		}
		total += len(batch)
		batch = batch[:0]
		return nil
	}
	for rows.Next() {
		vals := make([]any, len(m.cols))
		ptrs := make([]any, len(m.cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err = rows.Scan(ptrs...); err != nil {
			return total, err
		}
		for i, v := range vals {
			if s, ok := v.(string); ok {
				vals[i] = cleanText(s)
			}
		}
		batch = append(batch, vals)
		if len(batch) >= 500 {
			if err = flush(); err != nil {
				return total, err
			}
		}
	}
	if err = rows.Err(); err != nil {
		return total, err
	}
	return total, flush()
}

// insertRows inserts rows in multi-row statements under Postgres' parameter limit.
func insertRows(ctx context.Context, ex interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, table string, cols []string, rows [][]any, suffix string) error {
	if len(rows) == 0 {
		return nil
	}
	per := insertParamLimit / len(cols)
	for start := 0; start < len(rows); start += per {
		end := min(start+per, len(rows))
		var b strings.Builder
		b.WriteString("INSERT INTO " + table + " (" + strings.Join(cols, ", ") + ") VALUES ")
		args := make([]any, 0, (end-start)*len(cols))
		for i, r := range rows[start:end] {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteByte('(')
			for j := range cols {
				if j > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "$%d", len(args)+1)
				args = append(args, r[j])
			}
			b.WriteByte(')')
		}
		b.WriteString(suffix)
		if _, err := ex.ExecContext(ctx, b.String(), args...); err != nil {
			return err
		}
	}
	return nil
}

// ---- helpers ----

// closeRows reports an iteration error (a stream cut short) before closing: a partial read must
// never pass for a complete one.
func closeRows(r *sql.Rows) error {
	if err := r.Err(); err != nil {
		_ = r.Close()
		return err
	}
	return r.Close()
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

func digestOf(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

func timeKey(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func nullTimePtr(t sql.NullTime) *time.Time {
	if !t.Valid {
		return nil
	}
	v := t.Time.UTC()
	return &v
}

// cleanText and cleanJSON make values storable in Postgres TEXT and JSONB (pgtext).
func cleanText(s string) string { return pgtext.Text(s) }

func cleanJSON(raw []byte) []byte { return pgtext.JSON(raw) }

func nullableJSON(raw []byte) any {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	return string(cleanJSON(raw))
}

func jsonOrEmpty(raw []byte) string {
	if len(raw) == 0 {
		return "{}"
	}
	return string(cleanJSON(raw))
}

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}
