package archive

// Views over the analytics copy of tmx.requests (tokenmaxx fork): which session a usage row
// belongs to, its list-price cost (stored on the row by the request log, see
// requestlog/prices.go), and per-session totals. Recreated on start so they follow the code.

import (
	"database/sql"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

var analyticsViewsSQL = []string{
	`DROP VIEW IF EXISTS session_usage, request_costs CASCADE`, // dependents are recreated after
	// request_sessions was a plain view, then a materialized view, before it became a table.
	`DO $$ BEGIN
		IF EXISTS (SELECT 1 FROM pg_class WHERE relname = 'request_sessions' AND relkind = 'v') THEN
			DROP VIEW request_sessions CASCADE;
		END IF;
		IF EXISTS (SELECT 1 FROM pg_class WHERE relname = 'request_sessions' AND relkind = 'm') THEN
			DROP MATERIALIZED VIEW request_sessions CASCADE;
		END IF;
	END $$`,
	`DROP VIEW IF EXISTS request_links`,
	`DROP TABLE IF EXISTS model_prices`, // v2's own price table; costs are now stored per row
	// Which extracted session (and message) a usage row belongs to. Imported rows: import_ref
	// "<harness>:<session>#<message>". Proxied rows: the captured exchange (trace_id), else the
	// client session id. canonical_session_id prefers the imported transcript over its proxied twin.
	// request_links computes it; request_sessions keeps it (computing the link per row is most of
	// the cost of session_usage / thread_usage). The worker updates request_sessions for the usage
	// rows, sessions and exchanges each step changed (refreshLinks), and in full, in keyset batches
	// of linkFullBatch request ids, at start.
	`CREATE TABLE IF NOT EXISTS request_sessions (
		request_id           BIGINT PRIMARY KEY,
		session_id           TEXT,
		canonical_session_id TEXT,
		message_seq          INTEGER,
		via                  TEXT
	)`,
	`CREATE INDEX IF NOT EXISTS request_sessions_canonical_idx ON request_sessions (canonical_session_id)`,
	`CREATE INDEX IF NOT EXISTS request_sessions_session_idx ON request_sessions (session_id)`,
	`CREATE INDEX IF NOT EXISTS requests_import_session_idx ON requests (split_part(import_ref, '#', 1)) WHERE import_ref <> ''`,
	`CREATE VIEW request_links AS
	SELECT r.id AS request_id, x.id AS session_id, COALESCE(s.shadowed_by, x.id) AS canonical_session_id,
		m.seq AS message_seq, x.via
	FROM requests r
	LEFT JOIN LATERAL (
		SELECT c.id, c.via FROM (
			SELECT s.id, 'import_ref' AS via, 1 AS p FROM sessions s
				WHERE r.import_ref <> '' AND s.id = split_part(r.import_ref, '#', 1)
			UNION ALL
			SELECT s.id, 'trace_id', 2 FROM exchanges e JOIN sessions s ON s.id = 'proxy:' ||
				CASE WHEN e.client_session_id <> '' THEN e.client_session_id ELSE e.session_id END
				WHERE r.trace_id <> '' AND e.trace_id = r.trace_id
			UNION ALL
			SELECT s.id, 'session_id', 3 FROM sessions s WHERE r.session_id <> '' AND s.id = 'proxy:' || r.session_id
			UNION ALL
			SELECT s.id, 'session_id', 3 FROM sessions s WHERE r.session_id <> '' AND s.alt_ids @> ARRAY[r.session_id]
			UNION ALL
			SELECT s.id, 'external_id', 4 FROM sessions s
				WHERE r.session_id <> '' AND s.kind = 'imported' AND s.external_id = r.session_id
		) c ORDER BY c.p LIMIT 1
	) x ON true
	LEFT JOIN sessions s ON s.id = x.id
		LEFT JOIN messages m ON r.import_ref <> '' AND m.session_id = x.id
		AND m.external_id = split_part(r.import_ref, '#', 2)`,
	// List-price cost per usage row, as stored on the row when its tokens were written
	// (tmx.requests cost_* columns; NULL = unpriced or not priced yet).
	`CREATE VIEW request_costs AS
		SELECT r.id AS request_id, r.ts, r.source, r.harness, r.machine, r.provider, r.model, r.shadowed,
		r.auth_id, r.auth_label, r.auth_type, r.billing,
		r.priced_as, r.price_source, r.priced_at, r.speed, r.service_tier,
		r.uncached_input, r.cache_read, r.cache_write, r.cache_write_1h, r.output_tokens,
		r.cost_input, r.cost_cache_read, r.cost_cache_write, r.cost_output, r.cost_usd
	FROM requests r`,
	// Tokens and list-price cost per session (canonical: an imported transcript absorbs its
	// proxied twin). Rows of shadowed (double-counted) proxy usage are left out.
	`CREATE VIEW session_usage AS
	SELECT rs.canonical_session_id AS session_id, count(*) AS requests,
		min(c.ts) AS first_request, max(c.ts) AS last_request,
		sum(COALESCE(c.uncached_input, 0) + COALESCE(c.cache_read, 0) + COALESCE(c.cache_write, 0)) AS prompt_tokens,
		sum(COALESCE(c.cache_read, 0)) AS cache_read_tokens, sum(COALESCE(c.output_tokens, 0)) AS output_tokens,
		sum(c.cost_usd) AS cost_usd, count(*) FILTER (WHERE c.cost_usd IS NULL) AS unpriced_requests
	FROM request_sessions rs JOIN request_costs c ON c.request_id = rs.request_id
	WHERE rs.canonical_session_id IS NOT NULL AND NOT COALESCE(c.shadowed, false)
	GROUP BY rs.canonical_session_id`,
}

// linkDirty is what changed since request_sessions was last brought up to date (run loop only).
type linkDirty struct {
	full     bool // a full pass is due or running: at start, after a bulk reconcile, or when too much changed
	requests map[int64]bool
	sessions map[string]bool // analytics session ids (imported "<harness>:<id>", "proxy:<key>")
	traces   map[string]bool
	// The full pass walks request ids in keyset batches (refreshLinkBatch). cursor is the last id
	// it wrote (kept in state under linkCursorKey); stop is the cursor when the pass began, and
	// wrapped is set once it passed the highest id, so the pass ends when it wraps back to stop.
	cursor, stop    int64
	wrapped, loaded bool // loaded: cursor read from state since start
}

// maxLinkDirty: past this many changed refs a full rebuild is cheaper than looking them up.
const maxLinkDirty = 20000

// linkCursorKey is the state key of the full pass's cursor.
const linkCursorKey = "links_full_cursor"

func (d *linkDirty) size() int { return len(d.requests) + len(d.sessions) + len(d.traces) }

// reset drops the changed refs and any full pass; the pass's cursor stays.
func (d *linkDirty) reset() {
	d.full = false
	d.clearRefs()
}

func (d *linkDirty) clearRefs() {
	d.requests, d.sessions, d.traces = map[int64]bool{}, map[string]bool{}, map[string]bool{}
}

// startFull begins a full pass at the cursor. A pass already running begins again from where it
// is, so every id is still visited after this call: the batches it already wrote may predate the
// change that called for it.
func (d *linkDirty) startFull() { d.full, d.stop, d.wrapped = true, d.cursor, false }

// markLinks records refs whose request_sessions rows may have changed.
func (an *analytics) markLinks(kind, ref string) {
	d := &an.links
	if d.requests == nil {
		d.reset()
		d.startFull()
	}
	switch kind {
	case "request":
		if id, err := strconv.ParseInt(ref, 10, 64); err == nil {
			d.requests[id] = true
		}
	case "session":
		d.sessions[ref] = true
	case "proxy":
		d.sessions["proxy:"+ref] = true
	case "exchange":
		d.traces[ref] = true
	case "requests_truncate":
		d.startFull()
	}
	if d.size() > maxLinkDirty {
		// The new pass visits every row after now, so the refs it replaces can go: a long pass
		// must not let them grow without bound.
		d.startFull()
		d.clearRefs()
	}
}

// linkUpsert writes request_links rows for the requests in ids (a subquery yielding request
// ids), touching only rows whose link changed, and drops rows of requests that are gone.
func linkUpsert(ids string) string {
	return `WITH ids AS (` + ids + `),
	fresh AS (SELECT l.* FROM request_links l WHERE l.request_id IN (SELECT id FROM ids)),
	up AS (INSERT INTO request_sessions SELECT * FROM fresh
		ON CONFLICT (request_id) DO UPDATE SET session_id = EXCLUDED.session_id,
			canonical_session_id = EXCLUDED.canonical_session_id, message_seq = EXCLUDED.message_seq, via = EXCLUDED.via
		WHERE (request_sessions.session_id, request_sessions.canonical_session_id, request_sessions.message_seq,
			request_sessions.via) IS DISTINCT FROM (EXCLUDED.session_id, EXCLUDED.canonical_session_id,
			EXCLUDED.message_seq, EXCLUDED.via)
		RETURNING 1)
	DELETE FROM request_sessions rs WHERE rs.request_id IN (SELECT id FROM ids)
		AND NOT EXISTS (SELECT 1 FROM fresh f WHERE f.request_id = rs.request_id)`
}

// linkAffected: the requests whose link a changed session ($1), usage row ($2) or exchange ($3)
// can move — rows linked to it now (or to its shadowed twin), and rows that may link to it next
// by import_ref, client session id (its own, an alias, or an imported external id) or trace.
const linkAffected = `WITH ds AS (SELECT unnest($1::text[]) AS id),
	keys AS (
		SELECT substr(id, 7) AS k FROM ds WHERE id LIKE 'proxy:%'
		UNION SELECT unnest(s.alt_ids) FROM sessions s JOIN ds ON ds.id = s.id
		UNION SELECT s.external_id FROM sessions s JOIN ds ON ds.id = s.id WHERE s.kind = 'imported'
	),
	traces AS (
		SELECT unnest($3::text[]) AS t
		UNION SELECT e.trace_id FROM exchanges e JOIN keys ON keys.k = e.client_session_id
		UNION SELECT e.trace_id FROM exchanges e JOIN keys ON keys.k = e.session_id
	)
	SELECT rs.request_id AS id FROM request_sessions rs WHERE rs.session_id IN (SELECT id FROM ds)
	UNION SELECT rs.request_id FROM request_sessions rs WHERE rs.canonical_session_id IN (SELECT id FROM ds)
	UNION SELECT rs.request_id FROM request_sessions rs JOIN sessions s ON s.id = rs.session_id
		WHERE s.shadowed_by IN (SELECT id FROM ds)
	UNION SELECT r.id FROM requests r WHERE r.import_ref <> '' AND split_part(r.import_ref, '#', 1) IN (SELECT id FROM ds)
	UNION SELECT r.id FROM requests r WHERE r.session_id <> '' AND r.session_id IN (SELECT k FROM keys)
	UNION SELECT r.id FROM requests r WHERE r.trace_id <> '' AND r.trace_id IN (SELECT t FROM traces)
	UNION SELECT unnest($2::bigint[])`

// refreshLinks brings request_sessions up to date: the rows the last steps' changes can move, and
// while a full pass runs (force, at start, after a bulk reconcile) one batch of at most
// linkFullBatch request ids, so no single call holds the worker for the whole table. Only changed
// rows are written, so readers never see it empty and a quiet step costs nothing.
//
// Rows a pass already walked stay current through the changed refs, applied on every call before
// the batch: a new or updated usage row is journaled and marked when its raw copy is
// acknowledged, and a changed session or exchange marks the rows it can move (linkAffected).
// Changes those refs cannot describe (a bulk reconcile, too many refs, refs lost to a restart)
// start a new pass from the cursor, which visits every id once more (startFull).
func (an *analytics) refreshLinks(force bool) {
	if an.reqMirror == nil {
		return
	}
	d := &an.links
	if d.requests == nil {
		d.reset()
		d.startFull()
	}
	if !d.loaded {
		// A restart lost the refs in RAM, so a whole pass is due; it starts at the saved cursor,
		// so ids the interrupted pass never reached go first, and wraps round to it.
		cursor, err := an.stateInt(an.ctx, linkCursorKey)
		if err != nil {
			an.setErr(fmt.Errorf("read request_sessions cursor: %w", err))
			return
		}
		d.cursor, d.loaded = cursor, true
		d.startFull()
	}
	if force {
		d.startFull()
	}
	if !d.full && d.size() == 0 {
		return
	}
	start := time.Now()
	// Capture can be extracted before the request log is flushed. Retry attribution after
	// request rows arrive, and at startup for sessions extracted by earlier versions.
	if err := an.refreshProxyAttribution(); err != nil {
		an.setErr(fmt.Errorf("refresh proxy attribution: %w", err))
		return // keep the dirty refs so the next refresh retries
	}
	if d.size() > 0 {
		if err := an.updateLinks(d); err != nil {
			an.setErr(fmt.Errorf("refresh request_sessions: %w", err))
			return // kept: the next refresh retries
		}
		d.clearRefs()
	}
	if !d.full {
		log.Debugf("tmx analytics: request_sessions updated in %s", time.Since(start).Round(time.Millisecond))
		return
	}
	n, err := an.refreshLinkBatch(d)
	if err != nil {
		an.setErr(fmt.Errorf("refresh request_sessions batch: %w", err))
		return // the cursor is unchanged: the next refresh retries this batch
	}
	log.Debugf("tmx analytics: request_sessions full batch of %d ids to %d (done=%v) in %s", n, d.cursor, !d.full,
		time.Since(start).Round(time.Millisecond))
}

// linkBatchIDs lists the next full-pass batch: up to $3 ids in ($1, $2] from requests and
// request_sessions (so rows of deleted requests are dropped). Each side is a bounded walk of its
// primary key; the smallest $3 of their union are within the smallest $3 of each.
const linkBatchIDs = `SELECT id FROM (
	(SELECT id FROM requests WHERE id > $1 AND id <= $2 ORDER BY id LIMIT $3)
	UNION
	(SELECT request_id FROM request_sessions WHERE request_id > $1 AND request_id <= $2 ORDER BY request_id LIMIT $3)
) u ORDER BY id LIMIT $3`

// refreshLinkBatch writes one batch of the full pass, at most linkFullBatch ids, and moves its
// cursor, saved in the same commit. The ids are looked up first and passed as a literal array, as
// in updateLinks. A short segment reached the top, and the pass wraps to id 0 and goes on with
// what is left of the batch; once wrapped, a short segment reached the pass's start: it ends.
func (an *analytics) refreshLinkBatch(d *linkDirty) (int, error) {
	tx, err := an.db.BeginTx(an.ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(an.ctx, `SET LOCAL plan_cache_mode = force_custom_plan`); err != nil {
		return 0, err
	}
	cursor, wrapped, full := d.cursor, d.wrapped, true
	var ids []int64
	for full && len(ids) < linkFullBatch {
		upper := int64(math.MaxInt64)
		if wrapped {
			upper = d.stop
		}
		limit := linkFullBatch - len(ids)
		segment, err := scanLinkIDs(tx.QueryContext(an.ctx, linkBatchIDs, cursor, upper, int64(limit)))
		if err != nil {
			return 0, err
		}
		ids = append(ids, segment...)
		if len(segment) > 0 {
			cursor = segment[len(segment)-1]
		}
		if len(segment) == limit {
			break // a full batch: more may follow
		}
		switch {
		case wrapped:
			cursor, wrapped, full = d.stop, false, false
		case d.stop > 0:
			cursor, wrapped = 0, true
		default:
			full = false // began at 0: the top is the end
		}
	}
	if len(ids) > 0 {
		if _, err = tx.ExecContext(an.ctx, linkUpsert(`SELECT unnest($1::bigint[]) AS id`), pgInt64Array(ids)); err != nil {
			return 0, err
		}
	}
	if _, err = tx.ExecContext(an.ctx, `INSERT INTO state (key, value) VALUES ($1, $2)
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, linkCursorKey, strconv.FormatInt(cursor, 10)); err != nil {
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	d.cursor, d.wrapped, d.full = cursor, wrapped, full
	return len(ids), nil
}

func scanLinkIDs(rows *sql.Rows, err error) ([]int64, error) {
	if err != nil {
		return nil, err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, closeRows(rows)
}

// Only fill missing labels, using the exact captured trace. Retries may produce several
// request rows: conflicting labels remain unknown rather than guessing a harness or machine.
func (an *analytics) refreshProxyAttribution() error {
	_, err := an.db.ExecContext(an.ctx, `WITH labels AS (
		SELECT s.id, r.harness, r.machine FROM sessions s
		CROSS JOIN LATERAL (
			SELECT CASE WHEN count(DISTINCT NULLIF(r.harness, '')) = 1 THEN min(NULLIF(r.harness, '')) END AS harness,
				CASE WHEN count(DISTINCT NULLIF(r.machine, '')) = 1 THEN min(NULLIF(r.machine, '')) END AS machine
			FROM requests r WHERE r.trace_id = s.trace_id AND r.trace_id <> ''
		) r
		WHERE s.kind = 'proxy' AND s.trace_id <> '' AND (s.harness = '' OR s.machine = '')
	)
	UPDATE sessions s SET harness = COALESCE(NULLIF(s.harness, ''), l.harness, ''),
		machine = COALESCE(NULLIF(s.machine, ''), l.machine, '')
	FROM labels l WHERE s.id = l.id
		AND ((s.harness = '' AND l.harness IS NOT NULL) OR (s.machine = '' AND l.machine IS NOT NULL))`)
	return err
}

// updateLinks rewrites the links the changes in d can move. The affected requests are looked up
// first and passed as a literal array: inside one statement the planner can't tell a few thousand
// rows from every row, and read all of messages for a merge join (~2.5 s instead of ~0.1 s).
// Custom plans throughout: a cached generic plan has the same blind spot.
func (an *analytics) updateLinks(d *linkDirty) error {
	tx, err := an.db.BeginTx(an.ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(an.ctx, `SET LOCAL plan_cache_mode = force_custom_plan`); err != nil {
		return err
	}
	reqs := make([]string, 0, len(d.requests))
	for id := range d.requests {
		reqs = append(reqs, strconv.FormatInt(id, 10))
	}
	rows, err := tx.QueryContext(an.ctx, linkAffected, pgArray(mapKeys(d.sessions)), "{"+strings.Join(reqs, ",")+"}",
		pgArray(mapKeys(d.traces)))
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			_ = rows.Close()
			return err
		}
		ids = append(ids, strconv.FormatInt(id, 10))
	}
	if err = closeRows(rows); err != nil {
		return err
	}
	if len(ids) == 0 {
		return tx.Commit()
	}
	if _, err = tx.ExecContext(an.ctx, linkUpsert(`SELECT unnest($1::bigint[]) AS id`), "{"+strings.Join(ids, ",")+"}"); err != nil {
		return err
	}
	return tx.Commit()
}

func mapKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
