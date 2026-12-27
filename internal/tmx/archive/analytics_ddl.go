package archive

// Lock-safe schema setup for analytics (tokenmaxx fork, FLT-1216 F0). Every DDL statement the
// analytics open runs goes through here: the catalog is checked first, so a boot against an
// up-to-date database runs no DDL at all, and a statement that is still needed runs in its own
// short transaction with a lock timeout, so one long reader or writer on a table makes the open
// fail fast (and retry) instead of queueing behind it while holding up everyone else.
//
// Only when and how statements are applied changes here, never what they create: each check
// answers "would this statement change anything?" the way Postgres itself would decide it (IF NOT
// EXISTS name lookups, the definition CREATE OR REPLACE would write). A statement without a check
// still runs, under the same lock timeout.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/MoeForge/moego/regexp"
	log "github.com/sirupsen/logrus"
)

const (
	// ddlLockTimeout bounds every lock wait of a schema statement.
	ddlLockTimeout = "2s"
	// ddlStmtTimeout bounds one schema statement (an index over a filled table can take a while).
	ddlStmtTimeout = 2 * time.Minute
	// ddlCheckTimeout bounds one catalog check.
	ddlCheckTimeout = 15 * time.Second
	// ddlGroupTimeout bounds a group transaction (the views and their tables).
	ddlGroupTimeout = 5 * time.Minute
)

// ddlQuerier is *sql.DB, *sql.Conn or *sql.Tx.
type ddlQuerier interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// ddlStepError names the open step that failed; status and logs show only the step, class and
// SQLSTATE (safeOpenError), never the wrapped error's text.
type ddlStepError struct {
	step string
	err  error
}

func (e *ddlStepError) Error() string { return e.step + ": " + e.err.Error() }
func (e *ddlStepError) Unwrap() error { return e.err }

func stepErr(step string, err error) error {
	if err == nil {
		return nil
	}
	var se *ddlStepError
	if errors.As(err, &se) {
		return err
	}
	return &ddlStepError{step: step, err: err}
}

// openStep returns the step an open error names ("" when none).
func openStep(err error) string {
	var se *ddlStepError
	if errors.As(err, &se) {
		return se.step
	}
	return ""
}

// ddlLabel is a short, single-line name for a statement (logs, errors).
func ddlLabel(stmt string) string {
	s := strings.Join(strings.Fields(stmt), " ")
	if len(s) > 80 {
		s = s[:80] + "…"
	}
	return s
}

const (
	ddlIdent  = `[a-z_][a-z0-9_]*`
	ddlQIdent = `(?:` + ddlIdent + `\.)?` + ddlIdent
	ddlNames  = ddlQIdent + `(?:, ` + ddlQIdent + `)*`
	ddlCol    = `"(?:[^"]|"")+"|` + ddlIdent
	ddlPrivs  = `[A-Z]+(?:, [A-Z]+)*`
)

var (
	reDDLExtension = regexp.MustCompile(`^CREATE EXTENSION IF NOT EXISTS (` + ddlIdent + `)$`)
	reDDLSchema    = regexp.MustCompile(`^CREATE SCHEMA IF NOT EXISTS (` + ddlIdent + `)$`)
	reDDLTable     = regexp.MustCompile(`^CREATE TABLE IF NOT EXISTS (` + ddlQIdent + `) \(`)
	reDDLAddColumn = regexp.MustCompile(`^ALTER TABLE (` + ddlQIdent + `) ADD COLUMN IF NOT EXISTS (` + ddlCol + `) `)
	reDDLIndex     = regexp.MustCompile(`^CREATE (?:UNIQUE )?INDEX IF NOT EXISTS (` + ddlIdent + `) ON (` + ddlQIdent + `)[ (]`)
	reDDLDrop      = regexp.MustCompile(`^DROP (?:INDEX|VIEW|TABLE) IF EXISTS (` + ddlNames + `)(?: CASCADE)?$`)
	reDDLView      = regexp.MustCompile(`^CREATE (?:OR REPLACE )?VIEW (` + ddlQIdent + `) AS `)
	reDDLDropView  = regexp.MustCompile(`^DROP (?:VIEW|TABLE) IF EXISTS (` + ddlNames + `)(?: CASCADE)?$`)
	reDDLFunction  = regexp.MustCompile(`(?s)^\s*CREATE OR REPLACE FUNCTION (` + ddlQIdent + `)\(\)\s+RETURNS\s+(` + ddlIdent +
		`)\s+LANGUAGE\s+(` + ddlIdent + `)\s+AS \$\$(.*)\$\$\s*$`)
	reDDLTrigger = regexp.MustCompile(`^CREATE OR REPLACE TRIGGER (` + ddlIdent + `) (BEFORE|AFTER) ([A-Z]+(?: OR [A-Z]+)*) ON (` +
		ddlQIdent + `)(?: REFERENCING (NEW|OLD) TABLE AS (` + ddlIdent + `))? FOR EACH (ROW|STATEMENT) EXECUTE FUNCTION (` +
		ddlQIdent + `)\(\)$`)
	reDDLGrantDatabase = regexp.MustCompile(`^GRANT CONNECT ON DATABASE ("(?:[^"]|"")+"|` + ddlIdent + `) TO (` + ddlIdent + `)$`)
	reDDLGrantSchema   = regexp.MustCompile(`^GRANT (` + ddlPrivs + `) ON SCHEMA (` + ddlIdent + `) TO (` + ddlIdent + `)$`)
	reDDLGrantAll      = regexp.MustCompile(`^GRANT (` + ddlPrivs + `) ON ALL (TABLES|SEQUENCES) IN SCHEMA (` + ddlIdent + `) TO (` + ddlIdent + `)$`)
	reDDLDefaultPrivs  = regexp.MustCompile(`^ALTER DEFAULT PRIVILEGES IN SCHEMA (` + ddlIdent + `) GRANT (` + ddlPrivs +
		`) ON (TABLES|SEQUENCES) TO (` + ddlIdent + `)$`)
	reDDLRoleConnLimit = regexp.MustCompile(`^ALTER ROLE (` + ddlIdent + `) CONNECTION LIMIT (-?[0-9]+)$`)
	reDDLRoleSet       = regexp.MustCompile(`^ALTER ROLE (` + ddlIdent + `) SET (` + ddlIdent + `) = '([^']*)'$`)
)

// ddlCustomChecks are checks for statements no pattern covers, keyed by the exact statement.
// Each query returns true when the statement would change nothing.
var ddlCustomChecks = map[string]string{
	requestSessionsLegacySQL: `SELECT NOT EXISTS (SELECT 1 FROM pg_class WHERE relname = 'request_sessions' AND relkind IN ('v', 'm'))`,
}

// splitQualified splits "schema.name" ("" schema when unqualified).
func splitQualified(name string) (string, string) {
	if i := strings.IndexByte(name, '.'); i >= 0 {
		return name[:i], name[i+1:]
	}
	return "", name
}

func unquoteIdent(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return s
}

func splitList(s string) []string {
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

// triggerType is pg_trigger.tgtype for a trigger definition.
func triggerType(timing, events, level string) int {
	t := 0
	if level == "ROW" {
		t |= 1
	}
	if timing == "BEFORE" {
		t |= 2
	}
	for _, ev := range strings.Split(events, " OR ") {
		switch ev {
		case "INSERT":
			t |= 4
		case "DELETE":
			t |= 8
		case "UPDATE":
			t |= 16
		case "TRUNCATE":
			t |= 32
		default:
			return -1
		}
	}
	return t
}

const ddlRoleOID = `(SELECT oid FROM pg_roles WHERE rolname = $%d)`

// ddlCheck returns a query (and its arguments) answering whether stmt would change nothing.
// ok is false for statements without a check.
func ddlCheck(stmt string) (query string, args []any, ok bool) {
	if q, found := ddlCustomChecks[stmt]; found {
		return q, nil, true
	}
	if m := reDDLFunction.FindStringSubmatch(stmt); m != nil {
		// What CREATE OR REPLACE would write: the body as given and every attribute at its default.
		return `SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang
			WHERE p.oid = to_regprocedure($1) AND p.prorettype = to_regtype($2) AND l.lanname = $3 AND p.prosrc = $4
				AND p.prokind = 'f' AND NOT p.proretset AND p.provolatile = 'v' AND NOT p.proisstrict
				AND NOT p.prosecdef AND NOT p.proleakproof AND p.proconfig IS NULL AND p.proparallel = 'u')`,
			[]any{m[1] + "()", m[2], m[3], m[4]}, true
	}
	n := strings.Join(strings.Fields(stmt), " ")
	if m := reDDLExtension.FindStringSubmatch(n); m != nil {
		return `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = $1)`, []any{m[1]}, true
	}
	if m := reDDLSchema.FindStringSubmatch(n); m != nil {
		return `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`, []any{m[1]}, true
	}
	if m := reDDLTable.FindStringSubmatch(n); m != nil {
		// IF NOT EXISTS skips when any relation of that name is in the schema it would create in.
		sch, name := splitQualified(m[1])
		return `SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $2
			AND relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = CASE WHEN $1 = '' THEN current_schema() ELSE $1 END))`,
			[]any{sch, name}, true
	}
	if m := reDDLAddColumn.FindStringSubmatch(n); m != nil {
		return `SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1) AND attname = $2
			AND attnum > 0 AND NOT attisdropped)`, []any{m[1], unquoteIdent(m[2])}, true
	}
	if m := reDDLIndex.FindStringSubmatch(n); m != nil {
		// An index goes in its table's schema; IF NOT EXISTS skips on any relation of that name there.
		return `SELECT EXISTS (SELECT 1 FROM pg_class i WHERE i.relname = $1
			AND i.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = to_regclass($2)))`, []any{m[1], m[2]}, true
	}
	if m := reDDLDrop.FindStringSubmatch(n); m != nil {
		return `SELECT NOT EXISTS (SELECT 1 FROM unnest($1::text[]) n WHERE to_regclass(n) IS NOT NULL)`,
			[]any{pgArray(splitList(m[1]))}, true
	}
	if m := reDDLTrigger.FindStringSubmatch(n); m != nil {
		tgType := triggerType(m[2], m[3], m[7])
		if tgType < 0 {
			return "", nil, false
		}
		var newTable, oldTable string
		switch m[5] {
		case "NEW":
			newTable = m[6]
		case "OLD":
			oldTable = m[6]
		}
		return `SELECT EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = to_regclass($1) AND t.tgname = $2
			AND t.tgfoid = to_regprocedure($3) AND t.tgtype = $4 AND t.tgenabled = 'O' AND NOT t.tgisinternal
			AND t.tgnargs = 0 AND t.tgqual IS NULL AND t.tgattr::text = '' AND t.tgconstraint = 0
			AND COALESCE(t.tgnewtable::text, '') = $5 AND COALESCE(t.tgoldtable::text, '') = $6)`,
			[]any{m[4], m[1], m[8] + "()", tgType, newTable, oldTable}, true
	}
	if m := reDDLGrantDatabase.FindStringSubmatch(n); m != nil {
		return `SELECT EXISTS (SELECT 1 FROM pg_database d, aclexplode(d.datacl) a WHERE d.datname = $1
			AND a.grantee = ` + fmt.Sprintf(ddlRoleOID, 2) + ` AND a.privilege_type = 'CONNECT')`,
			[]any{unquoteIdent(m[1]), m[2]}, true
	}
	if m := reDDLGrantSchema.FindStringSubmatch(n); m != nil {
		return `SELECT NOT EXISTS (SELECT 1 FROM unnest($3::text[]) p WHERE NOT EXISTS (
			SELECT 1 FROM pg_namespace s, aclexplode(s.nspacl) a WHERE s.nspname = $1
				AND a.grantee = ` + fmt.Sprintf(ddlRoleOID, 2) + ` AND a.privilege_type = p))`,
			[]any{m[2], m[3], pgArray(splitList(m[1]))}, true
	}
	if m := reDDLGrantAll.FindStringSubmatch(n); m != nil {
		// GRANT ... ON ALL TABLES covers tables, views, materialized views, foreign and
		// partitioned tables; only relations whose owner we act for can be granted.
		kinds := `'r', 'v', 'm', 'f', 'p'`
		if m[2] == "SEQUENCES" {
			kinds = `'S'`
		}
		return `SELECT ` + fmt.Sprintf(ddlRoleOID, 2) + ` IS NOT NULL
			AND EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)
			AND NOT EXISTS (SELECT 1 FROM pg_class c CROSS JOIN unnest($3::text[]) p
				WHERE c.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = $1) AND c.relkind IN (` + kinds + `)
					AND pg_has_role(c.relowner, 'USAGE')
					AND NOT EXISTS (SELECT 1 FROM aclexplode(c.relacl) a
						WHERE a.grantee = ` + fmt.Sprintf(ddlRoleOID, 2) + ` AND a.privilege_type = p))`,
			[]any{m[3], m[4], pgArray(splitList(m[1]))}, true
	}
	if m := reDDLDefaultPrivs.FindStringSubmatch(n); m != nil {
		objType := "r"
		if m[3] == "SEQUENCES" {
			objType = "S"
		}
		return `SELECT ` + fmt.Sprintf(ddlRoleOID, 2) + ` IS NOT NULL AND NOT EXISTS (SELECT 1 FROM unnest($3::text[]) p WHERE NOT EXISTS (
			SELECT 1 FROM pg_default_acl d, aclexplode(d.defaclacl) a
			WHERE d.defaclrole = (SELECT oid FROM pg_roles WHERE rolname = current_user)
				AND d.defaclnamespace = (SELECT oid FROM pg_namespace WHERE nspname = $1) AND d.defaclobjtype = $4
				AND a.grantee = ` + fmt.Sprintf(ddlRoleOID, 2) + ` AND a.privilege_type = p))`,
			[]any{m[1], m[4], pgArray(splitList(m[2])), objType}, true
	}
	if m := reDDLRoleConnLimit.FindStringSubmatch(n); m != nil {
		return `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1 AND rolconnlimit = $2::int)`, []any{m[1], m[2]}, true
	}
	if m := reDDLRoleSet.FindStringSubmatch(n); m != nil {
		return `SELECT EXISTS (SELECT 1 FROM pg_db_role_setting s WHERE s.setdatabase = 0
			AND s.setrole = ` + fmt.Sprintf(ddlRoleOID, 1) + ` AND $2 = ANY (s.setconfig))`, []any{m[1], m[2] + "=" + m[3]}, true
	}
	return "", nil, false
}

// ddlApplied reports whether stmt would change nothing; statements without a check report false.
func ddlApplied(ctx context.Context, q ddlQuerier, stmt string) (bool, error) {
	query, args, ok := ddlCheck(stmt)
	if !ok {
		log.Debugf("tmx analytics: no catalog check for %q; it runs", ddlLabel(stmt))
		return false, nil
	}
	cctx, cancel := context.WithTimeout(ctx, ddlCheckTimeout)
	defer cancel()
	var applied bool
	if err := q.QueryRowContext(cctx, query, args...).Scan(&applied); err != nil {
		return false, fmt.Errorf("check %q: %w", ddlLabel(stmt), err)
	}
	return applied, nil
}

// withLockTimeout runs fn in a transaction whose every lock wait is bounded by ddlLockTimeout.
func withLockTimeout(ctx context.Context, db *sql.DB, timeout time.Duration, fn func(context.Context, *sql.Tx) error) error {
	tctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	tx, err := db.BeginTx(tctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(tctx, `SET LOCAL lock_timeout = '`+ddlLockTimeout+`'`); err != nil {
		return err
	}
	if err = fn(tctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// execDDL runs stmt unless the catalog shows it would change nothing, in its own transaction under
// the lock timeout. Reports whether it ran.
func execDDL(ctx context.Context, db *sql.DB, stmt string) (bool, error) {
	applied, err := ddlApplied(ctx, db, stmt)
	if err != nil {
		return false, err
	}
	if applied {
		return false, nil
	}
	err = withLockTimeout(ctx, db, ddlStmtTimeout, func(tctx context.Context, tx *sql.Tx) error {
		_, errX := tx.ExecContext(tctx, stmt)
		return errX
	})
	if err != nil {
		return false, fmt.Errorf("%q: %w", ddlLabel(stmt), err)
	}
	log.Infof("tmx analytics: schema change: %s", ddlLabel(stmt))
	return true, nil
}

// execDDLAll runs execDDL for each statement in order, stopping at the first failure.
func execDDLAll(ctx context.Context, db *sql.DB, stmts []string) error {
	for _, stmt := range stmts {
		if _, err := execDDL(ctx, db, stmt); err != nil {
			return err
		}
	}
	return nil
}

// ---- view groups ----

// A view group is a list of statements that drops and (re)creates views, with the tables they
// read, in one transaction (readers never see the views missing). A view's catalog definition is
// Postgres's own rendering, not the source text, so the group records a fingerprint in state when
// it writes the views: the source of every statement, the columns of every relation its views
// read (SELECT * views follow new columns) and pg_get_viewdef of every view it created. The
// views are rewritten when the fingerprint now in the catalog differs, as every start did before.

type viewGroup struct {
	key     string   // state key
	stmts   []string // in order
	created []string // views the group creates, in order
	isView  []bool   // per statement: a view create, or a drop of names it recreates or must keep absent
}

func newViewGroup(key string, stmts []string) *viewGroup {
	g := &viewGroup{key: key, stmts: stmts, isView: make([]bool, len(stmts))}
	for i, stmt := range stmts {
		n := strings.Join(strings.Fields(stmt), " ")
		if m := reDDLView.FindStringSubmatch(n); m != nil {
			g.created = append(g.created, m[1])
			g.isView[i] = true
		} else if reDDLDropView.MatchString(n) {
			g.isView[i] = true
		}
	}
	return g
}

// fingerprint is the group's current catalog state ("" when a view it creates is missing).
func (g *viewGroup) fingerprint(ctx context.Context, q ddlQuerier) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, ddlCheckTimeout)
	defer cancel()
	h := sha256.New()
	for _, stmt := range g.stmts {
		h.Write([]byte(stmt))
		h.Write([]byte{0})
	}
	// The columns of every relation the group's views read (pg_depend through each view's
	// rewrite rule), not of every table in the schema: a new column there is what a view's
	// SELECT * would pick up on a rewrite, while a table no view reads changes nothing.
	var cols string
	if err := q.QueryRowContext(cctx, `SELECT COALESCE(string_agg(n.nspname || '.' || c.relname || '.' || a.attname || ':' ||
			format_type(a.atttypid, a.atttypmod) || ':' || a.attnum, ',' ORDER BY n.nspname, c.relname, a.attnum), '')
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid
		WHERE c.oid IN (SELECT d.refobjid FROM pg_rewrite r
				JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid
				WHERE r.ev_class IN (SELECT to_regclass(v) FROM unnest($1::text[]) v)
					AND d.refclassid = 'pg_class'::regclass AND d.refobjid <> r.ev_class)
			AND a.attnum > 0 AND NOT a.attisdropped`, pgTextArray(g.created)).Scan(&cols); err != nil {
		return "", fmt.Errorf("view group %s: columns: %w", g.key, err)
	}
	h.Write([]byte(cols))
	h.Write([]byte{0})
	for _, name := range g.created {
		var def string
		if err := q.QueryRowContext(cctx, `SELECT COALESCE((SELECT pg_get_viewdef(c.oid) FROM pg_class c
			WHERE c.oid = to_regclass($1) AND c.relkind = 'v'), '')`, name).Scan(&def); err != nil {
			return "", fmt.Errorf("view group %s: view %s: %w", g.key, name, err)
		}
		if def == "" {
			return "", nil
		}
		h.Write([]byte(name))
		h.Write([]byte{0})
		h.Write([]byte(def))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (g *viewGroup) stored(ctx context.Context, q ddlQuerier) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, ddlCheckTimeout)
	defer cancel()
	var v string
	err := q.QueryRowContext(cctx, `SELECT value FROM state WHERE key = $1`, g.key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}

// dropOnlyAbsent reports whether every name the group drops without recreating is absent.
func (g *viewGroup) dropOnlyAbsent(ctx context.Context, q ddlQuerier) (bool, error) {
	created := map[string]bool{}
	for _, c := range g.created {
		created[c] = true
	}
	var absent []string
	for i, stmt := range g.stmts {
		if !g.isView[i] {
			continue
		}
		m := reDDLDropView.FindStringSubmatch(strings.Join(strings.Fields(stmt), " "))
		if m == nil {
			continue
		}
		for _, name := range splitList(m[1]) {
			if !created[name] {
				absent = append(absent, name)
			}
		}
	}
	if len(absent) == 0 {
		return true, nil
	}
	cctx, cancel := context.WithTimeout(ctx, ddlCheckTimeout)
	defer cancel()
	var ok bool
	err := q.QueryRowContext(cctx, `SELECT NOT EXISTS (SELECT 1 FROM unnest($1::text[]) n WHERE to_regclass(n) IS NOT NULL)`,
		pgArray(absent)).Scan(&ok)
	return ok, err
}

// upToDate reports whether every statement in the group would change nothing.
func (g *viewGroup) upToDate(ctx context.Context, q ddlQuerier) (bool, error) {
	for i, stmt := range g.stmts {
		if g.isView[i] {
			continue
		}
		applied, err := ddlApplied(ctx, q, stmt)
		if err != nil || !applied {
			return false, err
		}
	}
	if ok, err := g.dropOnlyAbsent(ctx, q); err != nil || !ok {
		return false, err
	}
	have, err := g.fingerprint(ctx, q)
	if err != nil || have == "" {
		return false, err
	}
	want, err := g.stored(ctx, q)
	if err != nil {
		return false, err
	}
	return have == want, nil
}

// apply brings the group up to date: nothing when the catalog already matches; otherwise one
// transaction (under the lock timeout) that runs the table statements still needed, rewrites
// every view as before and records the new fingerprint.
func (g *viewGroup) apply(ctx context.Context, db *sql.DB) error {
	ok, err := g.upToDate(ctx, db)
	if err != nil {
		return err
	}
	if ok {
		return nil
	}
	ran := 0
	err = withLockTimeout(ctx, db, ddlGroupTimeout, func(tctx context.Context, tx *sql.Tx) error {
		for i, stmt := range g.stmts {
			if !g.isView[i] {
				applied, errC := ddlApplied(tctx, tx, stmt)
				if errC != nil {
					return errC
				}
				if applied {
					continue
				}
			}
			if _, errX := tx.ExecContext(tctx, stmt); errX != nil {
				return fmt.Errorf("%q: %w", ddlLabel(stmt), errX)
			}
			ran++
		}
		fp, errF := g.fingerprint(tctx, tx)
		if errF != nil {
			return errF
		}
		_, errS := tx.ExecContext(tctx, `INSERT INTO state (key, value) VALUES ($1, $2)
			ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`, g.key, fp)
		return errS
	})
	if err != nil {
		return err
	}
	log.Infof("tmx analytics: view group %s rewritten (%d statements)", g.key, ran)
	return nil
}
