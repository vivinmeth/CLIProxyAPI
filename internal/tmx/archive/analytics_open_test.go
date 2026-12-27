package archive

// FLT-1216 F0: analytics opens through failures (retry, lock timeouts), runs no DDL on an
// up-to-date database, and journals archive changes while it is down. Real Postgres only: needs
// TMX_REQUESTLOG_TEST_DSN and TMX_ANALYTICS_TEST_DSN (see analytics_test.go), and a user that may
// create databases and event triggers (the throwaway test server's superuser).
//
// These tests use only what the archive had before F0 (startAnalytics, openAnalytics,
// AnalyticsStatus, the ingest calls), so the same file runs against the old code and fails there.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

func f0AnalyticsDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("TMX_ANALYTICS_TEST_DSN")
	if dsn == "" {
		t.Skip("TMX_ANALYTICS_TEST_DSN not set")
	}
	return dsn
}

// f0WithDatabase is dsn pointing at another database on the same server.
func f0WithDatabase(t *testing.T, dsn, name string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

func f0Admin(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// f0AnalyticsOn reports whether the archive's analytics layer is running.
func f0AnalyticsOn(a *Archive) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := a.AnalyticsStatus(ctx)
	return err == nil
}

// The first open fails (its database doesn't exist yet); analytics must come up on its own once
// the database appears, without a restart.
func TestF0AnalyticsOpenRetriesUntilUp(t *testing.T) {
	base := f0AnalyticsDSN(t)
	a, _ := openTestArchive(t)
	name := fmt.Sprintf("tmx_f0_retry_%d", time.Now().UnixNano())
	admin := f0Admin(t, base)
	t.Cleanup(func() { _, _ = admin.Exec(`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`) })
	t.Cleanup(a.Close) // runs before the drop
	t.Setenv("TMX_ANALYTICS_DSN", f0WithDatabase(t, base, name))

	a.startAnalytics(context.Background())
	if f0AnalyticsOn(a) {
		t.Fatal("analytics is on before its database exists")
	}
	if _, err := admin.Exec(`CREATE DATABASE ` + name); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(45 * time.Second)
	for !f0AnalyticsOn(a) {
		if time.Now().After(deadline) {
			t.Fatal("analytics never came up after its database appeared: the failed open was not retried")
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// While analytics is configured but down, archive changes still queue journal entries: sessions
// (journal()) and prompts (the one-statement insert + journal).
func TestF0JournalWhileAnalyticsDown(t *testing.T) {
	base := f0AnalyticsDSN(t)
	a, _ := openTestArchive(t)
	ctx := context.Background()
	if _, err := a.db.Exec("DELETE FROM " + journalTable); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMX_ANALYTICS_DSN", f0WithDatabase(t, base, fmt.Sprintf("tmx_f0_absent_%d", time.Now().UnixNano())))
	a.startAnalytics(ctx)
	if f0AnalyticsOn(a) {
		t.Fatal("analytics is on without its database")
	}

	ts := time.Date(2026, 12, 27, 2, 30, 0, 0, time.UTC)
	in := SessionIngest{Harness: "claude-code", ExternalID: "f0-down", Machine: "antonmk3", Title: "Down", StartedAt: &ts,
		Messages: []MessageIngest{{ExternalID: "m1", Seq: 1, Role: "user", TS: &ts,
			Message: json.RawMessage(`{"role":"user","content":"while analytics is down"}`)}}}
	if _, err := a.IngestSession(ctx, in); err != nil {
		t.Fatal(err)
	}
	line := `{"display":"queued while down","pastedContents":{},"timestamp":1766802600000,"project":"/repos/fleet"}`
	res, err := a.IngestPrompts(ctx, PromptBatch{Machine: "antonmk3", Harness: "claude-code", File: "~/.claude/history.jsonl",
		Lines: []PromptLine{{Raw: strp(line), LineNo: 1}}})
	if err != nil || len(res.Results) != 1 || res.Results[0].Status != "created" {
		t.Fatalf("prompt ingest = %+v %v", res, err)
	}

	var sessions, prompts int
	if err = a.db.QueryRow(`SELECT count(*) FILTER (WHERE kind = 'session' AND ref = 'claude-code:f0-down'),
		count(*) FILTER (WHERE kind = 'prompt' AND ref = $1) FROM `+journalTable, res.Results[0].ID).Scan(&sessions, &prompts); err != nil {
		t.Fatal(err)
	}
	if sessions == 0 || prompts != 1 {
		t.Fatalf("journal while analytics is down: %d session entries, %d prompt entries; want both queued", sessions, prompts)
	}
}

// f0AuditDDL records every DDL command (event trigger on ddl_command_start, so IF NOT EXISTS
// no-ops count too) in db's database; returns a function giving the commands since the mark.
func f0AuditDDL(t *testing.T, db *sql.DB) (mark func() int64, since func(int64) []string) {
	t.Helper()
	for _, stmt := range []string{
		`CREATE SCHEMA IF NOT EXISTS f0_ddl_audit`,
		`CREATE TABLE IF NOT EXISTS f0_ddl_audit.log (id BIGSERIAL PRIMARY KEY, tag TEXT, query TEXT)`,
		`CREATE OR REPLACE FUNCTION f0_ddl_audit.record() RETURNS event_trigger LANGUAGE plpgsql AS $$
		BEGIN
			INSERT INTO f0_ddl_audit.log (tag, query) VALUES (tg_tag, left(current_query(), 200));
		END $$`,
		`DROP EVENT TRIGGER IF EXISTS f0_ddl_audit`,
		`CREATE EVENT TRIGGER f0_ddl_audit ON ddl_command_start EXECUTE FUNCTION f0_ddl_audit.record()`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("ddl audit setup (needs a superuser): %v", err)
		}
	}
	t.Cleanup(func() {
		_, _ = db.Exec(`DROP EVENT TRIGGER IF EXISTS f0_ddl_audit`)
		_, _ = db.Exec(`DROP SCHEMA IF EXISTS f0_ddl_audit CASCADE`)
	})
	mark = func() int64 {
		var id int64
		if err := db.QueryRow(`SELECT COALESCE(max(id), 0) FROM f0_ddl_audit.log`).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	since = func(from int64) []string {
		rows, err := db.Query(`SELECT tag || ': ' || regexp_replace(query, '\s+', ' ', 'g') FROM f0_ddl_audit.log WHERE id > $1 ORDER BY id`, from)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		var out []string
		for rows.Next() {
			var s string
			if err = rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		return out
	}
	return mark, since
}

// A start against an up-to-date schema runs no DDL at all, in the analytics database or the
// archive one (request triggers).
func TestF0SecondOpenRunsNoDDL(t *testing.T) {
	dsn := f0AnalyticsDSN(t)
	a, an := openTestAnalytics(t)
	ctx := context.Background()
	// openTestAnalytics truncates state after its open; open once more so the schema is current.
	first, err := openAnalytics(ctx, a, dsn)
	if err != nil {
		t.Fatal(err)
	}
	_ = first.db.Close()

	audits := map[string]*sql.DB{}
	for _, db := range []*sql.DB{an.db, a.db} {
		var name string
		if err = db.QueryRow(`SELECT current_database()`).Scan(&name); err != nil {
			t.Fatal(err)
		}
		audits[name] = db
	}
	type audit struct {
		from  int64
		since func(int64) []string
	}
	var marks []audit
	for _, db := range audits {
		mark, since := f0AuditDDL(t, db)
		marks = append(marks, audit{mark(), since})
	}

	second, err := openAnalytics(ctx, a, dsn)
	if err != nil {
		t.Fatal(err)
	}
	_ = second.db.Close()
	var ran []string
	for _, m := range marks {
		ran = append(ran, m.since(m.from)...)
	}
	if len(ran) > 0 {
		show := ran
		if len(show) > 15 {
			show = show[:15]
		}
		t.Fatalf("second open ran %d DDL commands on an up-to-date schema; first ones:\n%s", len(ran), strings.Join(show, "\n"))
	}
}

// A strong lock held on items makes an open that needs DDL on items fail fast with a lock
// timeout (not wait out its whole budget), and the next open succeeds once the lock is gone.
func TestF0OpenFailsFastOnHeldLock(t *testing.T) {
	dsn := f0AnalyticsDSN(t)
	a, an := openTestAnalytics(t)
	ctx := context.Background()
	// Missing index: the open has to create it, which needs a lock on items.
	if _, err := an.db.Exec(`DROP INDEX IF EXISTS items_ts_idx`); err != nil {
		t.Fatal(err)
	}
	holder, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Close() }()
	tx, err := holder.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(`LOCK TABLE items IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	got, errOpen := openAnalytics(ctx, a, dsn)
	took := time.Since(start)
	_ = tx.Rollback()
	if errOpen == nil {
		_ = got.db.Close()
		t.Fatal("open succeeded while items was locked and its index missing")
	}
	if took > 10*time.Second {
		t.Fatalf("open waited %s on the held lock before failing (%v)", took.Round(time.Millisecond), errOpen)
	}
	if pgCode(errOpen) != "55P03" {
		t.Fatalf("open failed with %v, want a lock timeout (55P03)", errOpen)
	}

	again, err := openAnalytics(ctx, a, dsn)
	if err != nil {
		t.Fatalf("open after the lock was released: %v", err)
	}
	defer func() { _ = again.db.Close() }()
	var back bool
	if err = an.db.QueryRow(`SELECT to_regclass('items_ts_idx') IS NOT NULL`).Scan(&back); err != nil || !back {
		t.Fatalf("items_ts_idx not recreated: %v %v", back, err)
	}
}
