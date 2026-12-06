package store

// tokenmaxx fork (FLT-431): proves upstream's .json auth filename migration (88afd712a) against a
// real PostgreSQL auth_store holding rows in the forms our deployment writes, with synthetic
// credentials only. Run with TMX_COOLDOWN_TEST_DSN pointed at a disposable PostgreSQL 18 instance.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

type tmxAuthRow struct {
	content   string
	hash      string
	updatedAt time.Time
}

func tmxAuthRows(t *testing.T, s *PostgresStore) map[string]tmxAuthRow {
	t.Helper()
	rows, err := s.db.Query(fmt.Sprintf("SELECT id, content::text, md5(content::text), updated_at FROM %s ORDER BY id", s.fullTableName(s.cfg.AuthTable)))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]tmxAuthRow{}
	for rows.Next() {
		var id string
		var r tmxAuthRow
		if err = rows.Scan(&id, &r.content, &r.hash, &r.updatedAt); err != nil {
			t.Fatal(err)
		}
		out[id] = r
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func tmxLogAuthRows(t *testing.T, label string, rows map[string]tmxAuthRow) {
	t.Helper()
	ids := make([]string, 0, len(rows))
	for id := range rows {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	t.Logf("%s: %d rows", label, len(rows))
	for _, id := range ids {
		t.Logf("  %-50s md5=%s updated_at=%s", id, rows[id].hash, rows[id].updatedAt.UTC().Format(time.RFC3339Nano))
	}
}

func TestTMXPostgresAuthFilenameMigrationKeepsDeployedRows(t *testing.T) {
	dsn := os.Getenv("TMX_COOLDOWN_TEST_DSN")
	if dsn == "" {
		t.Skip("TMX_COOLDOWN_TEST_DSN not set")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("auth_filename_test_%d", time.Now().UnixNano())
	cfg := PostgresStoreConfig{DSN: dsn, Schema: schema, SpoolDir: t.TempDir()}
	s, err := NewPostgresStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = s.db.Exec(`DROP SCHEMA ` + schema + ` CASCADE`); _ = s.Close() }()
	if err = s.EnsureSchema(ctx); err != nil {
		t.Fatal(err)
	}

	// Row ids in the forms our logins write (internal/auth/*/filename.go), plus one legacy
	// extensionless row of the kind upstream's migration renames. Every value is synthetic.
	seed := map[string]map[string]any{
		"claude-0a1b2c3d-user1@example.test.json":       {"type": "claude", "email": "user1@example.test", "access_token": "synthetic-a1", "refresh_token": "synthetic-r1", "expired": "2030-01-01T00:00:00Z", "disabled": false},
		"claude-user2@example.test.json":                {"type": "claude", "email": "user2@example.test", "access_token": "synthetic-a2", "refresh_token": "synthetic-r2", "expired": "2030-01-01T00:00:00Z", "disabled": false},
		"codex-1a2b3c4d-user3@example.test-plus.json":   {"type": "codex", "email": "user3@example.test", "access_token": "synthetic-a3", "refresh_token": "synthetic-r3", "account_id": "synthetic-acct-3", "expired": "2030-01-01T00:00:00Z", "disabled": false},
		"antigravity-user4@example.test.json":           {"type": "antigravity", "email": "user4@example.test", "access_token": "synthetic-a4", "refresh_token": "synthetic-r4", "project_id": "synthetic-project", "disabled": false},
		"meta-user5_example.test-0011223344556677.json": {"type": "meta", "email": "user5@example.test", "access_token": "synthetic-a5", "disabled": false},
		"xai-user6_example.test-8899aabbccddeeff.json":  {"type": "xai", "email": "user6@example.test", "access_token": "synthetic-a6", "refresh_token": "synthetic-r6", "disabled": false},
		"kimi-1764000000000.json":                       {"type": "kimi", "access_token": "synthetic-a7", "refresh_token": "synthetic-r7", "disabled": false},
		"legacy-plugin-acct":                            {"type": "kimi", "email": "user8@example.test", "access_token": "synthetic-a8", "disabled": false},
	}
	table := s.fullTableName(s.cfg.AuthTable)
	for id, content := range seed {
		raw, errMarshal := json.Marshal(content)
		if errMarshal != nil {
			t.Fatal(errMarshal)
		}
		if _, err = s.db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, content, created_at, updated_at) VALUES ($1, $2::jsonb, NOW() - interval '1 day', NOW() - interval '1 day')`, table), id, string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	before := tmxAuthRows(t, s)
	tmxLogAuthRows(t, "seeded", before)

	// One pass of the migration path: process start (auth files mirrored from the table, then
	// listed), a persist of every listed credential with unchanged content (as refresh and state
	// saves do), then the plugin login persist that carries the legacy record to its .json name.
	migrate := func(store *PostgresStore) {
		t.Helper()
		if errSync := store.syncAuthFromDatabase(ctx); errSync != nil {
			t.Fatal(errSync)
		}
		listed, errList := store.List(ctx)
		if errList != nil {
			t.Fatal(errList)
		}
		for _, a := range listed {
			if _, errSave := store.Save(ctx, a); errSave != nil {
				t.Fatalf("save %s: %v", a.ID, errSave)
			}
		}
		login := &cliproxyauth.Auth{ID: "legacy-plugin-acct", FileName: "legacy-plugin-acct", Provider: "kimi", Metadata: map[string]any{}}
		for k, v := range seed["legacy-plugin-acct"] {
			login.Metadata[k] = v
		}
		path, errSave := store.Save(ctx, login)
		if errSave != nil {
			t.Fatal(errSave)
		}
		if filepath.Base(path) != "legacy-plugin-acct.json" || login.FileName != "legacy-plugin-acct.json" {
			t.Fatalf("legacy login saved at %q (FileName %q), want legacy-plugin-acct.json", path, login.FileName)
		}
	}

	jsonEqualRow := func(id string, got tmxAuthRow, want map[string]any) {
		t.Helper()
		wantRaw, _ := json.Marshal(want)
		if !jsonEqual([]byte(got.content), wantRaw) {
			t.Fatalf("%s: content changed\n got %s\nwant %s", id, got.content, wantRaw)
		}
	}

	migrate(s)
	first := tmxAuthRows(t, s)
	tmxLogAuthRows(t, "after first run", first)
	if len(first) != len(seed) {
		t.Fatalf("first run: %d rows, want %d (no row lost or duplicated)", len(first), len(seed))
	}
	for id, content := range seed {
		wantID := id
		if id == "legacy-plugin-acct" {
			wantID = "legacy-plugin-acct.json"
			if _, stillThere := first[id]; stillThere {
				t.Fatal("legacy extensionless row survived its .json migration")
			}
		}
		row, ok := first[wantID]
		if !ok {
			t.Fatalf("first run lost %s (expected id %s)", id, wantID)
		}
		jsonEqualRow(wantID, row, content)
		if id != "legacy-plugin-acct" && row.hash != before[id].hash {
			t.Fatalf("%s: stored content changed (md5 %s -> %s)", id, before[id].hash, row.hash)
		}
	}
	if _, ok := s.authHashes["legacy-plugin-acct"]; ok {
		t.Fatal("dedupe hash kept for the deleted legacy id")
	}
	if _, ok := s.authHashes["legacy-plugin-acct.json"]; !ok {
		t.Fatal("dedupe hash missing for the migrated id")
	}
	if _, errStat := os.Stat(filepath.Join(s.authDir, "legacy-plugin-acct")); !os.IsNotExist(errStat) {
		t.Fatalf("legacy mirror file survived: %v", errStat)
	}

	// Second run in the same process: nothing may change, including updated_at (dedupe).
	migrate(s)
	second := tmxAuthRows(t, s)
	tmxLogAuthRows(t, "after second run", second)
	if len(second) != len(first) {
		t.Fatalf("second run: %d rows, want %d", len(second), len(first))
	}
	for id, row := range first {
		got, ok := second[id]
		if !ok || got.hash != row.hash || !got.updatedAt.Equal(row.updatedAt) {
			t.Fatalf("second run changed %s: %+v -> %+v (present %v)", id, row, got, ok)
		}
	}

	// A restart (fresh store and pool) must not touch any row at startup.
	cfg.SpoolDir = t.TempDir()
	fresh, err := NewPostgresStore(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fresh.Close() }()
	if err = fresh.EnsureSchema(ctx); err != nil {
		t.Fatal(err)
	}
	if err = fresh.syncAuthFromDatabase(ctx); err != nil {
		t.Fatal(err)
	}
	listed, err := fresh.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != len(first) {
		t.Fatalf("restart listed %d auths, want %d", len(listed), len(first))
	}
	afterRestart := tmxAuthRows(t, fresh)
	tmxLogAuthRows(t, "after restart (startup only)", afterRestart)
	for id, row := range first {
		got, ok := afterRestart[id]
		if !ok || got.hash != row.hash || !got.updatedAt.Equal(row.updatedAt) {
			t.Fatalf("restart changed %s", id)
		}
	}
}
