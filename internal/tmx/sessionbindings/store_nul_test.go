package sessionbindings

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// openTestSchema opens TMX_SESSION_BINDINGS_TEST_DSN and gives the test its own schema.
func openTestSchema(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn := os.Getenv("TMX_SESSION_BINDINGS_TEST_DSN")
	if dsn == "" {
		t.Skip("TMX_SESSION_BINDINGS_TEST_DSN not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	schema := fmt.Sprintf("sessions_nul_test_%d", time.Now().UnixNano())
	if _, err = db.Exec(`CREATE SCHEMA ` + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.Exec(`DROP SCHEMA ` + schema + ` CASCADE`) })
	return db, schema
}

func sortedBindings(in []auth.SessionBinding) []auth.SessionBinding {
	out := append([]auth.SessionBinding(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i].Aliases[0] < out[j].Aliases[0] })
	return out
}

func requireSameBindings(t *testing.T, label string, got, want []auth.SessionBinding) {
	t.Helper()
	got, want = sortedBindings(got), sortedBindings(want)
	if len(got) != len(want) {
		t.Fatalf("%s: loaded %d bindings, want %d", label, len(got), len(want))
	}
	for i := range want {
		if got[i].AuthID != want[i].AuthID || !reflect.DeepEqual(got[i].Aliases, want[i].Aliases) ||
			!got[i].ExpiresAt.Equal(want[i].ExpiresAt.UTC().Truncate(time.Microsecond)) {
			t.Fatalf("%s: binding %d = %q %q %v, want %q %q %v", label, i,
				got[i].AuthID, got[i].Aliases, got[i].ExpiresAt, want[i].AuthID, want[i].Aliases, want[i].ExpiresAt)
		}
	}
}

// Upstream v8.1.16 joins the caller scope into affinity keys with NUL; Postgres TEXT and JSONB
// refuse NUL, so every save failed. Scoped keys must round-trip exactly, across a restart.
func TestPostgresSessionBindingsNULKeysRoundTrip(t *testing.T) {
	db, schema := openTestSchema(t)
	ctx := context.Background()
	s, err := Open(ctx, db, schema)
	if err != nil {
		t.Fatal(err)
	}
	exp := time.Now().Add(time.Hour)
	bindings := []auth.SessionBinding{
		// v8.1.16 scoped affinity keys (sessionAffinityCacheKey) and a history-style key.
		{AuthID: "scoped", Aliases: []string{"caller-a\x00claude::sess-1::opus", "caller-a\x00claude::sess-1b::opus", "caller-a\x00claude\x00sess-1"}, ExpiresAt: exp},
		// A pre-v8.1.16 unscoped key, which must keep its stored form.
		{AuthID: "plain", Aliases: []string{"claude::old-sess::sonnet"}, ExpiresAt: exp},
		// Plain keys that look like the escape marker, and invalid UTF-8, must not collide or change.
		{AuthID: "lookalike", Aliases: []string{"~tmx-b64~Y2FsbGVy", "~tmx-b64~", "~tmx-b64~!!not base64"}, ExpiresAt: exp},
		{AuthID: "bad-utf8", Aliases: []string{"codex::\xff\xfe::gpt"}, ExpiresAt: exp},
		// Two keys that differ only after the NUL stay distinct.
		{AuthID: "scoped-b", Aliases: []string{"caller-a\x00claude::sess-2::opus"}, ExpiresAt: exp},
	}
	if err = s.Save(ctx, bindings); err != nil {
		t.Fatalf("save: %v", err)
	}
	loaded, err := s.Load(ctx)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	requireSameBindings(t, "same store", loaded, bindings)

	// Plain keys are stored byte for byte as before, so old binaries and old rows agree.
	var key, aliases string
	if err = db.QueryRow(`SELECT session_key, aliases::text FROM `+s.table+` WHERE auth_id='plain'`).Scan(&key, &aliases); err != nil {
		t.Fatal(err)
	}
	if key != "claude::old-sess::sonnet" || aliases != `["claude::old-sess::sonnet"]` {
		t.Fatalf("plain row stored as %q %s", key, aliases)
	}

	// A restart reads the same bindings back.
	fresh, err := Open(ctx, db, schema)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err = fresh.Load(ctx)
	if err != nil {
		t.Fatalf("load after restart: %v", err)
	}
	requireSameBindings(t, "fresh store", loaded, bindings)

	// Deleting a scoped binding reaches its stored (escaped) row.
	fresh.previous["caller-a\x00claude::sess-1::opus"] = "loaded"
	if err = fresh.Save(ctx, bindings[1:]); err != nil {
		t.Fatalf("save after drop: %v", err)
	}
	loaded, err = fresh.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	requireSameBindings(t, "after delete", loaded, bindings[1:])
}

// Rows written by the pre-fix code (plain session_key, plain JSONB aliases) still load.
func TestPostgresSessionBindingsLoadsPreFixRows(t *testing.T) {
	db, schema := openTestSchema(t)
	ctx := context.Background()
	s, err := Open(ctx, db, schema)
	if err != nil {
		t.Fatal(err)
	}
	exp := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
	if _, err = db.Exec(`INSERT INTO `+s.table+` (session_key,auth_id,aliases,expires_at) VALUES ($1,$2,$3,$4)`,
		"claude::old::opus", "old-auth", []byte(`["claude::old::opus","claude::old-alias::opus"]`), exp); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.Load(ctx)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	requireSameBindings(t, "pre-fix row", loaded, []auth.SessionBinding{
		{AuthID: "old-auth", Aliases: []string{"claude::old::opus", "claude::old-alias::opus"}, ExpiresAt: exp},
	})
	// Saving the same binding again keeps the old row's key, so no duplicate appears.
	if err = s.Save(ctx, loaded); err != nil {
		t.Fatalf("save: %v", err)
	}
	var rows int
	if err = db.QueryRow(`SELECT count(*) FROM ` + s.table).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("pre-fix row duplicated: %d rows", rows)
	}
}

// One binding Postgres refuses must not fail the whole save.
func TestPostgresSessionBindingsSkipsUnstorableBinding(t *testing.T) {
	db, schema := openTestSchema(t)
	ctx := context.Background()
	s, err := Open(ctx, db, schema)
	if err != nil {
		t.Fatal(err)
	}
	exp := time.Now().Add(time.Hour)
	good := []auth.SessionBinding{
		{AuthID: "a", Aliases: []string{"caller\x00claude::a::opus"}, ExpiresAt: exp},
		{AuthID: "c", Aliases: []string{"claude::c::opus"}, ExpiresAt: exp},
	}
	// auth_id is stored as plain TEXT; a NUL there is refused by Postgres.
	bad := auth.SessionBinding{AuthID: "b\x00bad", Aliases: []string{"claude::b::opus"}, ExpiresAt: exp}
	batch := []auth.SessionBinding{good[0], bad, good[1]}
	if err = s.Save(ctx, batch); err != nil {
		t.Fatalf("save with one bad binding: %v", err)
	}
	loaded, err := s.Load(ctx)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	requireSameBindings(t, "good bindings kept", loaded, good)
	if strings.Contains(fmt.Sprint(loaded), "bad") {
		t.Fatal("bad binding stored")
	}
	// The next save still works and retries nothing it already stored.
	if err = s.Save(ctx, batch); err != nil {
		t.Fatalf("second save: %v", err)
	}
}

func TestEncodeKeyRoundTripsAndKeepsPlainKeys(t *testing.T) {
	for _, key := range []string{"", "claude::s::opus", "scope\x00claude::s::opus", "\x00", "codex::\xff::gpt",
		escapePrefix, escapePrefix + "Y2FsbGVy", "~tmx-b64", "a~tmx-b64~b"} {
		stored := encodeKey(key)
		if strings.IndexByte(stored, 0) >= 0 || !utf8.ValidString(stored) {
			t.Fatalf("encodeKey(%q) = %q is not storable", key, stored)
		}
		plain := strings.IndexByte(key, 0) < 0 && utf8.ValidString(key) && !strings.HasPrefix(key, escapePrefix)
		if plain != (stored == key) {
			t.Fatalf("encodeKey(%q) = %q; plain keys must stay as they are and only they", key, stored)
		}
		if got, err := decodeKey(stored); err != nil || got != key {
			t.Fatalf("decodeKey(encodeKey(%q)) = %q, %v", key, got, err)
		}
	}
	if _, err := decodeKey(escapePrefix + "!!"); err == nil {
		t.Fatal("corrupt escaped key decoded")
	}
}

// A second save that changes only invalid bytes in an alias must reach the database: the change
// check compares the escaped form, not JSON of the raw aliases (which maps both to U+FFFD).
func TestPostgresSessionBindingsAliasOnlyByteChangeIsSaved(t *testing.T) {
	db, schema := openTestSchema(t)
	ctx := context.Background()
	s, err := Open(ctx, db, schema)
	if err != nil {
		t.Fatal(err)
	}
	exp := time.Now().Add(time.Hour)
	first := []auth.SessionBinding{{AuthID: "a", Aliases: []string{"claude::main::opus", "claude::\xff::opus"}, ExpiresAt: exp}}
	second := []auth.SessionBinding{{AuthID: "a", Aliases: []string{"claude::main::opus", "claude::\xfe::opus"}, ExpiresAt: exp}}
	if err = s.Save(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err = s.Save(ctx, second); err != nil {
		t.Fatal(err)
	}
	loaded, err := s.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	requireSameBindings(t, "after alias-only change", loaded, second)
}
