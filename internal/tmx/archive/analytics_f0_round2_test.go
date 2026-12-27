package archive

// FLT-1216 F0, review round 1: open errors leave only fixed text, a view group follows only the
// relations its views read, and an exchange the spool replays at boot is journaled.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/spool/spooltest"
	log "github.com/sirupsen/logrus"
)

// No DSN secret (a password in the userinfo, the query string or a keyword DSN) reaches the open
// state or the log, whatever the driver quotes back; the state names the step and a class.
func TestF0OpenErrorClassifiedWithoutSecrets(t *testing.T) {
	const marker = "f0-synthetic-secret"
	var buf bytes.Buffer
	logger := log.StandardLogger()
	out, level := logger.Out, logger.GetLevel()
	logger.SetOutput(&buf)
	logger.SetLevel(log.InfoLevel)
	t.Cleanup(func() { logger.SetOutput(out); logger.SetLevel(level) })
	for _, tc := range []struct {
		dsn, class string
	}{
		{"postgres://postgres@127.0.0.1:1/analytics?password=" + marker + "&sslmode=invalid", "dsn"},
		{"postgres://postgres:" + marker + "@127.0.0.1:1/analytics?sslmode=invalid", "dsn"},
		{"postgres://postgres:" + marker + "@127.0.0.1:notaport/analytics", "dsn"},
		{"postgres://postgres:" + marker + "@127.0.0.1:1/analytics?sslmode=disable&x=%zz", "connect"}, // pgx skips the bad escape and dials
		{"host=127.0.0.1 port=1 user=postgres password=" + marker + " sslmode=bogus", "dsn"},
		{"postgres://postgres@127.0.0.1:1/analytics?password=" + marker + "&sslmode=disable&connect_timeout=5", "connect"},
		{"host=127.0.0.1 port=1 user=postgres password=" + marker + " sslmode=disable connect_timeout=5", "connect"},
	} {
		name := strings.ReplaceAll(tc.dsn, marker, "<secret>")
		buf.Reset()
		op := &analyticsOpener{}
		op.attempt(context.Background(), &Archive{}, tc.dsn)
		st := op.openState()
		got, _ := st["last_open_error"].(string)
		step, _ := st["failing_step"].(string)
		if strings.Contains(got, marker) || strings.Contains(step, marker) || strings.Contains(buf.String(), marker) {
			t.Fatalf("a DSN secret leaked (state %q, log %q)", got, buf.String())
		}
		if step == "" || got != step+":"+tc.class {
			t.Fatalf("%s: open state = %q (step %q), want %q", name, got, step, step+":"+tc.class)
		}
		if !strings.Contains(buf.String(), "class="+tc.class) {
			t.Fatalf("%s: log line lacks the class: %q", name, buf.String())
		}
	}
}

// A group's fingerprint covers the relations its views read: a new column there (what a
// SELECT * view picks up when rewritten) rewrites the views, a table no view reads does not.
func TestF0ViewGroupFollowsDependenciesOnly(t *testing.T) {
	_, an := openTestAnalytics(t)
	ctx := context.Background()
	cleanup := func() {
		_, _ = an.db.Exec(`DROP VIEW IF EXISTS f0_star_view`)
		_, _ = an.db.Exec(`DROP TABLE IF EXISTS f0_star_src, f0_star_unrelated`)
		_, _ = an.db.Exec(`DELETE FROM state WHERE key = 'ddl_views:f0_star'`)
	}
	cleanup()
	t.Cleanup(cleanup)
	g := newViewGroup("ddl_views:f0_star", []string{
		`CREATE TABLE IF NOT EXISTS f0_star_src (a integer)`,
		`DROP VIEW IF EXISTS f0_star_view`,
		`CREATE VIEW f0_star_view AS SELECT * FROM f0_star_src`,
	})
	if err := g.apply(ctx, an.db); err != nil {
		t.Fatal(err)
	}
	mark, since := f0AuditDDL(t, an.db)
	viewCols := func() string {
		var cols string
		if err := an.db.QueryRow(`SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute
			WHERE attrelid = 'f0_star_view'::regclass AND attnum > 0 AND NOT attisdropped`).Scan(&cols); err != nil {
			t.Fatal(err)
		}
		return cols
	}

	if _, err := an.db.Exec(`CREATE TABLE f0_star_unrelated (id integer)`); err != nil {
		t.Fatal(err)
	}
	from := mark()
	if err := g.apply(ctx, an.db); err != nil {
		t.Fatal(err)
	}
	if ran := since(from); len(ran) > 0 {
		t.Fatalf("a table no view reads rewrote the group: %v", ran)
	}

	if _, err := an.db.Exec(`ALTER TABLE f0_star_src ADD COLUMN b integer`); err != nil {
		t.Fatal(err)
	}
	if got := viewCols(); got != "a" {
		t.Fatalf("view columns before the rewrite = %q", got)
	}
	from = mark()
	if err := g.apply(ctx, an.db); err != nil {
		t.Fatal(err)
	}
	if len(since(from)) == 0 {
		t.Fatal("a new column on a table the view reads did not rewrite the group")
	}
	if got := viewCols(); got != "a,b" {
		t.Fatalf("SELECT * view columns after the rewrite = %q, want a,b", got)
	}
}

// With analytics configured, an exchange the spool replays at boot (stored before startAnalytics
// runs, or ever succeeds) is journaled with the row, so the worker copies it once analytics opens.
func TestF0SpoolReplayAtBootJournals(t *testing.T) {
	dsn := os.Getenv("TMX_REQUESTLOG_TEST_DSN")
	if dsn == "" {
		t.Skip("TMX_REQUESTLOG_TEST_DSN not set")
	}
	ctx := context.Background()
	t.Setenv("TMX_SPOOL_DIR", "")
	t.Setenv("TMX_ANALYTICS_DSN", "")
	proxied, proxy := spooltest.DSN(t, dsn)
	blobDir := t.TempDir()
	first, err := Open(ctx, proxied, nil, "unused", "dev", blobDir)
	if err != nil {
		t.Fatal(err)
	}
	trace := fmt.Sprintf("f0-boot-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		proxy.Up()
		first.Close()
	})
	proxy.Down()
	first.enqueue(spoolTestExchange(trace, 200, []byte("ok")))
	if err = first.FlushContext(ctx); err != nil {
		t.Fatal(err)
	}
	if d := first.Durability(); d.SpooledPending != 1 {
		t.Fatalf("while down: %+v", d)
	}
	first.Close()
	proxy.Up()

	// Configured, never opened here: Open alone must already journal.
	t.Setenv("TMX_ANALYTICS_DSN", "postgres://f0-unused@127.0.0.1:1/none?sslmode=disable")
	a, err := Open(ctx, dsn, nil, "unused", "dev", blobDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = a.db.Exec(`DELETE FROM `+journalTable+` WHERE kind = 'exchange' AND ref = $1`, trace)
		a.Close()
	})
	deadline := time.Now().Add(60 * time.Second)
	for a.spool.Pending() > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("not replayed: %+v", a.Durability())
		}
		time.Sleep(50 * time.Millisecond)
	}
	var stored, journaled int
	if err = a.db.QueryRow(`SELECT (SELECT count(*) FROM `+schema+`.exchanges WHERE trace_id = $1),
		(SELECT count(*) FROM `+journalTable+` WHERE kind = 'exchange' AND ref = $1)`, trace).Scan(&stored, &journaled); err != nil {
		t.Fatal(err)
	}
	if stored != 1 || journaled != 1 {
		t.Fatalf("spool replay at boot: %d exchange rows, %d journal entries; want 1 and 1", stored, journaled)
	}
}

// Replaying refs waits for the worker lock only as long as its context lives, queues nothing
// when it gives up, and once it gets the lock queues every ref and resets each one's cap.
func TestF0ReplayJournalLockWaitHonorsContext(t *testing.T) {
	a, an := openTestAnalytics(t)
	refs := [][2]string{{"session", "claude-code:f0-replay-a"}, {"prompt", "f0-replay-b"}}
	queued := func() int {
		var n int
		if err := a.db.QueryRow(`SELECT count(*) FROM ` + journalTable + ` WHERE ref IN ('claude-code:f0-replay-a', 'f0-replay-b')`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	an.mu.Lock()
	if an.worker.deadlineDeferrals == nil {
		an.worker.deadlineDeferrals = map[journalRef]int{}
	}
	an.worker.deadlineDeferrals[journalRef{"session", "claude-code:f0-replay-a"}] = 2
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	done := make(chan error, 1)
	go func() { done <- an.replayJournal(ctx, refs) }()
	select {
	case err := <-done:
		cancel()
		an.mu.Unlock()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("replay while the worker holds its lock = %v, want the context's deadline", err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		an.mu.Unlock()
		<-done
		t.Fatal("replay waited on the worker lock past its context")
	}
	if n := queued(); n != 0 {
		t.Fatalf("a replay that gave up queued %d entries", n)
	}
	if err := an.replayJournal(context.Background(), refs); err != nil {
		t.Fatal(err)
	}
	if n := queued(); n != 2 {
		t.Fatalf("replay queued %d entries, want 2", n)
	}
	an.mu.Lock()
	left := an.worker.deadlineDeferrals[journalRef{"session", "claude-code:f0-replay-a"}]
	an.mu.Unlock()
	if left != 0 {
		t.Fatalf("replay kept the ref's deadline cap (%d)", left)
	}
}

// The since walk copies every exchange the mirror lacks across several keyset pages, whatever
// its time, including an empty trace id, and leaves the rows the mirror holds alone.
func TestF0SinceCopiesAbsentExchangesAcrossPages(t *testing.T) {
	a, an := openTestAnalytics(t)
	ctx := context.Background()
	total := 2*exchangeReplayPage + 500
	if _, err := a.db.Exec(`INSERT INTO `+schema+`.exchanges (trace_id, ts, finished_at, method)
		SELECT 'f0-page-' || lpad(g::text, 6, '0'), now() - interval '3 hours', now() - interval '3 hours', 'GET'
		FROM generate_series(1, $1::int) g
		UNION ALL SELECT '', now() - interval '3 hours', now() - interval '3 hours', 'GET'`, total); err != nil {
		t.Fatal(err)
	}
	held, err := an.exchMirror.copy(ctx, `trace_id LIKE 'f0-page-%' AND substr(trace_id, 9)::int % 3 = 0`)
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.AnalyticsBackfillSince(ctx, time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if want := int64(total - held + 1); res.Exchanges != want {
		t.Fatalf("since walk copied %d exchanges, want %d (%d archived, %d already mirrored, plus the empty id)",
			res.Exchanges, want, total+1, held)
	}
	var mirrored int
	if err = an.db.QueryRow(`SELECT count(*) FROM exchanges WHERE trace_id LIKE 'f0-page-%' OR trace_id = ''`).Scan(&mirrored); err != nil {
		t.Fatal(err)
	}
	if mirrored != total+1 {
		t.Fatalf("mirror holds %d of %d exchanges after the walk", mirrored, total+1)
	}
}
