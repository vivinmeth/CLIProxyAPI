package archive

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/requestlog"
)

// FLT-1216 P1: the request trigger journals a bulk statement (tmx.analytics_bulk = 'on') by how
// many rows it changed. Needs TMX_REQUESTLOG_TEST_DSN and TMX_ANALYTICS_TEST_DSN (real Postgres).

func clearJournal(t *testing.T, a *Archive) {
	t.Helper()
	if _, err := a.db.Exec(`DELETE FROM ` + journalTable); err != nil {
		t.Fatal(err)
	}
}

// journalCounts returns the request entries (sorted refs) and the reconcile entries queued.
func journalCounts(t *testing.T, a *Archive) ([]string, int) {
	t.Helper()
	rows, err := a.db.Query(`SELECT kind, ref FROM ` + journalTable + ` ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var refs []string
	reconcile := 0
	for rows.Next() {
		var kind, ref string
		if err = rows.Scan(&kind, &ref); err != nil {
			t.Fatal(err)
		}
		switch kind {
		case "request":
			refs = append(refs, ref)
		case "requests_truncate":
			reconcile++
		default:
			t.Fatalf("unexpected journal kind %q", kind)
		}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	sort.Strings(refs)
	return refs, reconcile
}

// seedRequests inserts n rows tagged model, none matching the billing backfill, and clears the
// journal their inserts queued.
func seedRequests(t *testing.T, a *Archive, db *sql.DB, model string, n int) []string {
	t.Helper()
	rows, err := db.Query(`INSERT INTO tmx.requests (ts, outcome, model) SELECT now(), 'success', $1
		FROM generate_series(1, $2) RETURNING id::text`, model, n)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	clearJournal(t, a)
	return ids
}

// bulk runs stmt as the request log's bulk writers do; rollback discards it instead of committing.
func bulk(t *testing.T, db *sql.DB, rollback bool, stmt string, args ...any) []string {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.Exec(`SET LOCAL tmx.analytics_bulk = 'on'`); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(stmt+` RETURNING id::text`, args...)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if !rollback {
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	sort.Strings(ids)
	return ids
}

func equalRefs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestBulkTriggerRowLimits(t *testing.T) {
	a, _ := openTestAnalytics(t)
	db := requestlog.Default().DB()
	seedRequests(t, a, db, "bulk-limit", bulkJournalRows+1)

	for _, n := range []int{0, 1, bulkJournalRows, bulkJournalRows + 1} {
		t.Run(fmt.Sprintf("update_%d", n), func(t *testing.T) {
			clearJournal(t, a)
			ids := bulk(t, db, false, `UPDATE tmx.requests SET error = $2 WHERE id IN
				(SELECT id FROM tmx.requests WHERE model = 'bulk-limit' ORDER BY id LIMIT $1)`, n, fmt.Sprint("pass-", n))
			if len(ids) != n {
				t.Fatalf("updated %d rows, want %d", len(ids), n)
			}
			refs, reconcile := journalCounts(t, a)
			t.Logf("bulk update of %d rows: %d request entries, %d reconciles", n, len(refs), reconcile)
			switch {
			case n == 0 && (len(refs) != 0 || reconcile != 0):
				t.Fatalf("a bulk update that changed nothing queued %d entries, %d reconciles", len(refs), reconcile)
			case n > 0 && n <= bulkJournalRows && (!equalRefs(refs, ids) || reconcile != 0):
				t.Fatalf("bulk update of %d rows: %d request entries (match %v), %d reconciles", n, len(refs), equalRefs(refs, ids), reconcile)
			case n > bulkJournalRows && (len(refs) != 0 || reconcile != 1):
				t.Fatalf("bulk update of %d rows: %d request entries, %d reconciles; want one reconcile", n, len(refs), reconcile)
			}
		})
	}

	t.Run("rolled_back", func(t *testing.T) {
		for _, n := range []int{3, bulkJournalRows + 1} {
			clearJournal(t, a)
			bulk(t, db, true, `UPDATE tmx.requests SET error = 'rolled back' WHERE id IN
				(SELECT id FROM tmx.requests WHERE model = 'bulk-limit' ORDER BY id LIMIT $1)`, n)
			if refs, reconcile := journalCounts(t, a); len(refs) != 0 || reconcile != 0 {
				t.Fatalf("rolled-back bulk update of %d rows queued %d entries, %d reconciles", n, len(refs), reconcile)
			}
		}
	})

	t.Run("ordinary_update", func(t *testing.T) {
		clearJournal(t, a)
		if _, err := db.Exec(`UPDATE tmx.requests SET error = 'none' WHERE false`); err != nil {
			t.Fatal(err)
		}
		if refs, reconcile := journalCounts(t, a); len(refs) != 0 || reconcile != 0 {
			t.Fatalf("an ordinary update of no rows queued %d entries, %d reconciles", len(refs), reconcile)
		}
		res, err := db.Exec(`UPDATE tmx.requests SET error = 'ordinary' WHERE id IN
			(SELECT id FROM tmx.requests WHERE model = 'bulk-limit' ORDER BY id LIMIT 10)`)
		if err != nil {
			t.Fatal(err)
		}
		if n, _ := res.RowsAffected(); n != 10 {
			t.Fatalf("updated %d", n)
		}
		if refs, reconcile := journalCounts(t, a); len(refs) != 10 || reconcile != 0 {
			t.Fatalf("an ordinary update of 10 rows queued %d entries, %d reconciles", len(refs), reconcile)
		}
	})
}

func TestBulkTriggerDeleteTruncateUpsert(t *testing.T) {
	a, _ := openTestAnalytics(t)
	db := requestlog.Default().DB()

	t.Run("delete", func(t *testing.T) {
		seedRequests(t, a, db, "bulk-delete", bulkJournalRows+6) // 2 left after the bulk deletes
		for _, n := range []int{0, 3, bulkJournalRows + 1} {
			clearJournal(t, a)
			ids := bulk(t, db, false, `DELETE FROM tmx.requests WHERE id IN
				(SELECT id FROM tmx.requests WHERE model = 'bulk-delete' ORDER BY id LIMIT $1)`, n)
			refs, reconcile := journalCounts(t, a)
			t.Logf("bulk delete of %d rows: %d request entries, %d reconciles", n, len(refs), reconcile)
			want := n > bulkJournalRows
			if want && (len(refs) != 0 || reconcile != 1) || !want && (!equalRefs(refs, ids) || reconcile != 0) {
				t.Fatalf("bulk delete of %d rows: %d request entries, %d reconciles", n, len(refs), reconcile)
			}
		}
		// An ordinary delete still journals each row.
		clearJournal(t, a)
		if _, err := db.Exec(`DELETE FROM tmx.requests WHERE model = 'bulk-delete'`); err != nil {
			t.Fatal(err)
		}
		if refs, reconcile := journalCounts(t, a); len(refs) != 2 || reconcile != 0 {
			t.Fatalf("ordinary delete: %d request entries, %d reconciles", len(refs), reconcile)
		}
	})

	t.Run("upsert", func(t *testing.T) {
		clearJournal(t, a)
		if _, err := db.Exec(`INSERT INTO tmx.requests (ts, outcome, model, import_ref)
			SELECT now(), 'success', 'upsert', 'up#' || g FROM generate_series(1, 3) g`); err != nil {
			t.Fatal(err)
		}
		clearJournal(t, a)
		upsert := `INSERT INTO tmx.requests AS t (ts, outcome, model, import_ref)
			SELECT now(), 'success', 'upsert', 'up#' || g FROM generate_series($1::int, $2::int) g
			ON CONFLICT (import_ref) WHERE import_ref IS NOT NULL DO UPDATE SET error = 'upserted'`
		// Ordinary: rows 1..3 update, 4..5 insert.
		if _, err := db.Exec(upsert, 1, 5); err != nil {
			t.Fatal(err)
		}
		refs, reconcile := journalCounts(t, a)
		if len(refs) != 5 || reconcile != 0 {
			t.Fatalf("ordinary upsert of 5 rows: %d request entries, %d reconciles", len(refs), reconcile)
		}
		// Bulk: rows 1..5 update, 6..7 insert: both statement triggers journal their rows.
		clearJournal(t, a)
		ids := bulk(t, db, false, upsert, 1, 7)
		refs, reconcile = journalCounts(t, a)
		if len(ids) != 7 || !equalRefs(refs, ids) || reconcile != 0 {
			t.Fatalf("bulk upsert of 7 rows: %d request entries, %d reconciles", len(refs), reconcile)
		}
	})

	// The limit is per trigger event: a bulk upsert's inserted and updated rows are counted
	// apart, each against the limit (the contract in bulkJournalRows' comment).
	t.Run("upsert_limit_per_event", func(t *testing.T) {
		for _, tc := range []struct {
			name                       string
			updated, inserted          int
			wantEntries, wantReconcile int
		}{
			{"3000+3000", 3000, 3000, 6000, 0},
			{"5001+3000", bulkJournalRows + 1, 3000, 3000, 1},
			{"5001+5001", bulkJournalRows + 1, bulkJournalRows + 1, 0, 2},
		} {
			if _, err := db.Exec(`DELETE FROM tmx.requests WHERE model = 'upsert-mixed'`); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`INSERT INTO tmx.requests (ts, outcome, model, import_ref)
				SELECT now(), 'success', 'upsert-mixed', 'mix#' || g FROM generate_series(1, $1::int) g`, tc.updated); err != nil {
				t.Fatal(err)
			}
			clearJournal(t, a)
			ids := bulk(t, db, false, `INSERT INTO tmx.requests AS t (ts, outcome, model, import_ref)
				SELECT now(), 'success', 'upsert-mixed', 'mix#' || g FROM generate_series(1, $1::int) g
				ON CONFLICT (import_ref) WHERE import_ref IS NOT NULL DO UPDATE SET error = 'upserted'`, tc.updated+tc.inserted)
			refs, reconcile := journalCounts(t, a)
			t.Logf("bulk upsert %s (%d updated, %d inserted): %d request entries, %d reconciles",
				tc.name, tc.updated, tc.inserted, len(refs), reconcile)
			if len(ids) != tc.updated+tc.inserted || len(refs) != tc.wantEntries || reconcile != tc.wantReconcile {
				t.Fatalf("bulk upsert %s: changed %d, %d request entries, %d reconciles; want %d and %d",
					tc.name, len(ids), len(refs), reconcile, tc.wantEntries, tc.wantReconcile)
			}
		}
	})

	t.Run("truncate", func(t *testing.T) {
		for _, bulkOn := range []bool{false, true} {
			seedRequests(t, a, db, "truncate", 2)
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if bulkOn {
				if _, err = tx.Exec(`SET LOCAL tmx.analytics_bulk = 'on'`); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = tx.Exec(`TRUNCATE tmx.requests`); err != nil {
				t.Fatal(err)
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if refs, reconcile := journalCounts(t, a); len(refs) != 0 || reconcile != 1 {
				t.Fatalf("truncate (bulk %v): %d request entries, %d reconciles", bulkOn, len(refs), reconcile)
			}
		}
	})
}

// Each of the billing backfill's three statements journals the rows it changed; one that changes
// more than the limit journals one reconcile.
func TestBackfillBillingJournalsChangedRows(t *testing.T) {
	a, _ := openTestAnalytics(t)
	rl := requestlog.Default()
	db := rl.DB()
	var proxied, ollama, imported string
	for _, q := range []struct {
		dst *string
		sql string
	}{
		{&proxied, `INSERT INTO tmx.requests (ts, outcome, auth_type) VALUES (now(), 'success', 'oauth') RETURNING id::text`},
		{&ollama, `INSERT INTO tmx.requests (ts, outcome, provider, source) VALUES (now(), 'success', 'ollama', 'extern:codex') RETURNING id::text`},
		{&imported, `INSERT INTO tmx.requests (ts, outcome, auth_label, source) VALUES (now(), 'success', 'acct', 'extern:codex') RETURNING id::text`},
	} {
		if err := db.QueryRow(q.sql).Scan(q.dst); err != nil {
			t.Fatal(err)
		}
	}
	clearJournal(t, a)
	rl.BackfillBillingForTest()
	refs, reconcile := journalCounts(t, a)
	want := []string{proxied, ollama, imported}
	sort.Strings(want)
	t.Logf("backfill, one row per statement: %d request entries, %d reconciles", len(refs), reconcile)
	if !equalRefs(refs, want) || reconcile != 0 {
		t.Fatalf("backfill journal: refs %v reconciles %d; want %v and none", refs, reconcile, want)
	}

	// Statement one over the limit: one reconcile; the other two change nothing and add nothing.
	if _, err := db.Exec(`INSERT INTO tmx.requests (ts, outcome, auth_type) SELECT now(), 'success', 'apikey'
		FROM generate_series(1, $1)`, bulkJournalRows+1); err != nil {
		t.Fatal(err)
	}
	clearJournal(t, a)
	rl.BackfillBillingForTest()
	refs, reconcile = journalCounts(t, a)
	t.Logf("backfill, %d rows in statement one: %d request entries, %d reconciles", bulkJournalRows+1, len(refs), reconcile)
	if len(refs) != 0 || reconcile != 1 {
		t.Fatalf("backfill over the limit: %d request entries, %d reconciles; want one reconcile", len(refs), reconcile)
	}
}

// T1 (FLT-1216): a restart opens the request log again, and its billing backfill must not queue
// a full reconcile when its statements match nothing. At 7250e2b97 each statement queued one.
func TestStoreOpenQueuesNoReconcile(t *testing.T) {
	a, _ := openTestAnalytics(t)
	db := requestlog.Default().DB()
	// Rows no startup backfill matches (billing, harness and accounting already filled).
	if _, err := db.Exec(`INSERT INTO tmx.requests (ts, outcome, model, billing, harness, accounting_quality)
		SELECT now(), 'success', 'settled', 'subscription', 'claude-code', 'exact' FROM generate_series(1, 20)`); err != nil {
		t.Fatal(err)
	}
	clearJournal(t, a)
	rl, err := requestlog.Open(context.Background(), os.Getenv("TMX_REQUESTLOG_TEST_DSN"), "tmx", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer rl.Close()
	rl.BackfillBillingForTest() // the backfill Open started, run to the end here
	refs, reconcile := journalCounts(t, a)
	t.Logf("store open: %d request entries, %d reconciles", len(refs), reconcile)
	if reconcile != 0 || len(refs) != 0 {
		t.Fatalf("store open queued %d request entries and %d reconciles; want none", len(refs), reconcile)
	}
}

// oldRequestTriggerSQL is the function 7250e2b97 installed: every bulk update queued a reconcile.
var oldRequestTriggerSQL = `CREATE OR REPLACE FUNCTION ` + schema + `.analytics_journal_requests() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF TG_OP = 'TRUNCATE' OR (TG_OP = 'UPDATE' AND current_setting('tmx.analytics_bulk', true) = 'on') THEN
			INSERT INTO ` + journalTable + ` (kind, ref) VALUES ('requests_truncate', '*');
		ELSIF TG_OP = 'DELETE' THEN
			INSERT INTO ` + journalTable + ` (kind, ref) SELECT 'request', id::text FROM old_rows;
		ELSE
			INSERT INTO ` + journalTable + ` (kind, ref) SELECT 'request', id::text FROM new_rows;
		END IF;
		RETURN NULL;
	END $$`

// Upgrading over the old trigger while writers run: no error, and every statement, before or
// after the switch, journals its rows (or, old style, one reconcile) in its own transaction.
func TestRequestTriggerUpgradeUnderWrites(t *testing.T) {
	a, _ := openTestAnalytics(t)
	db := requestlog.Default().DB()
	ctx := context.Background()
	if _, err := db.Exec(oldRequestTriggerSQL); err != nil {
		t.Fatal(err)
	}
	seedRequests(t, a, db, "upgrade", 400)

	const writers = 4
	var stop atomic.Bool
	var ops, oldStyle, newStyle atomic.Int64
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	// mine reads the journal rows this transaction wrote.
	mine := func(tx *sql.Tx) ([]string, int, error) {
		rows, err := tx.Query(`SELECT kind, ref FROM ` + journalTable + `
			WHERE xmin::text = (pg_current_xact_id()::text::bigint % 4294967296)::text`)
		if err != nil {
			return nil, 0, err
		}
		defer func() { _ = rows.Close() }()
		var refs []string
		reconcile := 0
		for rows.Next() {
			var kind, ref string
			if err = rows.Scan(&kind, &ref); err != nil {
				return nil, 0, err
			}
			if kind == "requests_truncate" {
				reconcile++
			} else {
				refs = append(refs, ref)
			}
		}
		sort.Strings(refs)
		return refs, reconcile, rows.Err()
	}
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				if err := func() error {
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						return err
					}
					defer func() { _ = tx.Rollback() }()
					bulkOn := i%2 == 0
					if bulkOn {
						if _, err = tx.Exec(`SET LOCAL tmx.analytics_bulk = 'on'`); err != nil {
							return err
						}
					}
					// Even turns: a small bulk update of this writer's rows; odd: an ordinary insert.
					var q string
					if bulkOn {
						q = `UPDATE tmx.requests SET error = $1 WHERE id IN (SELECT id FROM tmx.requests
							WHERE model = 'upgrade' AND id % ` + strconv.Itoa(writers) + ` = ` + strconv.Itoa(w) + ` ORDER BY id LIMIT 7) RETURNING id::text`
					} else {
						q = `INSERT INTO tmx.requests (ts, outcome, model, error) VALUES (now(), 'success', 'upgrade-new', $1) RETURNING id::text`
					}
					rows, err := tx.Query(q, fmt.Sprint("w", w, "-", i))
					if err != nil {
						return err
					}
					var ids []string
					for rows.Next() {
						var id string
						if err = rows.Scan(&id); err != nil {
							_ = rows.Close()
							return err
						}
						ids = append(ids, id)
					}
					if err = closeRows(rows); err != nil {
						return err
					}
					sort.Strings(ids)
					refs, reconcile, err := mine(tx)
					if err != nil {
						return err
					}
					switch {
					case bulkOn && reconcile == 1 && len(refs) == 0:
						oldStyle.Add(1)
					case equalRefs(refs, ids) && reconcile == 0 && len(ids) > 0:
						if bulkOn {
							newStyle.Add(1)
						}
					default:
						return fmt.Errorf("writer %d turn %d (bulk %v): changed %v, journaled %v and %d reconciles", w, i, bulkOn, ids, refs, reconcile)
					}
					if err = tx.Commit(); err != nil {
						return err
					}
					ops.Add(1)
					return nil
				}(); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	waitOps := func(n int64) {
		deadline := time.Now().Add(30 * time.Second)
		for ops.Load() < n && len(errs) == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitOps(200)
	before := ops.Load()
	for i := 0; i < 3; i++ { // a restart installs again; repeat to overlap more writes
		if err := installRequestTriggers(ctx, db, "tmx.requests"); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("install over running writers: %v", err)
		}
	}
	waitOps(before + 200)
	stop.Store(true)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	t.Logf("writes: %d committed; bulk statements journaled old style %d, new style %d", ops.Load(), oldStyle.Load(), newStyle.Load())
	if oldStyle.Load() == 0 || newStyle.Load() == 0 {
		t.Fatalf("writes did not span the upgrade: old %d new %d", oldStyle.Load(), newStyle.Load())
	}
	// Every inserted row has its entry in the committed journal.
	var missing int
	if err := db.QueryRow(`SELECT count(*) FROM tmx.requests r WHERE model = 'upgrade-new' AND NOT EXISTS
		(SELECT 1 FROM ` + journalTable + ` j WHERE j.kind = 'request' AND j.ref = r.id::text)`).Scan(&missing); err != nil {
		t.Fatal(err)
	}
	if missing != 0 {
		t.Fatalf("%d inserted rows have no journal entry", missing)
	}
}
