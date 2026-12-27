package archive

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/capture"
)

func TestReviewerR2ReplayNonemptyCancellation(t *testing.T) {
	a, an := openTestAnalytics(t)
	refs := [][2]string{{"session", "reviewer-r2-cancel"}}
	an.mu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- an.replayJournal(ctx, refs) }()
	select {
	case err := <-done:
		an.mu.Unlock()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected request deadline, got %v", err)
		}
	case <-time.After(time.Second):
		an.mu.Unlock()
		<-done
		t.Fatal("nonempty replay waited past cancellation for worker lock")
	}
	var n int
	if err := a.db.QueryRow(`SELECT count(*) FROM ` + journalTable + ` WHERE ref = 'reviewer-r2-cancel'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("canceled replay queued entries: %d, err %v", n, err)
	}
}

func TestReviewerR2SinceRetryAfterProxyQueueFailure(t *testing.T) {
	a, an := openTestAnalytics(t)
	ctx := context.Background()
	since := time.Now().Add(-time.Hour)
	old := since.Add(-time.Hour)
	a.an.Store(nil)
	err := a.storeExchange(ctx, &capture.Exchange{TraceID: "reviewer-r2-old", SessionID: "reviewer-r2-session", Method: "POST", URL: "https://example.invalid/v1/messages", StartedAt: old, FinishedAt: old.Add(time.Second), Status: 200, RequestBody: []byte(`{"messages":[]}`), ResponseBody: []byte(`{}`)})
	a.an.Store(an)
	if err != nil {
		t.Fatal(err)
	}
	cleanup := func() {
		_, _ = a.db.Exec(`DROP TRIGGER IF EXISTS reviewer_r2_proxy_fail ON ` + journalTable)
		_, _ = a.db.Exec(`DROP FUNCTION IF EXISTS tmx_archive.reviewer_r2_proxy_fail()`)
	}
	t.Cleanup(cleanup)
	if _, err = a.db.Exec(`CREATE FUNCTION tmx_archive.reviewer_r2_proxy_fail() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.kind = 'proxy' THEN RAISE EXCEPTION 'reviewer injected queue failure'; END IF; RETURN NEW; END $$;
		CREATE TRIGGER reviewer_r2_proxy_fail BEFORE INSERT ON ` + journalTable + ` FOR EACH ROW EXECUTE FUNCTION tmx_archive.reviewer_r2_proxy_fail()`); err != nil {
		t.Fatal(err)
	}
	if _, err = a.AnalyticsBackfillSince(ctx, since); err == nil {
		t.Fatal("injected queue failure was not observed")
	}
	var mirrored int
	if err = an.db.QueryRow(`SELECT count(*) FROM exchanges WHERE trace_id = 'reviewer-r2-old'`).Scan(&mirrored); err != nil || mirrored != 1 {
		t.Fatalf("failure did not occur after mirroring: %d, %v", mirrored, err)
	}
	cleanup()
	res, err := a.AnalyticsBackfillSince(ctx, since)
	if err != nil {
		t.Fatal(err)
	}
	var queued int
	if err = a.db.QueryRow(`SELECT count(*) FROM ` + journalTable + ` WHERE kind = 'proxy' AND ref = 'reviewer-r2-session'`).Scan(&queued); err != nil {
		t.Fatal(err)
	}
	if queued != 1 {
		t.Fatalf("successful retry lost proxy obligation: queued=%d, exchanges=%d, proxy=%d", queued, res.Exchanges, res.Proxy)
	}
}

func TestReviewerR2ViewOfViewStar(t *testing.T) {
	_, an := openTestAnalytics(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = an.db.Exec(`DROP VIEW IF EXISTS reviewer_r2_upper, reviewer_r2_lower; DROP TABLE IF EXISTS reviewer_r2_src; DELETE FROM state WHERE key = 'ddl_views:reviewer_r2'`)
	})
	g := newViewGroup("ddl_views:reviewer_r2", []string{
		`CREATE TABLE IF NOT EXISTS reviewer_r2_src (a integer)`,
		`DROP VIEW IF EXISTS reviewer_r2_upper, reviewer_r2_lower`,
		`CREATE VIEW reviewer_r2_lower AS SELECT * FROM reviewer_r2_src`,
		`CREATE VIEW reviewer_r2_upper AS SELECT * FROM reviewer_r2_lower`,
	})
	if err := g.apply(ctx, an.db); err != nil {
		t.Fatal(err)
	}
	if _, err := an.db.Exec(`ALTER TABLE reviewer_r2_src ADD COLUMN b text`); err != nil {
		t.Fatal(err)
	}
	if err := g.apply(ctx, an.db); err != nil {
		t.Fatal(err)
	}
	var cols string
	if err := an.db.QueryRow(`SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'reviewer_r2_upper'::regclass AND attnum > 0 AND NOT attisdropped`).Scan(&cols); err != nil || cols != "a,b" {
		t.Fatalf("nested SELECT * view columns %q, want a,b, err %v", cols, err)
	}
}
