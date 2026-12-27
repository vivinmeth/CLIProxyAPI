package archive

import (
	"context"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/capture"
	"strings"
	"testing"
	"time"
)

func TestReviewerF0OpenErrorDoesNotExposePassword(t *testing.T) {
	const marker = "synthetic-review-password"
	op := &analyticsOpener{}
	op.attempt(context.Background(), &Archive{}, "postgres://postgres@127.0.0.1:55452/analytics?password="+marker+"&sslmode=invalid")
	got, _ := op.openState()["last_open_error"].(string)
	if strings.Contains(got, marker) {
		t.Fatal("open state exposes synthetic DSN password")
	}
}

func TestReviewerF0SinceCancellationWhileWorkerBusy(t *testing.T) {
	a, an := openTestAnalytics(t)
	an.mu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := a.AnalyticsBackfillSince(ctx, time.Now()); done <- err }()
	select {
	case <-done:
		an.mu.Unlock()
	case <-time.After(time.Second):
		an.mu.Unlock()
		<-done
		t.Fatal("since replay did not honor its canceled request while waiting for the worker lock")
	}
}

func TestReviewerF0UnrelatedTableDoesNotRewriteViews(t *testing.T) {
	a, an := openTestAnalytics(t)
	dsn := f0AnalyticsDSN(t)
	first, err := openAnalytics(context.Background(), a, dsn)
	if err != nil {
		t.Fatal(err)
	}
	_ = first.db.Close()
	mark, since := f0AuditDDL(t, an.db)
	if _, err = an.db.Exec(`CREATE TABLE public.reviewer_unrelated (id integer)`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = an.db.Exec(`DROP TABLE public.reviewer_unrelated`) }()
	start := mark()
	second, err := openAnalytics(context.Background(), a, dsn)
	if err != nil {
		t.Fatal(err)
	}
	_ = second.db.Close()
	for _, stmt := range since(start) {
		if strings.HasPrefix(stmt, "DROP VIEW:") {
			t.Fatal("unrelated table caused a DROP VIEW on an otherwise current schema")
		}
	}
}

func TestReviewerF0SinceRecoversLateSpoolExchange(t *testing.T) {
	a, an := openTestAnalytics(t)
	ctx := context.Background()
	since := time.Now().Add(-time.Hour)
	old := since.Add(-time.Hour)
	// Old process: analytics was down, so a spooled, already-finished exchange gets stored
	// during the outage without any exchange journal entry.
	a.an.Store(nil)
	err := a.storeExchange(ctx, &capture.Exchange{TraceID: "reviewer-late-spool", SessionID: "reviewer-late-session", Method: "POST", URL: "https://example.invalid/v1/messages", StartedAt: old, FinishedAt: old.Add(time.Second), Status: 200, RequestBody: []byte(`{"messages":[]}`), ResponseBody: []byte(`{}`)})
	a.an.Store(an)
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.AnalyticsBackfillSince(ctx, since)
	if err != nil {
		t.Fatal(err)
	}
	if res.Exchanges != 1 {
		t.Fatalf("late spool exchange inserted during outage was not replayed: exchanges=%d", res.Exchanges)
	}
}

func TestReviewerF0FirstBootViewReaderFailsFast(t *testing.T) {
	a, an := openTestAnalytics(t)
	// openTestAnalytics clears state, so the next open must write the missing fingerprint.
	tx, err := an.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.Exec(`SELECT * FROM request_costs LIMIT 0`); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	got, err := openAnalytics(context.Background(), a, f0AnalyticsDSN(t))
	if got != nil {
		_ = got.db.Close()
	}
	if pgCode(err) != "55P03" {
		t.Fatalf("wanted 55P03 while request_costs reader holds lock, got %v", err)
	}
	if time.Since(started) > 5*time.Second {
		t.Fatal("view rewrite did not fail fast")
	}
	var exists bool
	if err = tx.QueryRow(`SELECT to_regclass('request_costs') IS NOT NULL`).Scan(&exists); err != nil || !exists {
		t.Fatalf("view missing after rollback: %v", err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	again, err := openAnalytics(context.Background(), a, f0AnalyticsDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	_ = again.db.Close()
}
