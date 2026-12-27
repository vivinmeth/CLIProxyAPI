package archive

// FLT-1216 F0, review round 2: no exchange is in the analytics mirror while the proxy work it
// owes exists nowhere, whichever backfill copied it and wherever that backfill stopped.

import (
	"context"
	"testing"
	"time"
)

// f0FailProxyQueue makes the archive journal refuse proxy entries for ref (every ref when ref is
// empty) until the returned function lifts it.
func f0FailProxyQueue(t *testing.T, a *Archive, ref string) func() {
	t.Helper()
	lift := func() {
		_, _ = a.db.Exec(`DROP TRIGGER IF EXISTS f0_r3_proxy_fail ON ` + journalTable)
		_, _ = a.db.Exec(`DROP FUNCTION IF EXISTS ` + schema + `.f0_r3_proxy_fail()`)
	}
	lift()
	t.Cleanup(lift)
	if _, err := a.db.Exec(`CREATE FUNCTION ` + schema + `.f0_r3_proxy_fail() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.kind = 'proxy' AND (TG_ARGV[0] = '' OR NEW.ref = TG_ARGV[0]) THEN
				RAISE EXCEPTION 'f0 injected proxy queue failure';
			END IF;
			RETURN NEW;
		END $$`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.Exec(`CREATE TRIGGER f0_r3_proxy_fail BEFORE INSERT ON ` + journalTable +
		` FOR EACH ROW EXECUTE FUNCTION ` + schema + `.f0_r3_proxy_fail('` + ref + `')`); err != nil {
		t.Fatal(err)
	}
	return lift
}

func f0JournalCount(t *testing.T, a *Archive, kind, refLike string) int {
	t.Helper()
	var n int
	if err := a.db.QueryRow(`SELECT count(*) FROM `+journalTable+` WHERE kind = $1 AND ref LIKE $2`, kind, refLike).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A since walk stopped after its first page committed keeps what that page finished, leaves the
// second page's copied exchanges with pending journal entries, and a retry queues the second
// page's session once, without queuing the first page's again.
func TestF0SinceStopAfterOnePageKeepsObligations(t *testing.T) {
	a, an := openTestAnalytics(t)
	ctx := context.Background()
	since := time.Now().Add(-time.Hour)
	total := exchangeReplayPage + 500
	// Old POST exchanges, never journaled: the first page's belong to session a, the rest to b.
	if _, err := a.db.Exec(`INSERT INTO `+schema+`.exchanges (trace_id, ts, finished_at, method, session_id)
		SELECT 'f0-r3-' || lpad(g::text, 6, '0'), now() - interval '3 hours', now() - interval '3 hours', 'POST',
			CASE WHEN g <= $2 THEN 'f0-r3-a' ELSE 'f0-r3-b' END
		FROM generate_series(1, $1::int) g`, total, exchangeReplayPage); err != nil {
		t.Fatal(err)
	}
	lift := f0FailProxyQueue(t, a, "f0-r3-b")
	if _, err := a.AnalyticsBackfillSince(ctx, since); err == nil {
		t.Fatal("the injected proxy queue failure on the second page was not reported")
	}
	var mirrored int
	if err := an.db.QueryRow(`SELECT count(*) FROM exchanges WHERE trace_id LIKE 'f0-r3-%'`).Scan(&mirrored); err != nil {
		t.Fatal(err)
	}
	if mirrored != total {
		t.Fatalf("mirror holds %d of %d exchanges after the stop", mirrored, total)
	}
	if n := f0JournalCount(t, a, "proxy", "f0-r3-a"); n != 1 {
		t.Fatalf("first page's session queued %d times after the stop, want 1", n)
	}
	if n := f0JournalCount(t, a, "exchange", "f0-r3-%"); n != total-exchangeReplayPage {
		t.Fatalf("%d exchange entries pending after the stop, want the second page's %d", n, total-exchangeReplayPage)
	}
	lift()
	if _, err := a.AnalyticsBackfillSince(ctx, since); err != nil {
		t.Fatal(err)
	}
	if a1, b := f0JournalCount(t, a, "proxy", "f0-r3-a"), f0JournalCount(t, a, "proxy", "f0-r3-b"); a1 != 1 || b != 1 {
		t.Fatalf("after the retry: session a queued %d times, b %d times; want 1 and 1", a1, b)
	}
}

// The full backfill queues every proxied session before it copies the exchanges: a failure in
// that queue leaves no exchange in the mirror.
func TestF0FullBackfillQueuesProxyBeforeCopy(t *testing.T) {
	a, an := openTestAnalytics(t)
	ctx := context.Background()
	if _, err := a.db.Exec(`INSERT INTO ` + schema + `.exchanges (trace_id, ts, finished_at, method, session_id)
		VALUES ('f0-r3-full', now() - interval '3 hours', now() - interval '3 hours', 'POST', 'f0-r3-full-session')`); err != nil {
		t.Fatal(err)
	}
	f0FailProxyQueue(t, a, "")
	if _, err := a.AnalyticsBackfill(ctx); err == nil {
		t.Fatal("the injected proxy queue failure was not reported")
	}
	var mirrored int
	if err := an.db.QueryRow(`SELECT count(*) FROM exchanges WHERE trace_id = 'f0-r3-full'`).Scan(&mirrored); err != nil {
		t.Fatal(err)
	}
	if mirrored != 0 {
		t.Fatal("the full backfill copied an exchange before its proxy session was queued")
	}
}
