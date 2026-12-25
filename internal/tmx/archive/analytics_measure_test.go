package archive

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/requestlog"
)

// FLT-1216 measurements on a throwaway Postgres, opt-in (TMX_ANALYTICS_MEASURE=1): they load
// tens or hundreds of thousands of rows. TMX_ANALYTICS_MEASURE_ROWS sets the reconcile table size
// (default 200000).

func measureOn(t *testing.T) {
	t.Helper()
	if os.Getenv("TMX_ANALYTICS_MEASURE") != "1" {
		t.Skip("TMX_ANALYTICS_MEASURE=1 not set")
	}
}

// insertWideRequests inserts n rows with prod-like widths and clears the journal they queued.
func insertWideRequests(t *testing.T, a *Archive, n int) {
	t.Helper()
	db := requestlog.Default().DB()
	for done := 0; done < n; done += 50000 {
		k := min(50000, n-done)
		if _, err := db.Exec(`INSERT INTO tmx.requests (ts, request_id, trace_id, session_id, provider, executor,
			model, alias, response_model, auth_id, auth_label, auth_type, api_key_hash, client_ip, user_agent,
			stream, outcome, status_code, latency_ms, ttft_ms, input_tokens, output_tokens, cached_tokens,
			cache_read, total_tokens, uncached_input, harness, client_mode, billing, accounting_quality)
			SELECT now() - g * interval '1 second', md5('r' || g), md5('t' || g), md5('s' || (g / 40)), 'anthropic', 'claude',
			'claude-opus-5-5', 'opus', 'claude-opus-5-5', 'acct-' || (g % 7), 'a***@example.com', 'oauth', md5('k' || (g % 30)),
			'10.0.0.' || (g % 200), 'claude-cli/2.1.300 (external, cli) node/24.0.0 linux x64', true, 'success', 200,
			1000 + g % 9000, 300 + g % 700, 20000 + g % 90000, 500 + g % 4000, 15000, 15000, 40000 + g % 90000,
			5000 + g % 1000, 'claude-code', 'cli', 'subscription', 'exact'
			FROM generate_series(1, $1) g`, k); err != nil {
			t.Fatal(err)
		}
	}
	clearJournal(t, a)
}

// How fast the worker drains the per-row entries a large pricing pass now journals: N rows priced
// in 2,000-row statements, then step() back to back, as run() loops while there is more.
func TestMeasurePricingBacklogDrain(t *testing.T) {
	measureOn(t)
	a, an := openTestAnalytics(t)
	rl := requestlog.Default()
	ctx := context.Background()
	const n = 50000
	if _, err := rl.DB().Exec(`INSERT INTO tmx.requests (ts, outcome, provider, model, uncached_input, total_tokens)
		SELECT now(), 'success', 'anthropic', 'claude-opus-5-5', 1000000, 1000000 FROM generate_series(1, $1)`, n); err != nil {
		t.Fatal(err)
	}
	drainAll := func() (int, time.Duration) {
		start := time.Now()
		steps := 0
		for {
			more, err := an.step()
			if err != nil {
				t.Fatal(err)
			}
			steps++
			if !more {
				return steps, time.Since(start)
			}
		}
	}
	steps, took := drainAll() // the inserts' own entries
	t.Logf("insert backlog: %d entries drained in %d steps, %s", n, steps, took.Round(time.Millisecond))

	start := time.Now()
	priced, err := rl.PricePending(ctx, false)
	if err != nil || priced != n {
		t.Fatalf("priced %d (%v)", priced, err)
	}
	pricing := time.Since(start)
	var perRow, reconcile int
	_ = a.db.QueryRow(`SELECT count(*) FILTER (WHERE kind = 'request'), count(*) FILTER (WHERE kind = 'requests_truncate')
		FROM `+journalTable).Scan(&perRow, &reconcile)
	if perRow != n || reconcile != 0 {
		t.Fatalf("journal after pricing: %d request entries, %d reconciles", perRow, reconcile)
	}
	steps, took = drainAll()
	if left := count(t, an, `SELECT count(*) FROM requests WHERE cost_usd IS NULL`); left != 0 {
		t.Fatalf("%d analytics rows still unpriced", left)
	}
	t.Logf("pricing pass: %d rows in %d statements, %s; journal %d request entries, %d reconciles",
		n, (n+1999)/2000, pricing.Round(time.Millisecond), perRow, reconcile)
	t.Logf("drain: %d entries in %d steps, %s = %.0f entries/s (%.0f/min)", n, steps, took.Round(time.Millisecond),
		float64(n)/took.Seconds(), float64(n)/took.Minutes())
}

// reconcileAllRequests rows/min (the 7250e2b97 code, unchanged by P1): into an empty copy, then
// again over a full one (every row an ON CONFLICT update, the prod case).
func TestMeasureReconcileRate(t *testing.T) {
	measureOn(t)
	a, an := openTestAnalytics(t)
	n := 200000
	if v, err := strconv.Atoi(os.Getenv("TMX_ANALYTICS_MEASURE_ROWS")); err == nil && v > 0 {
		n = v
	}
	insertWideRequests(t, a, n)
	ctx := context.Background()
	for _, pass := range []string{"empty copy", "full copy"} {
		start := time.Now()
		got, err := an.reconcileAllRequests(ctx)
		took := time.Since(start)
		if err != nil || got != n {
			t.Fatalf("%s: reconciled %d (%v)", pass, got, err)
		}
		t.Logf("reconcile, %s: %d rows in %s = %.0f rows/min", pass, n, took.Round(time.Millisecond), float64(n)/took.Minutes())
	}
	if c := count(t, an, `SELECT count(*) FROM requests`); c != n {
		t.Fatalf("analytics copy has %d rows", c)
	}
}
