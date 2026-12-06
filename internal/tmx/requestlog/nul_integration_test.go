package requestlog

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// Upstream error text and client-sent fields may hold NUL or invalid UTF-8, which Postgres TEXT
// refuses; one such row used to fail its whole batch (FLT-439).
func TestStoreInsertScrubsNULText(t *testing.T) {
	dsn := os.Getenv("TMX_REQUESTLOG_TEST_DSN")
	if dsn == "" {
		t.Skip("TMX_REQUESTLOG_TEST_DSN not set")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("tmx_nul_test_%d", time.Now().UnixNano())
	store, err := Open(ctx, dsn, schema, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = store.db.Exec("DROP SCHEMA " + schema + " CASCADE")
		store.Close()
	})
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Minute)
	rows := []Row{
		{TS: base, TraceID: "n1", SessionID: "s1", Provider: "codex", Model: "gpt\x00x", AuthID: "a",
			Outcome: OutcomeFailed, StatusCode: 500, Error: "upstream\x00 said \xffno"},
		{TS: base.Add(time.Minute), TraceID: "n2", SessionID: "s1", Provider: "codex", Model: "gpt", AuthID: "a",
			Outcome: OutcomeSuccess, Error: "plain text stays"},
	}
	if err = store.insert(rows); err != nil {
		t.Fatalf("insert: %v", err)
	}
	for trace, want := range map[string][2]string{"n1": {"upstream said �no", "gptx"}, "n2": {"plain text stays", "gpt"}} {
		var errText, model string
		if err = store.db.QueryRow("SELECT error, model FROM "+store.table()+" WHERE trace_id=$1", trace).Scan(&errText, &model); err != nil {
			t.Fatalf("%s: %v", trace, err)
		}
		if errText != want[0] || model != want[1] {
			t.Fatalf("%s stored error %q model %q, want %q %q", trace, errText, model, want[0], want[1])
		}
	}
}
