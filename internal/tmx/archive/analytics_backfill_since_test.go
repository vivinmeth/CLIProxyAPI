package archive

// FLT-1216 F0: POST /tmx/analytics/backfill?since= queues only what the archive changed at or
// after since, and leaves failed entries and the trigram indexes alone. Real Postgres (see
// analytics_test.go).

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestF0BackfillSinceQueuesOnlyRecentChanges(t *testing.T) {
	a, an := openTestAnalytics(t)
	ctx := context.Background()
	ts := time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC)
	for _, id := range []string{"f0-old", "f0-new"} {
		in := SessionIngest{Harness: "claude-code", ExternalID: id, Machine: "antonmk3", StartedAt: &ts,
			Messages: []MessageIngest{{ExternalID: "m1", Seq: 1, Role: "user", TS: &ts,
				Message: json.RawMessage(`{"role":"user","content":"` + id + `"}`)}}}
		if _, err := a.IngestSession(ctx, in); err != nil {
			t.Fatal(err)
		}
	}
	res, err := a.IngestPrompts(ctx, PromptBatch{Machine: "antonmk3", Harness: "claude-code", File: "~/.claude/history.jsonl",
		Lines: []PromptLine{
			{Raw: strp(`{"display":"old prompt","pastedContents":{},"timestamp":1766739600000,"project":"/repos/fleet"}`), LineNo: 1},
			{Raw: strp(`{"display":"new prompt","pastedContents":{},"timestamp":1766743200000,"project":"/repos/fleet"}`), LineNo: 2},
		}})
	if err != nil || len(res.Results) != 2 {
		t.Fatalf("prompts = %+v %v", res, err)
	}
	oldPrompt, newPrompt := res.Results[0].ID, res.Results[1].ID
	drain(t, an)

	since := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	before := since.Add(-24 * time.Hour)
	for _, q := range []struct {
		sql string
		arg any
	}{
		{`UPDATE ` + schema + `.sessions SET updated_at = $1 WHERE id = 'claude-code:f0-old'`, before},
		{`UPDATE ` + schema + `.prompt_history SET ingested_at = $1 WHERE id = '` + oldPrompt + `'`, before},
		{`UPDATE ` + schema + `.sessions SET updated_at = $1 WHERE id = 'claude-code:f0-new'`, since}, // at since: included
	} {
		if _, err = a.db.Exec(q.sql, q.arg); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = an.db.Exec(`INSERT INTO failed (journal_id, kind, ref, error) VALUES (987654321, 'session', 'claude-code:f0-failed', 'boom')`); err != nil {
		t.Fatal(err)
	}
	var trgmBefore int
	if err = an.db.QueryRow(`SELECT count(*) FROM pg_class WHERE relname IN ('items_text_ts_trgm_idx', 'items_prose_ts_trgm_idx')`).Scan(&trgmBefore); err != nil || trgmBefore != 2 {
		t.Fatalf("trigram indexes before = %d %v", trgmBefore, err)
	}
	if _, err = a.db.Exec(`DELETE FROM ` + journalTable); err != nil {
		t.Fatal(err)
	}

	got, err := a.AnalyticsBackfillSince(ctx, since)
	if err != nil {
		t.Fatal(err)
	}
	if got.Sessions != 1 || got.Prompts != 1 || got.Since == "" {
		t.Fatalf("result = %+v, want 1 session and 1 prompt since %s", got, since)
	}
	var queued []string
	rows, err := a.db.Query(`SELECT kind || ':' || ref FROM ` + journalTable + ` ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s string
		if err = rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		queued = append(queued, s)
	}
	_ = rows.Close()
	want := []string{"session:claude-code:f0-new", "prompt:" + newPrompt}
	if strings.Join(queued, ",") != strings.Join(want, ",") {
		t.Fatalf("queued %v, want %v (old session and prompt %s must stay out)", queued, want, oldPrompt)
	}
	var failed, trgmAfter int
	var trgmState string
	if err = an.db.QueryRow(`SELECT count(*) FROM failed WHERE journal_id = 987654321`).Scan(&failed); err != nil || failed != 1 {
		t.Fatalf("failed rows = %d %v: a since replay must leave them", failed, err)
	}
	if err = an.db.QueryRow(`SELECT count(*) FROM pg_class WHERE relname IN ('items_text_ts_trgm_idx', 'items_prose_ts_trgm_idx')`).Scan(&trgmAfter); err != nil || trgmAfter != 2 {
		t.Fatalf("trigram indexes after = %d %v: a since replay must not drop them", trgmAfter, err)
	}
	if trgmState, err = an.getState(ctx, "trgm_index"); err != nil || trgmState == "pending" {
		t.Fatalf("trgm_index state = %q %v", trgmState, err)
	}
}
