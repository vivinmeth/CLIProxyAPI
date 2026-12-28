package archive

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/requestlog"
)

func usageMsg(id string, seq int64, ts time.Time, usage string) MessageIngest {
	m := MessageIngest{ExternalID: id, Seq: seq, Role: "assistant", TS: &ts, Model: "claude-opus-5-5",
		Message: json.RawMessage(`{"role":"assistant","content":"x"}`)}
	if usage != "" {
		m.Usage = json.RawMessage(usage)
	}
	return m
}

const u1 = `{"provider":"anthropic","model":"claude-opus-5-5","uncached_input":10,"cache_write":100,"cache_write_1h":60,"output":5}`

// Usage is written with the archive change; only turns from the session's first proxied call on
// are shadowed; a message whose usage moved loses its old row; messages without ids get keys of
// their own.
func TestImportedUsageRows(t *testing.T) {
	a, rl := openTestArchive(t)
	ctx := context.Background()
	t0 := time.Date(2026, 10, 20, 10, 0, 0, 0, time.UTC)
	// The proxy served this session from 10:30.
	if _, err := rl.DB().Exec(`INSERT INTO tmx.requests (ts, outcome, source, session_id) VALUES ($1, 'success', $2, 'mixed')`,
		t0.Add(30*time.Minute), requestlog.SourceProxy); err != nil {
		t.Fatal(err)
	}
	via := true
	in := SessionIngest{Harness: "claude-code", ExternalID: "mixed", ViaProxy: &via, Messages: []MessageIngest{
		usageMsg("direct", 1, t0.Add(10*time.Minute), u1),
		usageMsg("proxied", 2, t0.Add(40*time.Minute), u1),
		usageMsg("", 3, t0.Add(41*time.Minute), u1),
		usageMsg("", 4, t0.Add(42*time.Minute), u1),
	}}
	res, err := a.IngestSession(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if res.UsageRows != 4 {
		t.Fatalf("usage rows = %d", res.UsageRows)
	}
	rows := map[string]bool{}
	r, err := rl.DB().Query(`SELECT import_ref, shadowed FROM tmx.requests WHERE import_ref IS NOT NULL`)
	if err != nil {
		t.Fatal(err)
	}
	for r.Next() {
		var ref string
		var sh bool
		_ = r.Scan(&ref, &sh)
		rows[ref] = sh
	}
	_ = r.Close()
	if len(rows) != 4 || rows["claude-code:mixed#direct"] || !rows["claude-code:mixed#proxied"] ||
		!rows["claude-code:mixed#seq-3"] || !rows["claude-code:mixed#seq-4"] {
		t.Fatalf("rows = %v", rows)
	}
	var w1h int64
	if err = rl.DB().QueryRow(`SELECT cache_write_1h FROM tmx.requests WHERE import_ref = 'claude-code:mixed#direct'`).Scan(&w1h); err != nil || w1h != 60 {
		t.Fatalf("cache_write_1h = %d %v", w1h, err)
	}

	// Re-import mid-response: the usage moved from "proxied" to a later chunk.
	in.Messages[1].Usage = nil
	in.Messages = append(in.Messages, usageMsg("later", 5, t0.Add(43*time.Minute), u1))
	if res, err = a.IngestSession(ctx, in); err != nil {
		t.Fatal(err)
	}
	var n int
	_ = rl.DB().QueryRow(`SELECT count(*) FROM tmx.requests WHERE import_ref = 'claude-code:mixed#proxied'`).Scan(&n)
	if n != 0 || res.UsageRemoved != 1 {
		t.Fatalf("stale row left: %d (removed %d)", n, res.UsageRemoved)
	}

	// Reshadow fixes rows written under the old whole-session rule.
	if _, err = rl.DB().Exec(`UPDATE tmx.requests SET shadowed = true WHERE import_ref IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
	if fixed, errR := a.Reshadow(ctx); errR != nil || fixed != 1 {
		t.Fatalf("reshadowed %d (%v)", fixed, errR)
	}
}

// Archive and usage commit together: a usage write that fails rolls the ingest back.
func TestImportUsageSharesTheTransaction(t *testing.T) {
	a, rl := openTestArchive(t)
	ctx := context.Background()
	if !a.usageInArchiveDB(ctx, rl) {
		t.Fatal("test request log should share the archive database")
	}
	if _, err := rl.DB().Exec(`ALTER TABLE tmx.requests ADD CONSTRAINT tmp_no_big CHECK (uncached_input < 1000000)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = rl.DB().Exec(`ALTER TABLE tmx.requests DROP CONSTRAINT IF EXISTS tmp_no_big`) })
	ts := time.Date(2026, 10, 20, 10, 0, 0, 0, time.UTC)
	in := SessionIngest{Harness: "claude-code", ExternalID: "atomic", Messages: []MessageIngest{
		usageMsg("m1", 1, ts, `{"provider":"anthropic","model":"claude-opus-5-5","uncached_input":5000000,"output":1}`)}}
	if _, err := a.IngestSession(ctx, in); err == nil {
		t.Fatal("ingest succeeded despite the usage write failing")
	}
	var n int
	_ = a.db.QueryRow(`SELECT count(*) FROM ` + schema + `.sessions WHERE id = 'claude-code:atomic'`).Scan(&n)
	if n != 0 {
		t.Fatal("archive committed without its usage rows")
	}
}

// A re-sent message whose only change is its usage counts as updated, not unchanged.
func TestResendWithChangedUsageCountsAsUpdated(t *testing.T) {
	a, _ := openTestArchive(t)
	ctx := context.Background()
	ts := time.Date(2026, 10, 20, 10, 0, 0, 0, time.UTC)
	in := SessionIngest{Harness: "claude-code", ExternalID: "resend", Messages: []MessageIngest{usageMsg("m1", 1, ts, u1)}}
	if _, err := a.IngestSession(ctx, in); err != nil {
		t.Fatal(err)
	}
	if res, err := a.IngestSession(ctx, in); err != nil || res.Unchanged != 1 || res.Updated != 0 {
		t.Fatalf("identical re-send = %+v %v", res, err)
	}
	in.Messages[0].Usage = json.RawMessage(`{"provider":"anthropic","model":"claude-opus-5-5","uncached_input":11,"output":5}`)
	if res, err := a.IngestSession(ctx, in); err != nil || res.Updated != 1 || res.Unchanged != 0 {
		t.Fatalf("usage-only change = %+v %v", res, err)
	}
}

// Subagent sessions ("<parent>:<agent>") reach the proxy under the parent's id: their usage is
// shadowed from the parent's first proxied call, at ingest and by Reshadow.
func TestSubagentUsageShadowedByParent(t *testing.T) {
	a, rl := openTestArchive(t)
	ctx := context.Background()
	t0 := time.Date(2026, 10, 20, 11, 0, 0, 0, time.UTC)
	if _, err := rl.DB().Exec(`INSERT INTO tmx.requests (ts, outcome, source, session_id) VALUES ($1, 'success', $2, 'parent-1')`,
		t0, requestlog.SourceProxy); err != nil {
		t.Fatal(err)
	}
	via := true
	in := SessionIngest{Harness: "claude-code", ExternalID: "parent-1:agent-a", ViaProxy: &via,
		Messages: []MessageIngest{usageMsg("s1", 1, t0.Add(time.Minute), u1)}}
	if _, err := a.IngestSession(ctx, in); err != nil {
		t.Fatal(err)
	}
	var sh bool
	if err := rl.DB().QueryRow(`SELECT shadowed FROM tmx.requests WHERE import_ref = 'claude-code:parent-1:agent-a#s1'`).Scan(&sh); err != nil || !sh {
		t.Fatalf("subagent row shadowed = %v (%v)", sh, err)
	}
	if _, err := rl.DB().Exec(`UPDATE tmx.requests SET shadowed = false WHERE import_ref IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
	if n, err := a.Reshadow(ctx); err != nil || n != 1 {
		t.Fatalf("reshadow = %d %v", n, err)
	}
}

// Imported usage keeps its account (auth_id + auth_label) and billing; bad billing is refused.
func TestImportAccountAndBilling(t *testing.T) {
	a, rl := openTestArchive(t)
	ctx := context.Background()
	ts := time.Date(2026, 10, 21, 9, 0, 0, 0, time.UTC)
	in := SessionIngest{Harness: "nanx-app", ExternalID: "acct", Messages: []MessageIngest{
		usageMsg("m1", 1, ts, `{"provider":"openai","model":"gpt-5.5","account":"openai:iam","billing":"subscription","uncached_input":5,"output":1}`),
		usageMsg("m2", 2, ts, `{"provider":"soa-ollama","model":"qwen","uncached_input":5,"output":1}`),
	}}
	if _, err := a.IngestSession(ctx, in); err != nil {
		t.Fatal(err)
	}
	var id, label, billing string
	if err := rl.DB().QueryRow(`SELECT auth_id, auth_label, billing FROM tmx.requests WHERE import_ref = 'nanx-app:acct#m1'`).Scan(&id, &label, &billing); err != nil ||
		id != "openai:iam" || label != "openai:iam" || billing != "subscription" {
		t.Fatalf("m1 = %q %q %q %v", id, label, billing, err)
	}
	if err := rl.DB().QueryRow(`SELECT billing FROM tmx.requests WHERE import_ref = 'nanx-app:acct#m2'`).Scan(&billing); err != nil || billing != "local" {
		t.Fatalf("ollama billing = %q %v", billing, err)
	}
	in.Messages[0].Usage = json.RawMessage(`{"provider":"openai","model":"gpt-5.5","billing":"prepaid"}`)
	// Refused alone: listed, and its stored version (billing subscription) is kept.
	if res, err := a.IngestSession(ctx, in); err != nil || res.Errors != 1 || len(res.Rejected) != 1 || res.Rejected[0].ExternalID != "m1" {
		t.Fatalf("unknown billing: %+v %v", res, err)
	}
	if err := rl.DB().QueryRow(`SELECT billing FROM tmx.requests WHERE import_ref = 'nanx-app:acct#m1'`).Scan(&billing); err != nil || billing != "subscription" {
		t.Fatalf("m1 after refused re-send = %q %v", billing, err)
	}
}

// Listing pages through every session with the next cursor, none twice, none skipped.
func TestListSessionsPages(t *testing.T) {
	a, _ := openTestArchive(t)
	ctx := context.Background()
	ts := time.Date(2026, 10, 21, 9, 0, 0, 0, time.UTC)
	for i := 0; i < 7; i++ {
		if _, err := a.IngestSession(ctx, SessionIngest{Harness: "nanx-app", ExternalID: fmt.Sprintf("p%d", i), Machine: "sonofanton",
			StartedAt: &ts, Messages: []MessageIngest{usageMsg("m", 1, ts, "")}}); err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	cursor, pages := "", 0
	for {
		items, next, err := a.ListSessions(ctx, "nanx-app", "sonofanton", time.Unix(0, 0), 3, cursor, false)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, s := range items {
			if seen[s.ID] {
				t.Fatalf("%s listed twice", s.ID)
			}
			seen[s.ID] = true
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if len(seen) != 7 || pages != 3 {
		t.Fatalf("listed %d sessions in %d pages", len(seen), pages)
	}
	if _, _, err := a.ListSessions(ctx, "", "", time.Unix(0, 0), 3, "not-a-cursor", false); !errors.Is(err, ErrBadCursor) {
		t.Fatalf("bad cursor = %v", err)
	}
}
