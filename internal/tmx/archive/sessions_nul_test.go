package archive

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

// The session row has no savepoint: a NUL in its free text or metadata used to fail the whole
// import (FLT-439). Ids stay exact.
func TestSessionIngestScrubsNULSessionFields(t *testing.T) {
	a, _ := openTestArchive(t)
	ctx := context.Background()
	ts := time.Now().UTC().Truncate(time.Second)
	in := SessionIngest{Harness: "claude-code", ExternalID: "nulsession", StartedAt: &ts,
		Title: "ti\x00tle", CWD: "/w\x00", Project: "p\xff", Metadata: json.RawMessage(`{"k":"v\u0000x","n":1}`),
		Messages: []MessageIngest{{ExternalID: "m1", Seq: 1, Role: "user", TS: &ts, Message: json.RawMessage(`{"role":"user","content":"x"}`)}}}
	res, err := a.IngestSession(ctx, in)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	if res.Inserted != 1 || res.Errors != 0 {
		t.Fatalf("result = %+v", res)
	}
	var title, cwd, project, k string
	var n int
	if err = a.db.QueryRow(`SELECT title, cwd, project, metadata->>'k', (metadata->>'n')::int FROM `+schema+
		`.sessions WHERE id = 'claude-code:nulsession'`).Scan(&title, &cwd, &project, &k, &n); err != nil {
		t.Fatal(err)
	}
	if title != "title" || cwd != "/w" || project != "p�" || k != "v�x" || n != 1 {
		t.Fatalf("stored %q %q %q %q %d", title, cwd, project, k, n)
	}
}
