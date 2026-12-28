package archive

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
)

// Inspect the query sent by ListSessions, independently of how it builds SQL.
// The fixture also checks nullable scanning, the old numeric JSON shape and paging.
func TestListSessionsCounts(t *testing.T) {
	for _, skip := range []bool{false, true} {
		t.Run(fmt.Sprintf("skip=%t", skip), func(t *testing.T) {
			ts := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
			queries := 0
			db := sql.OpenDB(interleaveConnector{query: func(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
				queries++
				if strings.Contains(q, "session_messages") == skip || strings.Contains(q, "count(*)") == skip {
					t.Fatalf("skip=%t query has wrong count shape: %s", skip, q)
				}
				if skip && !strings.Contains(q, "NULL::bigint") {
					t.Fatalf("skipped count must be unknown: %s", q)
				}
				if len(args) != 6 || args[0].Value != "codex" || args[1].Value != "antonmk3" ||
					args[2].Value != time.Unix(0, 0) || args[3].Value != int64(3) || args[4].Value != "" {
					t.Fatalf("listing arguments: %v", args)
				}
				r := &interleaveRows{cols: []string{"id", "harness", "external_id", "harness_version", "machine", "project", "cwd", "title", "via_proxy", "started_at", "ended_at", "metadata", "messages", "updated_at"}}
				for i := 0; i < 3; i++ {
					var count driver.Value = int64(i)
					if skip {
						count = nil
					}
					r.data = append(r.data, []driver.Value{fmt.Sprintf("codex:s%d", i), "codex", fmt.Sprintf("s%d", i), "", "antonmk3", "", "/synthetic", "", nil, nil, nil, []byte(`{}`), count, ts})
				}
				return r, nil
			}})
			t.Cleanup(func() { _ = db.Close() })
			a := &Archive{db: db}
			items, next, err := a.ListSessions(context.Background(), "codex", "antonmk3", time.Unix(0, 0), 2, "", skip)
			if err != nil || len(items) != 2 || queries != 1 {
				t.Fatalf("listing: %v, items=%v, queries=%d", err, items, queries)
			}
			before, id, err := decodeCursor(next)
			if err != nil || !before.Equal(ts) || id != "codex:s1" {
				t.Fatalf("next cursor: %v %s %v", before, id, err)
			}
			for i, item := range items {
				if skip && item.Messages != nil || !skip && (item.Messages == nil || *item.Messages != int64(i)) {
					t.Fatalf("skip=%t messages=%v", skip, item.Messages)
				}
			}
			body, err := json.Marshal(items[0])
			countJSON := "0"
			if skip {
				countJSON = "null"
			}
			want := `{"id":"codex:s0","harness":"codex","external_id":"s0","harness_version":"","machine":"antonmk3","project":"","cwd":"/synthetic","title":"","via_proxy":null,"started_at":null,"ended_at":null,"metadata":{},"messages":` + countJSON + `,"updated_at":"2026-12-28T10:00:00Z"}`
			if err != nil || string(body) != want {
				t.Fatalf("summary JSON: %s (%v), want %s", body, err, want)
			}
		})
	}
}

// Only the documented throwaway TMX_REQUESTLOG_TEST_DSN is used. A million synthetic
// messages make PostgreSQL's count subplan visible without reading any live archive.
func TestListSessionsLargeCounts(t *testing.T) {
	a, _ := openTestArchive(t)
	ctx := context.Background()
	if _, err := a.db.ExecContext(ctx, `INSERT INTO `+schema+`.sessions (id, harness, external_id, machine)
		SELECT 'codex:large-' || n, 'codex', 'large-' || n, 'antonmk3' FROM generate_series(1, 1001) n`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.db.ExecContext(ctx, `INSERT INTO `+schema+`.session_messages (session_id, external_id, seq, message)
		SELECT 'codex:large-' || (1 + (n - 1) / 1000), 'm-' || n, n, 'synthetic'
		FROM generate_series(1, 1000000) n`); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"sessions", "session_messages"} {
		if _, err := a.db.ExecContext(ctx, `ANALYZE `+schema+`.`+table); err != nil {
			t.Fatal(err)
		}
	}
	counted, next, err := a.ListSessions(ctx, "codex", "antonmk3", time.Unix(0, 0), 1000, "", false)
	if err != nil || len(counted) != 1000 || next == "" {
		t.Fatalf("counted listing: len=%d next=%q err=%v", len(counted), next, err)
	}
	for _, s := range counted {
		want := int64(1000)
		if s.ID == "codex:large-1001" {
			want = 0
		}
		if s.Messages == nil || *s.Messages != want {
			t.Fatalf("%s count=%v, want %d", s.ID, s.Messages, want)
		}
	}
	skipped, skippedNext, err := a.ListSessions(ctx, "codex", "antonmk3", time.Unix(0, 0), 1000, "", true)
	if err != nil || skippedNext != next || len(skipped) != len(counted) {
		t.Fatalf("skipped listing: len=%d next=%q err=%v", len(skipped), skippedNext, err)
	}
	for i := range counted {
		counted[i].Messages = nil
	}
	if !reflect.DeepEqual(counted, skipped) {
		t.Fatal("metadata or nullable counts differ")
	}
	for _, skip := range []bool{false, true} {
		rows, err := a.db.QueryContext(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+sessionListQuery(skip),
			"codex", "antonmk3", time.Unix(0, 0), 1001, "", time.Unix(0, 0))
		if err != nil {
			t.Fatal(err)
		}
		var lines []string
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				_ = rows.Close()
				t.Fatal(err)
			}
			lines = append(lines, line)
		}
		err = rows.Err()
		_ = rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		plan := strings.Join(lines, "\n")
		if strings.Contains(plan, "session_messages") == skip || strings.Contains(plan, "SubPlan") == skip {
			t.Fatalf("skip=%t has wrong PostgreSQL plan:\n%s", skip, plan)
		}
		t.Logf("skip=%t, 1001 sessions / 1000000 messages:\n%s", skip, plan)
	}
}
