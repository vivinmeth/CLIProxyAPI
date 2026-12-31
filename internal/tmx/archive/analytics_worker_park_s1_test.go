package archive

import (
	"testing"
	"time"
)

// FLT-1279 Sol r4 S1: a session whose size can't be judged stays visible in status for as long
// as it stays unjudged, whatever the error kind: its class in stalled_classes, with the safe
// cause and its count. This file uses only APIs present on f1c69397f, so the same file runs
// there, where it fails (stalled_classes empty). It needs the two throwaway databases
// documented in AGENTS.TMX.md (TMX_REQUESTLOG_TEST_DSN, TMX_ANALYTICS_TEST_DSN).
//
// Sol's trigger: extract 5 messages, set the cap to 3, edit message 2 (4 pending), then make
// the exact-prefix read fail on every pass with SQLSTATE 42P01 (the analytics messages table
// renamed away for the pass), optionally after one pass where it times out.
func TestWorkerUnjudgedSizeStaysInStatus(t *testing.T) {
	for _, firstTimeout := range []bool{false, true} {
		name := "server_errors_only"
		if firstTimeout {
			name = "timeout_then_server_errors"
		}
		t.Run(name, func(t *testing.T) {
			a, an := openTestAnalytics(t)
			t.Cleanup(an.cancel)
			l := defaultWorkerLimits
			an.worker.limits = &l
			ref := parkIngest(t, a, "s1-unjudged", 5)
			parkDrain(t, an, 5)
			l.parkMessages = 3
			l.expensive, l.extended = 100*time.Millisecond, 100*time.Millisecond
			r4IngestEdited(t, a, "s1-unjudged", 5, 2)
			due := func() {
				workerSQL(t, a.db, `UPDATE `+journalTable+` SET not_before=NULL WHERE kind='session' AND ref=$1`, ref)
			}
			// session returns the stalled_classes entry for session, nil when none.
			session := func() map[string]any {
				stalls, _ := parkStatus(t, a)["stalled_classes"].([]map[string]any)
				for _, st := range stalls {
					if st["kind"] == "session" {
						return st
					}
				}
				return nil
			}
			// shows checks the entry names one unjudged ref with cause and passes.
			shows := func(when, cause string, passes int) {
				t.Helper()
				st := session()
				if st == nil {
					t.Fatalf("%s: stalled_classes has no session entry while its size is not judged: %v",
						when, parkStatus(t, a)["stalled_classes"])
				}
				causes, _ := st["size_causes"].([]map[string]any)
				if st["size_unjudged"] != 1 || st["held_units"] != 1 || len(causes) != 1 ||
					causes[0]["cause"] != cause || causes[0]["refs"] != 1 || causes[0]["passes"] != passes {
					t.Fatalf("%s: session entry %v, want held_units 1, size_unjudged 1, size_causes [{cause %s refs 1 passes %d}]",
						when, st, cause, passes)
				}
			}
			passes := 0
			if firstTimeout {
				release := r4Lock(t, an.db, "messages")
				_, err := an.step()
				release()
				if err != nil {
					t.Fatal(err)
				}
				passes++
				shows("after the timeout", "size_read:timeout", passes)
				due()
			}
			for pass := 1; pass <= 5; pass++ { // past 3 deadline deferrals and 3 attempts
				workerSQL(t, an.db, `ALTER TABLE messages RENAME TO s1_hidden_messages`)
				_, err := an.step()
				workerSQL(t, an.db, `ALTER TABLE s1_hidden_messages RENAME TO messages`)
				if err != nil {
					t.Fatal(err)
				}
				passes++
				if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1`, ref); n != 0 {
					t.Fatalf("pass %d: %d failed rows for an unjudged session, want 0", pass, n)
				}
				shows("server-error pass", "size_read:error:42P01", passes)
				due()
			}
			// The reads come back: the verdict (over the cap) parks it and the entry clears.
			parkDrain(t, an, 5)
			if n := workerCount(t, an, `SELECT count(*) FROM failed WHERE ref=$1 AND error='parked:size'`, ref); n != 1 {
				t.Fatalf("after the reads came back: %d parked records, want 1", n)
			}
			if st := session(); st != nil {
				t.Fatalf("session entry still listed after its verdict: %v", st)
			}
			t.Logf("%s: listed for %d unjudged passes with its cause, cleared once parked", name, passes)
		})
	}
}
