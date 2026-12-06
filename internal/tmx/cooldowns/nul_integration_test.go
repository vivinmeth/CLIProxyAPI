package cooldowns

import (
	"context"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// Upstream failure text may hold NUL; Postgres refused the event and it went to the deadletter
// file instead of history (FLT-439).
func TestStoreKeepsFailureTextWithNUL(t *testing.T) {
	db, schema := testDB(t)
	s, err := Open(context.Background(), db, schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	now := time.Now().UTC()
	s.ObserveFailure(auth.FailureReport{At: now, AuthID: "nul", HTTPStatus: 429, ErrorCode: "rate\x00limited", Message: "slow\x00 down \xff"})
	s.ObserveFailure(auth.FailureReport{At: now, AuthID: "plain", HTTPStatus: 429, Message: "slow down"})
	waitFor(t, s, "both events written", func() bool { return s.Stats()["written"] == 2 })
	if n := s.Stats()["rejected"]; n != 0 {
		t.Fatalf("%d events rejected", n)
	}
	var code, msg string
	if err = db.QueryRow(`SELECT error_code, message FROM `+schema+`.cooldown_events WHERE auth_id='nul'`).Scan(&code, &msg); err != nil {
		t.Fatal(err)
	}
	if code != "ratelimited" || msg != "slow down �" {
		t.Fatalf("stored %q %q", code, msg)
	}
}
