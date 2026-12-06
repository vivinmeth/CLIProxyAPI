package auth

import "testing"

// tmxSkipAccountRefusalPolicy skips upstream tests that expect a disabled or refused credential
// to keep refreshing or to self-heal: in the fork every account refusal (ToS, Google
// validation, Meta attestation) and every disabled credential stays disabled and unscheduled
// until an operator re-enables it (tmx_account_refusal.go).
func tmxSkipAccountRefusalPolicy(t *testing.T) {
	t.Helper()
	t.Skip("tokenmaxx: refused and disabled credentials never refresh or self-heal until re-enabled")
}
