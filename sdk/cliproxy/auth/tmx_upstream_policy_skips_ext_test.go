package auth_test

import "testing"

// tmxSkipAccountRefusalPolicy mirrors the in-package helper for external auth tests: refused and
// disabled credentials never refresh or self-heal until re-enabled (tmx_account_refusal.go).
func tmxSkipAccountRefusalPolicy(t *testing.T) {
	t.Helper()
	t.Skip("tokenmaxx: refused and disabled credentials never refresh or self-heal until re-enabled")
}
