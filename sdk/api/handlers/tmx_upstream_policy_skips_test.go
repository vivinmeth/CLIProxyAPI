package handlers

import "testing"

// tmxSkipCodexToClaude skips upstream tests that send a Claude model through the Responses
// entry: the fork refuses Claude models to Codex / Responses clients (handlers_routing_tmx.go).
func tmxSkipCodexToClaude(t *testing.T) {
	t.Helper()
	t.Skip("tokenmaxx: Claude models are not served to Codex / Responses API clients")
}
