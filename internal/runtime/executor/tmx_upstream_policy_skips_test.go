package executor

import "testing"

// tmxSkipExecutorRefusalLog skips upstream tests that expect the executor to log a ToS
// suspension: the fork logs it once, in the conductor, when it accepts the disable transition.
func tmxSkipExecutorRefusalLog(t *testing.T) {
	t.Helper()
	t.Skip("tokenmaxx: the conductor logs an account refusal once; the executor does not")
}

// tmxSkipUsageRequestedModel skips upstream tests that expect usage records to carry the
// client's model name: the fork records the model actually sent upstream (Alias keeps the
// client's name; helps/usage_helpers.go).
func tmxSkipUsageRequestedModel(t *testing.T) {
	t.Helper()
	t.Skip("tokenmaxx: usage records carry the upstream model; Alias carries the client's name")
}
