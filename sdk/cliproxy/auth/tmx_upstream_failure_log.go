package auth

import (
	"context"
	"strings"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// tmxUpstreamFailureLogModel names the model an upstream failure log line
// reports (FLT-570). The conductor passes its execution candidate, which for
// Antigravity is the alias target before the executor picks the thinking
// variant; the request actually went out as the variant recorded on the attempt.
// On 2026-12-10 the log said gemini-4-neon-xhigh for a request sent as
// gemini-4-neon-high, and the cooldown (keyed to the variant sent) looked
// misplaced. Name the variant sent, and keep the candidate beside it.
func tmxUpstreamFailureLogModel(ctx context.Context, candidate string) string {
	sent := strings.TrimSpace(cliproxyexecutor.UpstreamAttemptModel(ctx))
	if sent == "" || strings.EqualFold(sent, strings.TrimSpace(candidate)) {
		return candidate
	}
	if strings.TrimSpace(candidate) == "" {
		return sent
	}
	return sent + " candidate=" + candidate
}
