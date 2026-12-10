package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

// FLT-570 replays the 2026-12-10 prod shape with a fake upstream: the FLT-195
// alias maps gemini-4-neon to gemini-4-neon-xhigh, the client asks for thinking
// level HIGH, and the Antigravity executor sends gemini-4-neon-high.
const (
	flt570Provider   = "antigravity"
	flt570RouteModel = "gemini-4-neon"
	flt570AliasModel = "gemini-4-neon-xhigh"
	flt570SentModel  = "gemini-4-neon-high"
	// Body copied from the prod error log of request e3a1d831.
	flt570EntityNotFoundBody = `{ "error": { "code": 404, "message": "Requested entity was not found.", "status": "NOT_FOUND" } }`
)

var flt570HighThinkingBody = []byte(`{"contents":[{"role":"user","parts":[{"text":"hello"}]}],"generationConfig":{"thinkingConfig":{"includeThoughts":true,"thinkingLevel":"HIGH"}}}`)

// flt570Fixture registers one Antigravity credential whose catalog lists the
// gemini-4-neon high and xhigh variants, and the prod alias. failure decides
// each attempt's upstream error; nil means the fake upstream answers 200.
func flt570Fixture(t *testing.T, failure func(call int) error) (*Manager, *Auth, *int) {
	t.Helper()
	withQuotaCooldownEnabled(t)
	if errShutdown := kvstore.ShutdownLocal(); errShutdown != nil {
		t.Fatalf("ShutdownLocal(): %v", errShutdown)
	}
	t.Cleanup(func() {
		if errShutdown := kvstore.ShutdownLocal(); errShutdown != nil {
			t.Errorf("ShutdownLocal() cleanup: %v", errShutdown)
		}
	})

	ctx := context.Background()
	manager := NewManager(nil, &RoundRobinSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetOAuthModelAlias(map[string][]internalconfig.OAuthModelAlias{
		flt570Provider: {{Name: flt570AliasModel, Alias: flt570RouteModel, Fork: true}},
	})

	calls := 0
	attempt := func(attemptCtx context.Context, auth *Auth, req cliproxyexecutor.Request) error {
		calls++
		if req.Model != flt570AliasModel {
			t.Fatalf("executor got model %q, want alias target %q", req.Model, flt570AliasModel)
		}
		selected := SelectAntigravityModel(attemptCtx, auth, req.Model, "high", nil)
		if selected.ID != flt570SentModel {
			t.Fatalf("SelectAntigravityModel(%q, high) = %q, want %q", req.Model, selected.ID, flt570SentModel)
		}
		if errCheck := CheckAntigravityTargetModel(attemptCtx, auth, selected.ID, time.Now(), false); errCheck != nil {
			return RejectAntigravityTarget(errCheck)
		}
		cliproxyexecutor.SetUpstreamAttemptModel(attemptCtx, selected.ID)
		cliproxyexecutor.MarkUpstreamAttempt(attemptCtx)
		if failure != nil {
			return failure(calls)
		}
		return nil
	}
	manager.RegisterExecutor(scriptedFailoverExecutor{
		provider: flt570Provider,
		execute: func(attemptCtx context.Context, auth *Auth, req cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
			if errAttempt := attempt(attemptCtx, auth, req); errAttempt != nil {
				return cliproxyexecutor.Response{}, errAttempt
			}
			return cliproxyexecutor.Response{Payload: []byte("ok")}, nil
		},
		stream: func(attemptCtx context.Context, auth *Auth, req cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
			if errAttempt := attempt(attemptCtx, auth, req); errAttempt != nil {
				return nil, errAttempt
			}
			ch := make(chan cliproxyexecutor.StreamChunk, 1)
			ch <- cliproxyexecutor.StreamChunk{Payload: []byte("ok")}
			close(ch)
			return &cliproxyexecutor.StreamResult{Chunks: ch}, nil
		},
	})

	registered, errRegister := manager.Register(WithSkipPersist(ctx), &Auth{
		ID:       "flt570-antigravity-" + strings.ReplaceAll(t.Name(), "/", "-"),
		Provider: flt570Provider,
		Status:   StatusActive,
		Metadata: map[string]any{"refresh_token": "refresh-" + t.Name()},
	})
	if errRegister != nil {
		t.Fatalf("Register: %v", errRegister)
	}
	models := map[string]string{
		flt570AliasModel: "MODEL_GEMINI_4_NEON_XHIGH",
		flt570SentModel:  "MODEL_GEMINI_4_NEON_HIGH",
	}
	groups := map[string]map[string]int{"gemini-4-neon": {"high": 65536, "xhigh": 65536}}
	if !StoreAntigravityModelCatalog(ctx, registered, models, groups, nil) {
		t.Fatalf("StoreAntigravityModelCatalog = false")
	}
	registry.GetGlobalRegistry().RegisterClient(registered.ID, flt570Provider, []*registry.ModelInfo{
		{ID: flt570RouteModel},
		{ID: flt570AliasModel},
		{ID: flt570SentModel},
	})
	id := registered.ID
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	manager.RefreshSchedulerEntry(id)
	return manager, registered, &calls
}

func flt570Run(manager *Manager, stream bool) error {
	req := cliproxyexecutor.Request{Model: flt570RouteModel, Payload: flt570HighThinkingBody}
	opts := cliproxyexecutor.Options{
		Stream:          stream,
		SourceFormat:    sdktranslator.FormatGemini,
		OriginalRequest: flt570HighThinkingBody,
	}
	if !stream {
		_, errExecute := manager.Execute(context.Background(), []string{flt570Provider}, req, opts)
		return errExecute
	}
	result, errStream := manager.ExecuteStream(context.Background(), []string{flt570Provider}, req, opts)
	if errStream != nil {
		return errStream
	}
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			return chunk.Err
		}
	}
	return nil
}

func flt570CoolingModels(t *testing.T, manager *Manager, authID string) []string {
	t.Helper()
	auth, ok := manager.GetByID(authID)
	if !ok || auth == nil {
		t.Fatalf("GetByID(%s) failed", authID)
	}
	now := time.Now()
	var cooling []string
	for model, state := range auth.ModelStates {
		if state != nil && (state.Unavailable || state.NextRetryAfter.After(now) || (state.Quota.Exceeded && state.Quota.NextRecoverAt.After(now))) {
			cooling = append(cooling, model)
		}
	}
	return cooling
}

// flt570CredentialBlocked reports a credential-level block. With model states,
// the credential fields also aggregate them, so check only when none cool.
func flt570CredentialBlocked(t *testing.T, manager *Manager, authID string) bool {
	t.Helper()
	auth, ok := manager.GetByID(authID)
	if !ok || auth == nil {
		t.Fatalf("GetByID(%s) failed", authID)
	}
	return auth.Unavailable || auth.NextRetryAfter.After(time.Now())
}

// Item 1: Google's generic 404 NOT_FOUND fails that request only. Before the
// fix it put the sent variant into a 12 h model cooldown, so the next request
// got 429 model_cooldown without reaching the upstream.
func TestFLT570EntityNotFound404FailsOnlyThatRequest(t *testing.T) {
	for _, stream := range []bool{false, true} {
		name := "execute"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			manager, auth, calls := flt570Fixture(t, func(call int) error {
				if call == 1 {
					return &lateVariantStatusError{code: http.StatusNotFound, msg: flt570EntityNotFoundBody}
				}
				return nil
			})

			errFirst := flt570Run(manager, stream)
			if errFirst == nil || statusCodeFromError(errFirst) != http.StatusNotFound {
				t.Fatalf("first request error = %v (status %d), want the upstream 404", errFirst, statusCodeFromError(errFirst))
			}
			if *calls != 1 {
				t.Fatalf("upstream calls after the 404 = %d, want 1 (no retry of the same request)", *calls)
			}
			if cooling := flt570CoolingModels(t, manager, auth.ID); len(cooling) != 0 {
				t.Fatalf("404 NOT_FOUND started cooldowns on %v, want none", cooling)
			}
			if flt570CredentialBlocked(t, manager, auth.ID) {
				t.Fatal("404 NOT_FOUND blocked the credential, want it available")
			}

			if errSecond := flt570Run(manager, stream); errSecond != nil {
				t.Fatalf("next request error = %v, want success (the 404 must not block the model)", errSecond)
			}
			if *calls != 2 {
				t.Fatalf("upstream calls = %d, want 2", *calls)
			}
		})
	}
}

// A 404 that does name a missing model keeps upstream's model cooldown, so the
// classifier must stay narrow.
func TestFLT570ExplicitModelNotFound404StillCools(t *testing.T) {
	manager, auth, _ := flt570Fixture(t, func(int) error {
		return &lateVariantStatusError{code: http.StatusNotFound, msg: `{"error":{"code":"model_not_found","message":"The model gemini-4-neon-high does not exist."}}`}
	})
	if errRun := flt570Run(manager, false); errRun == nil {
		t.Fatal("request error = nil, want the upstream 404")
	}
	cooling := flt570CoolingModels(t, manager, auth.ID)
	if len(cooling) != 1 || cooling[0] != flt570SentModel {
		t.Fatalf("explicit model_not_found cooled %v, want only %s", cooling, flt570SentModel)
	}
}

// Item 2: a cooldown keys to the variant the executor sent, not the route
// model or the alias target, and the failure log names that variant.
func TestFLT570CooldownAndLogNameTheVariantSent(t *testing.T) {
	logger := log.StandardLogger()
	previousHooks := logger.ReplaceHooks(make(log.LevelHooks))
	t.Cleanup(func() { logger.ReplaceHooks(previousHooks) })
	hook := logtest.NewLocal(logger)

	retryAfter := time.Hour
	manager, auth, _ := flt570Fixture(t, func(int) error {
		return &lateVariantStatusError{
			code:       http.StatusTooManyRequests,
			msg:        `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"quota"}}`,
			retryAfter: &retryAfter,
		}
	})
	errRun := flt570Run(manager, false)
	if errRun == nil || statusCodeFromError(errRun) != http.StatusTooManyRequests {
		t.Fatalf("request error = %v, want the upstream 429", errRun)
	}
	var cooldownErr *modelCooldownError
	if errors.As(errRun, &cooldownErr) {
		t.Fatalf("first request returned a local model_cooldown, want the upstream 429: %v", errRun)
	}

	cooling := flt570CoolingModels(t, manager, auth.ID)
	if len(cooling) != 1 || cooling[0] != flt570SentModel {
		t.Fatalf("429 cooled %v, want only %s (not %s or %s)", cooling, flt570SentModel, flt570RouteModel, flt570AliasModel)
	}

	var line string
	for _, entry := range hook.AllEntries() {
		if strings.Contains(entry.Message, "upstream execution failed") {
			line = entry.Message
		}
	}
	if line == "" {
		t.Fatal("no upstream failure log line")
	}
	want := "model=" + flt570SentModel + " candidate=" + flt570AliasModel + " "
	if !strings.Contains(line, want) {
		t.Fatalf("failure log = %q, want it to contain %q", line, want)
	}
}
