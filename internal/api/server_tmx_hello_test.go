package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
)

// tokenmaxx fork (FLT-382): Claude Code's /api/hello probe gets 204 with no body and no auth
// challenge, and leaves no INFO or WARN line; other routes are unchanged.
func TestTMXHelloProbe(t *testing.T) {
	originalHooks := log.StandardLogger().ReplaceHooks(make(log.LevelHooks))
	originalLevel := log.GetLevel()
	log.SetLevel(log.DebugLevel)
	t.Cleanup(func() { log.StandardLogger().ReplaceHooks(originalHooks); log.SetLevel(originalLevel) })
	hook := logtest.NewGlobal()

	server := newTestServer(t)
	do := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		server.engine.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		return w
	}
	for _, method := range []string{http.MethodHead, http.MethodGet} {
		hook.Reset()
		w := do(method, "/api/hello")
		if w.Code != http.StatusNoContent || w.Body.Len() != 0 {
			t.Fatalf("%s /api/hello = %d with %d body bytes, want 204 and none", method, w.Code, w.Body.Len())
		}
		if got := w.Header().Get("WWW-Authenticate"); got != "" {
			t.Fatalf("%s /api/hello sent an auth challenge: %q", method, got)
		}
		for _, entry := range hook.AllEntries() {
			if entry.Level <= log.InfoLevel && strings.Contains(entry.Message, "/api/hello") {
				t.Fatalf("%s /api/hello logged at %s: %q", method, entry.Level, entry.Message)
			}
		}
	}
	if w := do(http.MethodPost, "/api/hello"); w.Code == http.StatusNoContent {
		t.Fatal("POST /api/hello must not be answered by the probe route")
	}
	if w := do(http.MethodGet, "/api/other"); w.Code != http.StatusNotFound {
		t.Fatalf("GET /api/other = %d, want 404", w.Code)
	}
	if w := do(http.MethodGet, "/v1/models"); w.Code != http.StatusUnauthorized {
		t.Fatalf("GET /v1/models without a key = %d, want 401", w.Code)
	}
	if w := do(http.MethodGet, "/healthz"); w.Code != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200", w.Code)
	}
}
