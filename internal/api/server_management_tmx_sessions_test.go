package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/archive"
)

func TestTMXSessionListCounts(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		query string
		skip  bool
		code  int
	}{
		{"", false, http.StatusOK},
		{"&counts=true", false, http.StatusOK},
		{"&counts=false", true, http.StatusOK},
		{"&counts=invalid", false, http.StatusBadRequest},
	} {
		t.Run(tc.query, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, "/v8/management/tmx/archive/sessions?harness=codex&machine=antonmk3&since=42&limit=1000&cursor=page"+tc.query, nil)
			called := false
			tmxSessionListWith(c, func(ctx context.Context, harness, machine string, since time.Time, limit int, cursor string, skip bool) ([]archive.SessionSummary, string, error) {
				called = true
				if ctx != c.Request.Context() || harness != "codex" || machine != "antonmk3" || since.Unix() != 42 || limit != 1000 || cursor != "page" || skip != tc.skip {
					t.Fatalf("wrong listing parameters: %s %s %v %d %s skip=%t", harness, machine, since, limit, cursor, skip)
				}
				n := int64(0)
				item := archive.SessionSummary{Messages: &n}
				if skip {
					item.Messages = nil
				}
				return []archive.SessionSummary{item}, "next-page", nil
			})
			if w.Code != tc.code || called != (tc.code == http.StatusOK) {
				t.Fatalf("response %d called=%t: %s", w.Code, called, w.Body.String())
			}
			if called {
				count := `"messages":0`
				if tc.skip {
					count = `"messages":null`
				}
				if !strings.Contains(w.Body.String(), count) || !strings.Contains(w.Body.String(), `"next":"next-page"`) {
					t.Fatalf("response shape: %s", w.Body.String())
				}
			}
		})
	}
}
