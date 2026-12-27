package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/archive"
)

// A since that is given but empty, zero or unparsable is refused with a 400 before the archive is
// touched (the handler gets a nil archive here, so reaching it would panic); a missing since is
// the full backfill, and a valid one parses as given.
func TestTMXBackfillSinceParsing(t *testing.T) {
	gin.SetMode(gin.TestMode)
	valid := "2026-12-27T05:30:00.25+05:30"
	want, _ := time.Parse(time.RFC3339Nano, valid)
	form := func(v string) *http.Request {
		r := httptest.NewRequest("POST", "/backfill", strings.NewReader(url.Values{"since": {v}}.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return r
	}
	for _, tc := range []struct {
		name string
		req  *http.Request
		ok   bool
		want time.Time
	}{
		{"absent", httptest.NewRequest("POST", "/backfill", nil), true, time.Time{}},
		{"query valid", httptest.NewRequest("POST", "/backfill?since="+url.QueryEscape(valid), nil), true, want},
		{"form valid", form(valid), true, want},
		{"query empty", httptest.NewRequest("POST", "/backfill?since=", nil), false, time.Time{}},
		{"query blank", httptest.NewRequest("POST", "/backfill?since=%20%20", nil), false, time.Time{}},
		{"query zero", httptest.NewRequest("POST", "/backfill?since=0001-01-01T00:00:00Z", nil), false, time.Time{}},
		{"query garbage", httptest.NewRequest("POST", "/backfill?since=yesterday", nil), false, time.Time{}},
		{"form empty", form(""), false, time.Time{}},
		{"form zero", form("0001-01-01T00:00:00Z"), false, time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = tc.req
			got, ok := tmxBackfillSince(c)
			if ok != tc.ok || !got.Equal(tc.want) {
				t.Fatalf("tmxBackfillSince = %v, %v; want %v, %v", got, ok, tc.want, tc.ok)
			}
			if tc.ok {
				return
			}
			w := httptest.NewRecorder()
			c, _ = gin.CreateTestContext(w)
			c.Request = tc.req
			tmxAnalyticsBackfill(c, (*archive.Archive)(nil))
			if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "since") {
				t.Fatalf("status %d body %s; want 400 naming since", w.Code, w.Body.String())
			}
		})
	}
}
