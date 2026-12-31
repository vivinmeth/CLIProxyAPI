package api

// tokenmaxx fork: management routes for the persistent request log (internal/tmx/requestlog).

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/archive"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/pool"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/probes"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/quota"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/tmx/requestlog"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

const tmxMaxSummaryRange = 400 * 24 * time.Hour

func registerTMXManagementRoutes(v8 *gin.RouterGroup, fetcher quota.Fetcher, mgr *auth.Manager) {
	v8.GET("/tmx/pool", func(c *gin.Context) {
		c.JSON(http.StatusOK, tmxPoolBuild(c.Request.Context(), fetcher, mgr, c.Query("model")))
	})
	v8.GET("/tmx/pool/history", tmxPoolHistory)
	// Health-check / discovery probes counted instead of written as error logs (internal/tmx/probes).
	v8.GET("/tmx/probes", func(c *gin.Context) { c.JSON(http.StatusOK, probes.Snapshot()) })
	v8.GET("/tmx/requests/summary", tmxRequestSummary)
	v8.GET("/tmx/requests", tmxRequestList)
	v8.GET("/tmx/requests/rollup", tmxRequestRollup)
	v8.GET("/tmx/requests/sessions", tmxRequestSessions)
	v8.GET("/tmx/requests/key-machines", tmxKeyMachinesList)
	v8.POST("/tmx/requests/key-machines", tmxKeyMachinesSet)
	registerTMXArchiveRoutes(v8)
	registerTMXReviewRoutes(v8)
	registerTMXDurabilityRoutes(v8) // server_management_tmx_durability.go
	if store := requestlog.Default(); store != nil {
		var observers []quota.RoutingObserver
		if mgr != nil {
			observers = append(observers, mgr)
		}
		quota.Start(store.DB(), store.Schema(), fetcher, observers...)
		if mgr != nil || fetcher != nil {
			pool.StartRecorder(store.DB(), store.Schema(), func(ctx context.Context) pool.Snapshot {
				return tmxPoolBuild(ctx, fetcher, mgr, "")
			})
		}
	}
	v8.GET("/tmx/quota/current", tmxQuotaCurrent)
	v8.GET("/tmx/quota/history", tmxQuotaHistory)
	v8.POST("/tmx/quota/poll", tmxQuotaPoll)
	registerTMXOpenCodeRoutes(v8) // server_management_tmx_opencode.go
}

// tmxPoolBuild is the /tmx/pool projection (also what the pool history recorder stores).
func tmxPoolBuild(ctx context.Context, fetcher quota.Fetcher, mgr *auth.Manager, model string) pool.Snapshot {
	var auths []*auth.Auth
	var counts map[string]int
	var counter pool.InFlightCounter
	if mgr != nil {
		auths = mgr.List()
		counts = mgr.BoundSessionCounts()
		counter = mgr
	} else if fetcher != nil {
		auths = fetcher.TmxAuths()
	}
	if adapter, ok := fetcher.(pool.InFlightCounter); ok && mgr == nil {
		counter = adapter
	}
	var accounts []quota.Account
	if svc := quota.Default(); svc != nil {
		accounts = svc.Accounts()
	}
	return pool.Build(ctx, auths, counts, accounts, counter, model)
}

// tmxPoolHistory: GET /tmx/pool/history?from&to&auth_id&after_id&limit — stored pool snapshots
// (one row per credential per snapshot), oldest first. from/to are unix seconds (default the last
// 24 hours); auth_id is the masked id /tmx/pool shows; limit ≤ 10000 (default 1000). Pass
// next_after_id back as after_id for the following page; 0 on the last page.
func tmxPoolHistory(c *gin.Context) {
	rec := pool.DefaultRecorder()
	if rec == nil {
		c.JSON(http.StatusOK, gin.H{"enabled": false, "items": []any{}, "next_after_id": 0})
		return
	}
	from, to, ok := tmxRange(c)
	if !ok {
		return
	}
	q := pool.HistoryQuery{From: from, To: to, AuthID: strings.TrimSpace(c.Query("auth_id"))}
	if raw := strings.TrimSpace(c.Query("after_id")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid after_id"})
			return
		}
		q.AfterID = n
	}
	q.Limit, _ = strconv.Atoi(c.DefaultQuery("limit", "1000"))
	items, next, err := rec.History(c.Request.Context(), q)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"enabled": true, "items": items, "next_after_id": next, "stats": rec.Stats()})
}

// tmxQuotaCurrent: GET /tmx/quota/current — latest reading of every window of every account.
func tmxQuotaCurrent(c *gin.Context) {
	svc := quota.Default()
	if svc == nil {
		c.JSON(http.StatusOK, gin.H{"enabled": false, "accounts": []any{}})
		return
	}
	c.JSON(http.StatusOK, gin.H{"enabled": true, "accounts": svc.Accounts()})
}

// tmxQuotaPoll: POST /tmx/quota/poll?auth_id=… — poll one account now and return its windows.
// Throttled (30 s per account, or while paused after a 429/401) returns the current state.
func tmxQuotaPoll(c *gin.Context) {
	svc := quota.Default()
	if svc == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "quota tracking is not running"})
		return
	}
	acc, throttled, err := svc.PollNow(c.Request.Context(), strings.TrimSpace(c.Query("auth_id")))
	switch {
	case errors.Is(err, quota.ErrUnknownAccount):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case errors.Is(err, quota.ErrUnsupportedProvider):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusOK, gin.H{"account": acc, "throttled": throttled})
	}
}

// tmxQuotaHistory: GET /tmx/quota/history?auth_id&window&from&to&limit — snapshots oldest first
// (default last 7 days, limit 20000, max 100000).
func tmxQuotaHistory(c *gin.Context) {
	svc := quota.Default()
	if svc == nil {
		c.JSON(http.StatusOK, gin.H{"enabled": false, "snapshots": []any{}})
		return
	}
	to := time.Now().UTC()
	from := to.Add(-7 * 24 * time.Hour)
	for key, dst := range map[string]*time.Time{"from": &from, "to": &to} {
		if raw := strings.TrimSpace(c.Query(key)); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": "invalid " + key})
				return
			}
			*dst = time.Unix(n, 0).UTC()
		}
	}
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "20000"))
	if limit <= 0 || limit > 100000 {
		limit = 20000
	}
	rows, truncated, err := svc.History(c.Request.Context(), strings.TrimSpace(c.Query("auth_id")),
		strings.TrimSpace(c.Query("window")), from, to, limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"enabled": true, "snapshots": rows, "truncated": truncated})
}

// tmxRange parses from/to (unix seconds) with a default of the last 24 hours.
func tmxRange(c *gin.Context) (time.Time, time.Time, bool) {
	now := time.Now().UTC()
	to := now
	from := now.Add(-24 * time.Hour)
	if raw := strings.TrimSpace(c.Query("to")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid to"})
			return from, to, false
		}
		to = time.Unix(n, 0).UTC()
	}
	if raw := strings.TrimSpace(c.Query("from")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid from"})
			return from, to, false
		}
		from = time.Unix(n, 0).UTC()
	}
	if !from.Before(to) || to.Sub(from) > tmxMaxSummaryRange {
		c.JSON(http.StatusBadRequest, gin.H{"error": "from must be before to, at most 400 days apart"})
		return from, to, false
	}
	return from, to, true
}

// defaultBucket picks a bucket so a range renders as roughly 60-150 points.
func defaultBucket(span time.Duration) time.Duration {
	for _, b := range []time.Duration{time.Minute, 5 * time.Minute, 10 * time.Minute,
		30 * time.Minute, time.Hour, 3 * time.Hour, 6 * time.Hour, 24 * time.Hour} {
		if span/b <= 150 {
			return b
		}
	}
	return 7 * 24 * time.Hour
}

// tmxFilter reads the shared filter query parameters.
func tmxFilter(c *gin.Context) (requestlog.Filter, bool) {
	from, to, ok := tmxRange(c)
	if !ok {
		return requestlog.Filter{}, false
	}
	f := requestlog.Filter{
		From:            from,
		To:              to,
		IncludeShadowed: c.Query("include_shadowed") == "1" || c.Query("include_shadowed") == "true",
		Outcome:         strings.TrimSpace(c.Query("outcome")),
		Provider:        strings.TrimSpace(c.Query("provider")),
		AuthID:          strings.TrimSpace(c.Query("auth_id")),
		Model:           strings.TrimSpace(c.Query("model")),
		SessionID:       strings.TrimSpace(c.Query("session_id")),
		APIKeyHash:      strings.TrimSpace(c.Query("api_key_hash")),
		Machine:         strings.TrimSpace(c.Query("machine")),
		Harness:         strings.TrimSpace(c.Query("harness")),
		ClientMode:      strings.TrimSpace(c.Query("client_mode")),
		Billing:         strings.TrimSpace(c.Query("billing")),
	}
	if raw := strings.TrimSpace(c.Query("source")); raw != "" {
		f.Sources = strings.Split(raw, ",")
	}
	return f, true
}

func tmxRequestSummary(c *gin.Context) {
	store := requestlog.Default()
	if store == nil {
		c.JSON(http.StatusOK, gin.H{"enabled": false})
		return
	}
	f, ok := tmxFilter(c)
	if !ok {
		return
	}
	bucket := defaultBucket(f.To.Sub(f.From))
	if raw := strings.TrimSpace(c.Query("bucket")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 60 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "bucket must be seconds >= 60"})
			return
		}
		bucket = time.Duration(n) * time.Second
		if f.To.Sub(f.From)/bucket > 2000 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "too many buckets"})
			return
		}
	}
	summary, err := store.Summarize(c.Request.Context(), f, bucket)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"enabled": true, "summary": summary})
}

func tmxRequestList(c *gin.Context) {
	store := requestlog.Default()
	if store == nil {
		c.JSON(http.StatusOK, gin.H{"enabled": false, "items": []any{}})
		return
	}
	f, ok := tmxFilter(c)
	if !ok {
		return
	}
	limit, _ := strconv.Atoi(strings.TrimSpace(c.Query("limit")))
	beforeID, _ := strconv.ParseInt(strings.TrimSpace(c.Query("before_id")), 10, 64)
	items, err := store.List(c.Request.Context(), f, beforeID, limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	next := int64(0)
	if len(items) > 0 && len(items) == normalizedLimit(limit) {
		next = items[len(items)-1].ID
	}
	c.JSON(http.StatusOK, gin.H{"enabled": true, "items": items, "next_before_id": next})
}

// tmxRequestRollup: GET /tmx/requests/rollup?from&to&bucket=1h|1d&tz=Asia/Kolkata&dims=a,b
// plus the shared filters. Returns at most 50k cells; "truncated" tells the caller to narrow.
func tmxRequestRollup(c *gin.Context) {
	store := requestlog.Default()
	if store == nil {
		c.JSON(http.StatusOK, gin.H{"enabled": false, "rows": []any{}})
		return
	}
	f, ok := tmxFilter(c)
	if !ok {
		return
	}
	unit := map[string]string{"1h": "hour", "hour": "hour", "1d": "day", "day": "day"}[strings.TrimSpace(c.DefaultQuery("bucket", "1d"))]
	tz := strings.TrimSpace(c.DefaultQuery("tz", "UTC"))
	if _, err := time.LoadLocation(tz); err != nil || unit == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "bucket must be 1h or 1d and tz a valid IANA zone"})
		return
	}
	var dims []string
	if raw := strings.TrimSpace(c.Query("dims")); raw != "" {
		dims = strings.Split(raw, ",")
	}
	maxRows := 50000
	if n, errLimit := strconv.Atoi(strings.TrimSpace(c.Query("limit"))); errLimit == nil && n > 0 && n < maxRows {
		maxRows = n
	}
	rows, truncated, err := store.Rollup(c.Request.Context(), f, unit, tz, dims, maxRows)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"enabled": true, "bucket": unit, "tz": tz, "dims": dims,
		"rows": rows, "truncated": truncated})
}

// tmxRequestSessions: GET /tmx/requests/sessions?from&to&order=tokens|recent&limit&cursor plus the
// shared filters — per-session totals, largest first (limit ≤ 1000, default 100). next: pass it
// back as ?cursor= (same filters and order) for the following page; "" when this was the last.
func tmxRequestSessions(c *gin.Context) {
	store := requestlog.Default()
	if store == nil {
		c.JSON(http.StatusOK, gin.H{"enabled": false, "sessions": []any{}})
		return
	}
	f, ok := tmxFilter(c)
	if !ok {
		return
	}
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "100"))
	sessions, next, err := store.SessionTotals(c.Request.Context(), f, strings.TrimSpace(c.Query("order")), limit,
		strings.TrimSpace(c.Query("cursor")))
	switch {
	case errors.Is(err, requestlog.ErrBadCursor):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"enabled": true, "sessions": sessions, "next": next})
}

// tmxKeyMachinesSet: POST /tmx/requests/key-machines {"keys":[{"api_key_hash","machine"}]} —
// store fleet's client key -> machine ledger and give existing rows of those keys without a
// machine that machine (api_key_hash = first 16 hex of the key's sha256).
func tmxKeyMachinesSet(c *gin.Context) {
	store := requestlog.Default()
	if store == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "request log is off"})
		return
	}
	var body struct {
		Keys []requestlog.KeyMachine `json:"keys"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	res, err := store.SetKeyMachines(c.Request.Context(), body.Keys)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	status := http.StatusOK
	if res.Errors > 0 {
		status = http.StatusMultiStatus
	}
	c.JSON(status, res)
}

// tmxKeyMachinesList: GET /tmx/requests/key-machines — the stored ledger.
func tmxKeyMachinesList(c *gin.Context) {
	store := requestlog.Default()
	if store == nil {
		c.JSON(http.StatusOK, gin.H{"enabled": false, "keys": []any{}})
		return
	}
	keys, err := store.KeyMachines(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"enabled": true, "keys": keys})
}

func normalizedLimit(n int) int {
	if n <= 0 || n > 500 {
		return 100
	}
	return n
}

// ---- archive (internal/tmx/archive): full exchange capture + session ingest ----

const tmxMaxBlobBytes = 512 << 20

func registerTMXArchiveRoutes(v8 *gin.RouterGroup) {
	g := v8.Group("/tmx/archive")
	g.GET("/status", tmxArchive(func(c *gin.Context, a *archive.Archive) {
		c.JSON(http.StatusOK, gin.H{"enabled": true, "stats": a.Stats()})
	}))
	g.GET("/storage", tmxArchive(tmxArchiveStorage))
	g.POST("/blobs/missing", tmxArchive(tmxBlobsMissing))
	g.PUT("/blobs/:hash", tmxArchive(tmxBlobPut))
	g.GET("/blobs/:hash", tmxArchive(tmxBlobGet))
	g.PUT("/sessions", tmxArchive(tmxSessionIngest))
	g.GET("/sessions", tmxArchive(tmxSessionList))
	g.GET("/sessions/*id", tmxArchive(tmxSessionGet))
	g.DELETE("/sessions/*id", tmxArchive(tmxSessionDelete))
	g.PUT("/commits", tmxArchive(tmxCommitIngest))
	g.GET("/commits", tmxArchive(tmxCommitList))
	g.DELETE("/commits/*id", tmxArchive(tmxCommitDelete))
	g.PUT("/threads", tmxArchive(tmxThreadIngest))
	g.GET("/threads", tmxArchive(tmxThreadList))
	g.GET("/threads/*id", tmxArchive(tmxThreadGet))
	g.DELETE("/threads/*id", tmxArchive(tmxThreadDelete))
	g.POST("/usage/rebuild", tmxArchive(tmxUsageRebuild))
	g.POST("/usage/backfill-cache-ttl", tmxArchive(tmxUsageCacheTTL))
	g.GET("/conversation", tmxArchive(tmxConversation))
	g.GET("/exchanges", tmxArchive(tmxExchangeList))
	g.GET("/exchanges/:trace", tmxArchive(tmxExchangeGet))
	registerTMXArchiveIngestRoutes(g) // prompts, attachments, appended session files

	// Derived query layer (archive/analytics.go): its own Postgres, fed from the archive.
	an := v8.Group("/tmx/analytics")
	an.GET("/status", tmxArchive(tmxAnalyticsStatus))
	an.POST("/backfill", tmxArchive(tmxAnalyticsBackfill))
	an.POST("/unpark", tmxArchive(tmxAnalyticsUnpark))
	an.GET("/search", tmxArchive(tmxAnalyticsSearch))
}

func tmxAnalyticsError(c *gin.Context, err error) {
	if errors.Is(err, archive.ErrAnalyticsOff) {
		body := gin.H{"enabled": false, "error": err.Error()}
		// Configured but not open yet: the retry state (attempts, last open error, failing step).
		if a := archive.Default(); a != nil {
			if st := a.AnalyticsOpenState(); st != nil {
				body["open"] = st
			}
		}
		c.JSON(http.StatusServiceUnavailable, body)
		return
	}
	c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
}

// tmxAnalyticsStatus: GET /tmx/analytics/status — journal progress, counts, last error.
func tmxAnalyticsStatus(c *gin.Context, a *archive.Archive) {
	st, err := a.AnalyticsStatus(c.Request.Context())
	if err != nil {
		tmxAnalyticsError(c, err)
		return
	}
	c.JSON(http.StatusOK, st)
}

// tmxAnalyticsBackfill: POST /tmx/analytics/backfill — queue every archived session (imported and
// proxied), recopy exchanges and tmx.requests. Idempotent; progress on /tmx/analytics/status.
// since=<RFC3339> replays only what the archive changed at or after that time, plus every exchange
// analytics lacks, without the full request reconcile, the trigram index drop or the failed-entry
// replay. A since that is given empty, zero or unparsable is a 400, never the full backfill.
func tmxAnalyticsBackfill(c *gin.Context, a *archive.Archive) {
	since, ok := tmxBackfillSince(c)
	if !ok {
		c.JSON(http.StatusBadRequest, gin.H{"error": "since must be a non-zero RFC3339 time"})
		return
	}
	res, err := a.AnalyticsBackfillSince(c.Request.Context(), since)
	if err != nil {
		tmxAnalyticsError(c, err)
		return
	}
	c.JSON(http.StatusAccepted, res)
}

// tmxAnalyticsUnpark: POST /tmx/analytics/unpark — queue parked (oversized) sessions for one
// more attempt exempt from the size cap: every parked session, or only those named by ref=
// (repeatable). The exemption is used up at the attempt's cap decision, whatever follows. Their
// parked records stay until an extraction succeeds; nothing is deleted.
func tmxAnalyticsUnpark(c *gin.Context, a *archive.Archive) {
	refs := c.QueryArray("ref")
	if len(refs) == 0 {
		refs = c.PostFormArray("ref")
	}
	for _, ref := range refs {
		if strings.TrimSpace(ref) == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "ref must not be empty"})
			return
		}
	}
	res, err := a.AnalyticsUnpark(c.Request.Context(), refs)
	if err != nil {
		tmxAnalyticsError(c, err)
		return
	}
	c.JSON(http.StatusAccepted, res)
}

// tmxBackfillSince reads since from the query, else the form. No since at all is the zero time
// (the full backfill); a since that is given must parse as RFC3339 and be non-zero, so an empty
// or zero value (a caller's unset variable) never turns a targeted replay into the full one.
func tmxBackfillSince(c *gin.Context) (time.Time, bool) {
	raw, given := c.GetQuery("since")
	if !given {
		raw, given = c.GetPostForm("since")
	}
	if !given {
		return time.Time{}, true
	}
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw))
	if err != nil || t.IsZero() {
		return time.Time{}, false
	}
	return t, true
}

// tmxAnalyticsSearch: GET /tmx/analytics/search?q=&role=&kind=&name=&harness=&machine=
// &session_kind=imported|proxy&session_id=&from=&to=(unix s)&include_shadowed=1&limit=(≤500) —
// conversation items containing q (case-insensitive substring), newest first. kind=text (prose)
// uses a small dedicated index and is much faster than searching tool output too.
func tmxAnalyticsSearch(c *gin.Context, a *archive.Archive) {
	q := archive.SearchQuery{Q: c.Query("q"), Role: c.Query("role"), Kind: c.Query("kind"), Name: c.Query("name"),
		Harness: c.Query("harness"), Machine: c.Query("machine"), SessionKind: c.Query("session_kind"),
		SessionID: c.Query("session_id"), IncludeShadowed: c.Query("include_shadowed") == "1"}
	q.Limit, _ = strconv.Atoi(c.Query("limit"))
	for key, dst := range map[string]*time.Time{"from": &q.From, "to": &q.To} {
		if raw := strings.TrimSpace(c.Query(key)); raw != "" {
			sec, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": key + " must be unix seconds"})
				return
			}
			*dst = time.Unix(sec, 0).UTC()
		}
	}
	hits, err := a.AnalyticsSearch(c.Request.Context(), q)
	if err != nil {
		tmxAnalyticsError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": hits})
}

func tmxArchive(h func(*gin.Context, *archive.Archive)) gin.HandlerFunc {
	return func(c *gin.Context) {
		a := archive.Default()
		if a == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"enabled": false, "error": "archive is off (TMX_ARCHIVE)"})
			return
		}
		h(c, a)
	}
}

func tmxBlobsMissing(c *gin.Context, a *archive.Archive) {
	var body struct {
		Hashes []string `json:"hashes"`
	}
	if err := c.ShouldBindJSON(&body); err != nil || len(body.Hashes) > 10000 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "body must be {\"hashes\": [sha256...]} (max 10000)"})
		return
	}
	// An invalid hash is reported in "invalid"; the rest are still checked.
	valid, invalid := make([]string, 0, len(body.Hashes)), []string{}
	for _, h := range body.Hashes {
		if archive.ValidHash(h) {
			valid = append(valid, h)
		} else {
			invalid = append(invalid, h)
		}
	}
	missing, err := a.Blobs().Missing(c.Request.Context(), valid)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	if len(invalid) > 0 {
		c.JSON(http.StatusMultiStatus, gin.H{"missing": missing, "invalid": invalid})
		return
	}
	c.JSON(http.StatusOK, gin.H{"missing": missing})
}

func tmxBlobPut(c *gin.Context, a *archive.Archive) {
	hash := strings.ToLower(c.Param("hash"))
	if !archive.ValidHash(hash) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "path must be the sha256 hex of the body"})
		return
	}
	data, err := io.ReadAll(io.LimitReader(c.Request.Body, tmxMaxBlobBytes+1))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if len(data) > tmxMaxBlobBytes {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "blob larger than 512 MiB; split it"})
		return
	}
	if got := archive.HashOf(data); got != hash {
		c.JSON(http.StatusBadRequest, gin.H{"error": "sha256 mismatch", "got": got})
		return
	}
	kind := strings.TrimSpace(c.GetHeader("X-Tmx-Blob-Kind"))
	if kind == "" {
		kind = "import.source"
	}
	if _, err = a.Blobs().Put(c.Request.Context(), data, c.ContentType(), kind); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"hash": hash, "size": len(data)})
}

func tmxBlobGet(c *gin.Context, a *archive.Archive) {
	hash := strings.ToLower(c.Param("hash"))
	data, err := a.Blobs().Get(c.Request.Context(), hash)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	mt := a.Blobs().MediaType(c.Request.Context(), hash)
	if mt == "" {
		mt = "application/octet-stream"
	}
	c.Data(http.StatusOK, mt, data)
}

// tmxIngestErrorStatus: 400 for a request the client has to fix, 500 (send again) otherwise.
func tmxIngestErrorStatus(err error) int {
	if archive.IsBadRequest(err) {
		return http.StatusBadRequest
	}
	return http.StatusInternalServerError
}

func tmxSessionIngest(c *gin.Context, a *archive.Archive) {
	var in archive.SessionIngest
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	res, err := a.IngestSession(c.Request.Context(), in)
	if err != nil {
		status := http.StatusInternalServerError
		switch {
		case res != nil && len(res.MissingBlobs) > 0:
			status = http.StatusConflict
		case archive.IsBadRequest(err):
			status = http.StatusBadRequest
		}
		c.JSON(status, gin.H{"error": err.Error(), "result": res})
		return
	}
	status := http.StatusOK
	if res.Errors > 0 {
		status = http.StatusMultiStatus // stored, except the parts listed in rejected
	}
	c.JSON(status, res)
}

// tmxCommitIngest: PUT /tmx/archive/commits — upsert a batch of git commits with the sessions /
// threads that made them (archive-ingest.md → Commits).
func tmxCommitIngest(c *gin.Context, a *archive.Archive) {
	var in archive.CommitBatch
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	res, err := a.IngestCommits(c.Request.Context(), in)
	if err != nil {
		c.JSON(tmxIngestErrorStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(res.HTTPStatus(), res)
}

func tmxCommitList(c *gin.Context, a *archive.Archive) {
	since := time.Unix(0, 0)
	if raw := strings.TrimSpace(c.Query("since")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "since must be unix seconds"})
			return
		}
		since = time.Unix(n, 0)
	}
	limit, _ := strconv.Atoi(c.Query("limit"))
	items, next, err := a.ListCommits(c.Request.Context(), archive.CommitQuery{Repo: c.Query("repo"),
		Machine: c.Query("machine"), SessionID: c.Query("session_id"), ThreadID: c.Query("thread_id"),
		Since: since, Limit: limit, Cursor: strings.TrimSpace(c.Query("cursor"))})
	switch {
	case errors.Is(err, archive.ErrBadCursor):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "next": next})
}

func tmxCommitDelete(c *gin.Context, a *archive.Archive) {
	id := strings.TrimPrefix(c.Param("id"), "/")
	err := a.DeleteCommit(c.Request.Context(), id)
	switch {
	case errors.Is(err, archive.ErrCommitNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusOK, gin.H{"commit_id": id, "deleted": true})
	}
}

// tmxThreadIngest: PUT /tmx/archive/threads — upsert a batch of orchestrator threads
// (archive-ingest.md → Threads).
func tmxThreadIngest(c *gin.Context, a *archive.Archive) {
	var in archive.ThreadBatch
	if err := c.ShouldBindJSON(&in); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	res, err := a.IngestThreads(c.Request.Context(), in)
	if err != nil {
		c.JSON(tmxIngestErrorStatus(err), gin.H{"error": err.Error()})
		return
	}
	c.JSON(res.HTTPStatus(), res)
}

func tmxThreadList(c *gin.Context, a *archive.Archive) {
	since := time.Unix(0, 0)
	if raw := strings.TrimSpace(c.Query("since")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "since must be unix seconds"})
			return
		}
		since = time.Unix(n, 0)
	}
	limit, _ := strconv.Atoi(c.Query("limit"))
	items, next, err := a.ListThreads(c.Request.Context(), archive.ThreadQuery{Source: c.Query("source"),
		Machine: c.Query("machine"), Since: since, Limit: limit, Cursor: strings.TrimSpace(c.Query("cursor")),
		WithSessions: c.Query("include") == "sessions"})
	switch {
	case errors.Is(err, archive.ErrBadCursor):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items, "next": next})
}

func tmxThreadGet(c *gin.Context, a *archive.Archive) {
	out, err := a.GetThread(c.Request.Context(), strings.TrimPrefix(c.Param("id"), "/"))
	switch {
	case errors.Is(err, archive.ErrThreadNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusOK, out)
	}
}

func tmxThreadDelete(c *gin.Context, a *archive.Archive) {
	id := strings.TrimPrefix(c.Param("id"), "/")
	err := a.DeleteThread(c.Request.Context(), id)
	switch {
	case errors.Is(err, archive.ErrThreadNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusOK, gin.H{"thread_id": id, "deleted": true})
	}
}

func tmxSessionList(c *gin.Context, a *archive.Archive) {
	tmxSessionListWith(c, a.ListSessions)
}

func tmxSessionListWith(c *gin.Context, list func(context.Context, string, string, time.Time, int, string, bool) ([]archive.SessionSummary, string, error)) {
	counts := true
	if raw := strings.TrimSpace(c.Query("counts")); raw != "" {
		var err error
		counts, err = strconv.ParseBool(raw)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "counts must be a boolean"})
			return
		}
	}
	since := time.Unix(0, 0)
	if raw := strings.TrimSpace(c.Query("since")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "since must be unix seconds"})
			return
		}
		since = time.Unix(n, 0)
	}
	limit, _ := strconv.Atoi(c.Query("limit"))
	items, next, err := list(c.Request.Context(), c.Query("harness"), c.Query("machine"), since, limit,
		strings.TrimSpace(c.Query("cursor")), !counts)
	switch {
	case errors.Is(err, archive.ErrBadCursor):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	// next: pass as ?cursor= for the following page; "" when this was the last.
	c.JSON(http.StatusOK, gin.H{"items": items, "next": next})
}

func tmxSessionGet(c *gin.Context, a *archive.Archive) {
	id := strings.TrimPrefix(c.Param("id"), "/")
	out, err := a.GetSession(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, out)
}

// tmxArchiveStorage: GET /tmx/archive/storage[?refresh=1] — objects and bytes in the archive
// bucket per environment folder, the bucket's storage cost at list price, and this environment's
// cost estimate. Listing is cached for an hour (refresh: at most once a minute).
func tmxArchiveStorage(c *gin.Context, a *archive.Archive) {
	usage, err := a.Storage(c.Request.Context(), c.Query("refresh") == "1" || c.Query("refresh") == "true")
	cost, errCost := a.Cost(c.Request.Context())
	if errCost != nil {
		cost = nil
	}
	switch {
	case errors.Is(err, archive.ErrNoR2):
		c.JSON(http.StatusOK, gin.H{"enabled": true, "r2_configured": false, "cost_estimate": cost})
	case err != nil:
		c.JSON(http.StatusBadGateway, gin.H{"error": "bucket listing failed: " + err.Error(), "cost_estimate": cost})
	default:
		c.JSON(http.StatusOK, gin.H{"enabled": true, "r2_configured": true, "storage": usage, "cost_estimate": cost})
	}
}

// tmxConversation: GET /tmx/archive/conversation?session_id=&harness=&trace_id=&kind=proxy|imported&offset=&limit=
// — a session rebuilt for reading (imported transcript, or the proxied session's fullest captured
// request plus its response), normalised to role/kind/text items, at most 4000 a page. Without
// offset: the start of a transcript, the latest items of a proxied session; next_offset > 0 says
// more items follow.
func tmxConversation(c *gin.Context, a *archive.Archive) {
	page := archive.ConvPage{Offset: -1}
	if raw := strings.TrimSpace(c.Query("offset")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "offset must be a non-negative integer"})
			return
		}
		page.Offset = n
	}
	page.Limit, _ = strconv.Atoi(c.Query("limit"))
	conv, err := a.ConversationPage(c.Request.Context(), c.Query("session_id"), strings.TrimSpace(c.Query("harness")),
		strings.TrimSpace(c.Query("trace_id")), strings.TrimSpace(c.Query("kind")), page)
	switch {
	case errors.Is(err, archive.ErrNoConversation):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case err != nil:
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusOK, conv)
	}
}

// tmxUsageRebuild: POST /tmx/archive/usage/rebuild?harness=&dry_run=1 — restore imported usage
// rows missing from tmx.requests from the archive's stored messages. Never overwrites rows.
func tmxUsageRebuild(c *gin.Context, a *archive.Archive) {
	dry := c.Query("dry_run") == "1" || c.Query("dry_run") == "true"
	res, err := a.RebuildUsage(c.Request.Context(), strings.TrimSpace(c.Query("harness")), dry)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "result": res})
		return
	}
	c.JSON(http.StatusOK, res)
}

// tmxUsageCacheTTL: POST /tmx/archive/usage/backfill-cache-ttl?dry_run=1 — fill cache_write_1h of
// proxied rows from their captured responses and reprice them.
func tmxUsageCacheTTL(c *gin.Context, a *archive.Archive) {
	dry := c.Query("dry_run") == "1" || c.Query("dry_run") == "true"
	res, err := a.BackfillCacheTTL(c.Request.Context(), dry)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "result": res})
		return
	}
	c.JSON(http.StatusOK, res)
}

// tmxSessionDelete: DELETE /tmx/archive/sessions/<harness>:<id> — removes an imported session,
// its messages, source links and imported usage rows (blobs stay).
func tmxSessionDelete(c *gin.Context, a *archive.Archive) {
	id := strings.TrimPrefix(c.Param("id"), "/")
	res, err := a.DeleteSession(c.Request.Context(), id)
	switch {
	case errors.Is(err, archive.ErrSessionNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case err != nil:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error(), "result": res})
	default:
		c.JSON(http.StatusOK, res)
	}
}

func tmxExchangeList(c *gin.Context, a *archive.Archive) {
	from, to, ok := tmxRange(c)
	if !ok {
		return
	}
	limit, _ := strconv.Atoi(c.Query("limit"))
	items, err := a.ListExchanges(c.Request.Context(), c.Query("session_id"), from, to, limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items})
}

func tmxExchangeGet(c *gin.Context, a *archive.Archive) {
	out, err := a.GetExchange(c.Request.Context(), c.Param("trace"))
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, out)
}

func (s *Server) tmxPoolManager() *auth.Manager {
	if s.handlers == nil {
		return nil
	}
	return s.handlers.AuthManager
}
