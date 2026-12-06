package auth

// tokenmaxx fork: the first 429 a client receives carries Retry-After. Before this only a
// cached-cooldown refusal (modelCooldownError, Home errors) had one; a refusal straight from the
// provider reached the client without a hint even though the executor had parsed its deadline.

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// statusOverloaded is Anthropic's non-standard "overloaded" status.
const statusOverloaded = 529

// maxClientRetryAfter caps the hint given to clients. A weekly quota reset days away is still
// reported, as "retry in a day", so a client never sleeps for most of a week on one answer.
const maxClientRetryAfter = 24 * time.Hour

// upstreamRetryAfterHeader returns Retry-After for an upstream refusal whose status allows the
// header (429, 503, 529) and whose executor parsed a deadline. Unknown deadlines get no header.
func upstreamRetryAfterHeader(err error) http.Header {
	switch statusCodeFromError(err) {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable, statusOverloaded:
	default:
		return nil
	}
	retryAfter := retryAfterFromError(err)
	if retryAfter == nil || *retryAfter <= 0 {
		return nil
	}
	return safeRetryAfterHeader(min(*retryAfter, maxClientRetryAfter))
}

// tmxTrustedRetryAfterHeader puts our rules ahead of upstream's per-attempt trusted deadline
// (v8.0.47): a pool-exhausting refusal reports the pool's soonest recovery, which errors.As would
// otherwise skip for the trusted deadline wrapped inside it, and a trusted deadline is capped
// like every other client hint. Nil when neither applies.
func tmxTrustedRetryAfterHeader(err error) http.Header {
	var pool *tmxPoolRetryAfterError
	if errors.As(err, &pool) && pool != nil {
		return safeRetryAfterHeader(min(pool.retryAfter, maxClientRetryAfter))
	}
	// Upstream's pool-cooldown annotation (2026-11 upstream) gets the same client cap.
	var poolCooldown *poolCooldownTerminalError
	if errors.As(err, &poolCooldown) && poolCooldown != nil && !poolCooldown.deadline.IsZero() {
		return safeRetryAfterHeader(min(time.Until(poolCooldown.deadline), maxClientRetryAfter))
	}
	// Upstream's 502/503 pool reconciliation (v8.1.x) gets the same cap. A zero deadline means a
	// healthy sibling can serve now: report no Retry-After (an empty, non-nil header), so an inner
	// per-attempt deadline cannot surface.
	var upstreamPool *poolRetryAfterError
	if errors.As(err, &upstreamPool) && upstreamPool != nil {
		if upstreamPool.deadline.IsZero() {
			return http.Header{}
		}
		return safeRetryAfterHeader(min(time.Until(upstreamPool.deadline), maxClientRetryAfter))
	}
	var trusted *trustedRetryAfterError
	if errors.As(err, &trusted) && trusted != nil && !trusted.deadline.IsZero() {
		return safeRetryAfterHeader(min(time.Until(trusted.deadline), maxClientRetryAfter))
	}
	return nil
}

// tmxPoolRetryAfterError reports the pool's recovery as the client's Retry-After for a refusal that
// exhausted the pool (fork type; upstream's own poolRetryAfterError covers 502/503 reconciliation). The upstream error (status, body, headers) is otherwise unchanged, and the
// per-credential deadlines MarkResult recorded are untouched.
type tmxPoolRetryAfterError struct {
	error
	retryAfter time.Duration
}

func (e *tmxPoolRetryAfterError) Unwrap() error { return e.error }

func (e *tmxPoolRetryAfterError) RetryAfter() *time.Duration {
	retryAfter := e.retryAfter
	return &retryAfter
}

func (e *tmxPoolRetryAfterError) StatusCode() int { return statusCodeFromError(e.error) }

func (e *tmxPoolRetryAfterError) Headers() http.Header {
	var headered interface{ Headers() http.Header }
	if errors.As(e.error, &headered) && headered != nil {
		return headered.Headers()
	}
	return nil
}

// withPoolRetryAfter gives a pool-exhausting upstream refusal (429, 503, 529) the soonest
// recovery among the route's eligible credentials, so the answer doesn't depend on which
// credential was tried last. It is left alone while any eligible credential is usable now or a
// blocked one has no known recovery.
func (m *Manager) withPoolRetryAfter(ctx context.Context, err error, providers []string, model string, opts cliproxyexecutor.Options) error {
	if m == nil || err == nil || m.HomeEnabled() {
		return err
	}
	switch statusCodeFromError(err) {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable, statusOverloaded:
	default:
		return err
	}
	if overloaded, ok := m.overloadRetryAfter(err, providers, model); ok {
		return overloaded
	}
	providerSet := make(map[string]struct{}, len(providers))
	for _, provider := range providers {
		if p := canonicalSchedulingProvider(provider); p != "" {
			providerSet[p] = struct{}{}
		}
	}
	eligibility := authSelectionEligibilityForRequest(ctx, opts)
	pinned := pinnedAuthIDFromMetadata(opts.Metadata)
	registryRef := registry.GetGlobalRegistry()
	now := time.Now()
	var soonest time.Time
	m.mu.RLock()
	defer m.mu.RUnlock()
	for id, a := range m.auths {
		if a == nil || a.Disabled || !eligibility.allows(a, model) || (pinned != "" && pinned != id) {
			continue
		}
		if _, ok := providerSet[canonicalSchedulingProvider(executorKeyFromAuth(a))]; !ok {
			continue
		}
		if model != "" && !m.authSupportsRouteModel(registryRef, a, model) {
			continue
		}
		blocked, _, next := isAuthBlockedForModel(a, m.selectionModelKeyForAuth(a, model), now)
		if !blocked || !next.After(now) {
			return err
		}
		if soonest.IsZero() || next.Before(soonest) {
			soonest = next
		}
	}
	if soonest.IsZero() {
		return err
	}
	return &tmxPoolRetryAfterError{error: err, retryAfter: soonest.Sub(now)}
}
