package middleware

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/tickengine/tick-engine/internal/api/response"
	"github.com/tickengine/tick-engine/internal/domain"
	"golang.org/x/time/rate"
)

// RateLimitMiddleware implements per-tenant token bucket rate limiting.
// Each tenant gets its own rate.Limiter keyed by tenant ID. Limits are
// read from tenant config via domain.ParseQuotaConfig, with fallback to defaults.
type RateLimitMiddleware struct {
	mu           sync.RWMutex
	limiters     map[ulid.ULID]*rate.Limiter
	defaultQPS   float64
	defaultBurst int
}

// NewRateLimiter creates a new per-tenant rate limiter with the given defaults.
func NewRateLimiter(defaultQPS float64, defaultBurst int) *RateLimitMiddleware {
	return &RateLimitMiddleware{
		limiters:     make(map[ulid.ULID]*rate.Limiter),
		defaultQPS:   defaultQPS,
		defaultBurst: defaultBurst,
	}
}

// Handler returns a chi-compatible middleware that enforces per-tenant QPS limits.
// Uses limiter.Allow() (non-blocking) -- rejected requests get 429 with Retry-After.
// Quota response headers are set on EVERY request (even allowed ones).
func (rl *RateLimitMiddleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenantID := TenantIDFromContext(r.Context())
		tenant := TenantFromContext(r.Context())

		limiter := rl.getLimiter(tenantID, tenant)

		// Set quota headers on every response.
		qps, burst := rl.getQuotaParams(tenant)
		rl.setQuotaHeaders(w, limiter, qps, burst)

		if !limiter.Allow() {
			w.Header().Set("Retry-After", "1")
			response.WriteProblem(w, response.TooManyRequests("QPS quota exceeded"))
			return
		}

		next.ServeHTTP(w, r)
	})
}

// getLimiter returns the rate limiter for a tenant, creating one if missing.
// Uses double-checked locking for safe concurrent access.
func (rl *RateLimitMiddleware) getLimiter(tenantID ulid.ULID, tenant *domain.Tenant) *rate.Limiter {
	rl.mu.RLock()
	l, ok := rl.limiters[tenantID]
	rl.mu.RUnlock()
	if ok {
		return l
	}

	rl.mu.Lock()
	defer rl.mu.Unlock()

	// Double-check after write lock.
	if l, ok := rl.limiters[tenantID]; ok {
		return l
	}

	qps, burst := rl.getQuotaParams(tenant)
	l = rate.NewLimiter(rate.Limit(qps), burst)
	rl.limiters[tenantID] = l
	return l
}

// getQuotaParams reads per-tenant limits from config, falling back to defaults.
func (rl *RateLimitMiddleware) getQuotaParams(tenant *domain.Tenant) (qps float64, burst int) {
	if tenant == nil {
		return rl.defaultQPS, rl.defaultBurst
	}

	cfg := domain.ParseQuotaConfig(tenant.Config)
	qps = cfg.QPSLimit
	burst = cfg.QPSBurst

	if qps <= 0 {
		qps = rl.defaultQPS
	}
	if burst <= 0 {
		burst = rl.defaultBurst
	}
	return qps, burst
}

// setQuotaHeaders sets X-Quota-Limit, X-Quota-Remaining, and X-Quota-Reset
// headers on every response per CONTEXT.md locked decision.
func (rl *RateLimitMiddleware) setQuotaHeaders(w http.ResponseWriter, limiter *rate.Limiter, qps float64, burst int) {
	w.Header().Set("X-Quota-Limit", fmt.Sprintf("%.0f", qps))

	// Approximate tokens remaining -- Tokens() returns a float64.
	remaining := int(math.Max(0, limiter.Tokens()))
	w.Header().Set("X-Quota-Remaining", strconv.Itoa(remaining))

	// Reset time: when the bucket will be full again.
	// Approximate as burst-remaining tokens * (1/qps) seconds from now.
	if qps > 0 && remaining < burst {
		deficit := burst - remaining
		resetSeconds := float64(deficit) / qps
		resetTime := time.Now().Add(time.Duration(resetSeconds * float64(time.Second)))
		w.Header().Set("X-Quota-Reset", strconv.FormatInt(resetTime.Unix(), 10))
	} else {
		w.Header().Set("X-Quota-Reset", strconv.FormatInt(time.Now().Unix(), 10))
	}
}
