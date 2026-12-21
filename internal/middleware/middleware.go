package middleware

import (
	"context"
	"net/http"
	"strings"
	"sync"

	"golang.org/x/time/rate"
)

type ctxKey string

const tenantCtxKey ctxKey = "opspi_tenant_id"

// TenantFromContext extracts the authenticated tenant ID from request context.
func TenantFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(tenantCtxKey).(string); ok && v != "" {
		return v
	}
	return "default"
}

// ParseAPIKeys parses "key1:tenantA,key2:tenantB" into a lookup map.
func ParseAPIKeys(raw string) map[string]string {
	out := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		parts := strings.SplitN(pair, ":", 2)
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			out[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
		}
	}
	return out
}

func isPublicRequest(r *http.Request) bool {
	if r.URL.Path == "/healthz" {
		return true
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		switch r.URL.Path {
		case "/", "/index.html", "/favicon.ico":
			return true
		}
	}
	return false
}

// TenantAuth resolves tenant identity via Bearer API key (strict when apiKeys is non-empty)
// or X-Tenant-ID header (dev mode, defaulting to "default").
func TenantAuth(apiKeys map[string]string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isPublicRequest(r) {
				next.ServeHTTP(w, r)
				return
			}

			var tenantID string
			auth := strings.TrimSpace(r.Header.Get("Authorization"))
			if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
				token := strings.TrimSpace(auth[7:])
				if t, ok := apiKeys[token]; ok {
					tenantID = t
				} else if len(apiKeys) > 0 {
					writeJSONError(w, http.StatusUnauthorized, "invalid bearer api key")
					return
				}
			}

			if tenantID == "" {
				if len(apiKeys) > 0 {
					writeJSONError(w, http.StatusUnauthorized, "missing bearer api key")
					return
				}
				tenantID = strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
				if tenantID == "" {
					tenantID = "default"
				}
			}

			ctx := context.WithValue(r.Context(), tenantCtxKey, tenantID)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// TenantRateLimiter enforces a per-tenant token bucket rate limit.
type TenantRateLimiter struct {
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
	rps      rate.Limit
	burst    int
}

func NewTenantRateLimiter(rps float64, burst int) *TenantRateLimiter {
	if rps <= 0 {
		rps = 20
	}
	if burst <= 0 {
		burst = 40
	}
	return &TenantRateLimiter{
		limiters: make(map[string]*rate.Limiter),
		rps:      rate.Limit(rps),
		burst:    burst,
	}
}

func (rl *TenantRateLimiter) limiterFor(tenantID string) *rate.Limiter {
	rl.mu.Lock()
	defer rl.mu.Unlock()
	l, ok := rl.limiters[tenantID]
	if !ok {
		l = rate.NewLimiter(rl.rps, rl.burst)
		rl.limiters[tenantID] = l
	}
	return l
}

func (rl *TenantRateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isPublicRequest(r) {
			next.ServeHTTP(w, r)
			return
		}
		tenantID := TenantFromContext(r.Context())
		if !rl.limiterFor(tenantID).Allow() {
			writeJSONError(w, http.StatusTooManyRequests, "tenant rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"error":"` + msg + `"}`))
}
