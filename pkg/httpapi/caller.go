package httpapi

import (
	"log/slog"
	"net/http"
	"strings"
)

const (
	// HeaderXFCC is the header the Envoy sidecar sets with the client
	// certificate of the mTLS peer.
	HeaderXFCC = "X-Forwarded-Client-Cert"
	// DefaultAccessDeniedCode is the business code rendered for a caller
	// outside the allowlist.
	DefaultAccessDeniedCode = "ERR-ACCESS-001"
)

// CallerConfig configures CallerAllowlist.
type CallerConfig struct {
	// Allowed lists the SPIFFE IDs that may call this port, e.g.
	// "spiffe://cluster.local/ns/corporate-portal/sa/bff". Use the same list
	// that generates the port's Istio AuthorizationPolicy. Required.
	Allowed []string
	// Code and ClientCode are rendered for a rejected caller. Code defaults
	// to DefaultAccessDeniedCode; ClientCode defaults to Code.
	Code       string
	ClientCode string
	// Logger records each rejection with the caller's SPIFFE ID. Optional.
	Logger *slog.Logger
}

// CallerAllowlist rejects requests whose mTLS peer is not in the allowlist,
// as defense in depth behind the mesh AuthorizationPolicy.
//
// The peer's SPIFFE ID is read from the X-Forwarded-Client-Cert header set by
// the sidecar. The sidecar must be configured with
// forwardClientCertDetails: SANITIZE_SET, so a caller cannot forge the header.
// A request without the header (no sidecar, or plaintext) is rejected, never
// allowed. Rejections render HTTP 403 with Code.
func CallerAllowlist(cfg CallerConfig, rend Renderer) func(http.Handler) http.Handler {
	allowed := make(map[string]bool, len(cfg.Allowed))
	for _, id := range cfg.Allowed {
		allowed[id] = true
	}
	code := cfg.Code
	if code == "" {
		code = DefaultAccessDeniedCode
	}
	clientCode := cfg.ClientCode
	if clientCode == "" {
		clientCode = code
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	rend = rend.Defaults()

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			caller := CallerID(r)
			if caller != "" && allowed[caller] {
				next.ServeHTTP(w, r)
				return
			}
			log.WarnContext(r.Context(), "caller rejected",
				slog.String("caller", caller),
				slog.String("route", RouteFeature(r)),
			)
			rend.writeProblem(w, r, problem{
				status: http.StatusForbidden, code: code, clientCode: clientCode, message: "caller not allowed",
			})
		})
	}
}

// CallerID returns the SPIFFE ID (the URI field) of the mTLS peer from the
// X-Forwarded-Client-Cert header, or "" when there is none. With several
// elements, the last one (added by the nearest proxy) is used.
func CallerID(r *http.Request) string {
	h := r.Header.Get(HeaderXFCC)
	if h == "" {
		return ""
	}
	elems := splitOutsideQuotes(h, ',')
	for _, pair := range splitOutsideQuotes(elems[len(elems)-1], ';') {
		k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if ok && strings.EqualFold(k, "URI") {
			return strings.Trim(v, `"`)
		}
	}
	return ""
}

func splitOutsideQuotes(s string, sep byte) []string {
	var (
		parts  []string
		start  int
		quoted bool
	)
	for i := 0; i < len(s); i++ {
		switch {
		case s[i] == '\\' && quoted:
			i++ // skip the escaped character
		case s[i] == '"':
			quoted = !quoted
		case s[i] == sep && !quoted:
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	return append(parts, s[start:])
}
