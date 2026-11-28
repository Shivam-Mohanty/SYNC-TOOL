package api

import (
	"net/http"
	"strings"
)

// CORSMiddleware allows configured browser origins with credentials and handles OPTIONS preflight before auth.
func CORSMiddleware(allowedOriginsCSV string) func(http.Handler) http.Handler {
	if strings.TrimSpace(allowedOriginsCSV) == "" {
		allowedOriginsCSV = "http://localhost:3000"
	}

	allowed := make(map[string]struct{})
	for _, raw := range strings.Split(allowedOriginsCSV, ",") {
		norm := strings.TrimRight(strings.TrimSpace(raw), "/")
		if norm != "" {
			allowed[norm] = struct{}{}
		}
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Add("Vary", "Origin")

			origin := strings.TrimSpace(r.Header.Get("Origin"))
			normOrigin := strings.TrimRight(origin, "/")
			if normOrigin != "" {
				if _, ok := allowed[normOrigin]; ok {
					w.Header().Set("Access-Control-Allow-Origin", origin)
					w.Header().Set("Access-Control-Allow-Credentials", "true")
					w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
					w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Workspace-Id, X-Branch-Id, X-Provider, X-Actor-Id")
					w.Header().Set("Access-Control-Max-Age", "86400")
				}
			}

			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
