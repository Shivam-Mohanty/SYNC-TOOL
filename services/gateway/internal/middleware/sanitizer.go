package middleware

import (
	"io"
	"net/http"
	"regexp"
)

var (
	// Regex patterns matching OpenAI, Gemini, Anthropic, Vault, and GitHub secrets
	openAIRegex       = regexp.MustCompile(`sk-[a-zA-Z0-9_\-]{20,}`)
	geminiRegex       = regexp.MustCompile(`AIza[0-9A-Za-z\-_]{35,}`)
	anthropicRegex    = regexp.MustCompile(`ant-[a-zA-Z0-9_\-]{20,}`)
	bearerRegex       = regexp.MustCompile(`(?i)Bearer\s+[^\s"',;]+`)
	vaultTokenRegex   = regexp.MustCompile(`hvs\.[^\s"'\x60,;)]+`)
	githubTokenRegex  = regexp.MustCompile(`(?:gh[pousr]_[A-Za-z0-9_]+|github_pat_[A-Za-z0-9_]+)`)
	vaultHeaderRegex  = regexp.MustCompile(`(?i)("?X-Vault-Token"?\s*[:=]\s*["']?)[^\s"',;]+`)
	clientSecretRegex = regexp.MustCompile(`(?i)("?client_secret"?\s*[:=]\s*["']?)[^\s"',;&]+`)
	queryTokenRegex   = regexp.MustCompile(`(?i)([?&]token=)[^&\s"'\x60,;)]+`)
)

// SanitizeString scrubs secret patterns and replaces them with [REDACTED].
func SanitizeString(s string) string {
	s = openAIRegex.ReplaceAllString(s, "[REDACTED]")
	s = geminiRegex.ReplaceAllString(s, "[REDACTED]")
	s = anthropicRegex.ReplaceAllString(s, "[REDACTED]")
	s = bearerRegex.ReplaceAllString(s, "Bearer [REDACTED]")
	s = vaultTokenRegex.ReplaceAllString(s, "[REDACTED]")
	s = githubTokenRegex.ReplaceAllString(s, "[REDACTED]")
	s = vaultHeaderRegex.ReplaceAllString(s, "${1}[REDACTED]")
	s = clientSecretRegex.ReplaceAllString(s, "${1}[REDACTED]")
	s = queryTokenRegex.ReplaceAllString(s, "${1}[REDACTED]")
	return s
}

// SanitizeBytes scrubs secret patterns from byte slices.
func SanitizeBytes(b []byte) []byte {
	return []byte(SanitizeString(string(b)))
}

// SanitizingWriter wraps an io.Writer to scrub sensitive key patterns before writing to logs.
type SanitizingWriter struct {
	Target io.Writer
}

func (w *SanitizingWriter) Write(p []byte) (n int, err error) {
	sanitized := SanitizeBytes(p)
	_, err = w.Target.Write(sanitized)
	// Return original len(p) to satisfy io.Writer contract
	return len(p), err
}

// LogSanitizerMiddleware provides a hook for request-scoped secret scrubbing;
// outbound slog records are redacted by SanitizingWriter.
func LogSanitizerMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)
	})
}

// SanitizeUpstreamHeaders strips client credentials before forwarding to upstream providers,
// retaining required provider headers.
func SanitizeUpstreamHeaders(headers http.Header) http.Header {
	sanitized := headers.Clone()
	// Strip client-side auth or internal tracking headers
	sanitized.Del("Authorization")
	sanitized.Del("X-Workspace-Id")
	sanitized.Del("X-Branch-Id")
	sanitized.Del("X-Provider")
	sanitized.Del("X-Actor-Id")
	sanitized.Del("Host")
	return sanitized
}
