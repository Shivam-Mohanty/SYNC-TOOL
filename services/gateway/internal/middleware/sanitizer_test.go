package middleware_test

import (
	"bytes"
	"net/http"
	"testing"

	"github.com/sync-tool/gateway/internal/middleware"
)

func TestSanitizeString(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{
			input:    "Error talking to OpenAI with key sk-1234567890abcdefghijklmnopqrstuvwxyz123456",
			expected: "Error talking to OpenAI with key [REDACTED]",
		},
		{
			input:    "Gemini key AIzaSyD-1234567890abcdefghijklmnopqrstu failed",
			expected: "Gemini key [REDACTED] failed",
		},
		{
			input:    "Anthropic key ant-api03-1234567890abcdefghijklmnopq",
			expected: "Anthropic key [REDACTED]",
		},
		{
			input:    "Authorization: Bearer my-secret-jwt-token-xyz",
			expected: "Authorization: Bearer [REDACTED]",
		},
		{
			input:    "Authorization: Bearer abc+/def==",
			expected: "Authorization: Bearer [REDACTED]",
		},
		{
			input:    "Authorization: Bearer tok:secret_part",
			expected: "Authorization: Bearer [REDACTED]",
		},
		{
			input:    `{"Authorization":"Bearer abc+/def=="}`,
			expected: `{"Authorization":"Bearer [REDACTED]"}`,
		},
		{
			input:    "Gemini key AIzaSyD-1234567890abcdefghijklmnopqrstuEXTRA123 failed",
			expected: "Gemini key [REDACTED] failed",
		},
		{
			input:    "Vault failed with token hvs.CAESIJ1234567890abcdef",
			expected: "Vault failed with token [REDACTED]",
		},
		{
			input:    "GitHub tokens ghp_1234567890abcdef and github_pat_abcDEF123456",
			expected: "GitHub tokens [REDACTED] and [REDACTED]",
		},
		{
			input:    `X-Vault-Token: root-dev-token client_secret=my_oauth_secret&code=abc`,
			expected: `X-Vault-Token: [REDACTED] client_secret=[REDACTED]&code=abc`,
		},
		{
			input:    `"X-Vault-Token":"root-token","client_secret":"gh-secret"`,
			expected: `"X-Vault-Token":"[REDACTED]","client_secret":"[REDACTED]"`,
		},
		{
			input:    `GET /api/workspaces/111/ws?token=eyJhbGciOiJFZERTQSJ9.payload.sig HTTP/1.1`,
			expected: `GET /api/workspaces/111/ws?token=[REDACTED] HTTP/1.1`,
		},
		{
			input:    `GET /api/workspaces/111/sse?branch=feat%2Fauth&token=eyJ.abc.def&foo=bar`,
			expected: `GET /api/workspaces/111/sse?branch=feat%2Fauth&token=[REDACTED]&foo=bar`,
		},
	}

	for _, tc := range tests {
		actual := middleware.SanitizeString(tc.input)
		if actual != tc.expected {
			t.Errorf("SanitizeString(%q) = %q, expected %q", tc.input, actual, tc.expected)
		}
	}
}

func TestSanitizingWriter(t *testing.T) {
	var buf bytes.Buffer
	w := &middleware.SanitizingWriter{Target: &buf}

	_, _ = w.Write([]byte("Leaking sk-1234567890abcdefghijklmnopqrstuvwxyz and hvs.secret123 and ghp_secretToken12345 and client_secret=topsecret in logs"))
	if bytes.Contains(buf.Bytes(), []byte("sk-1234567890")) ||
		bytes.Contains(buf.Bytes(), []byte("hvs.secret123")) ||
		bytes.Contains(buf.Bytes(), []byte("ghp_secretToken12345")) ||
		bytes.Contains(buf.Bytes(), []byte("topsecret")) {
		t.Fatalf("sanitizing writer failed to scrub secrets: %s", buf.String())
	}
}

func TestSanitizeUpstreamHeaders(t *testing.T) {
	h := make(http.Header)
	h.Set("Authorization", "Bearer client-secret")
	h.Set("X-Workspace-Id", "ws-123")
	h.Set("Content-Type", "application/json")

	sanitized := middleware.SanitizeUpstreamHeaders(h)
	if sanitized.Get("Authorization") != "" {
		t.Error("expected Authorization header to be stripped")
	}
	if sanitized.Get("X-Workspace-Id") != "" {
		t.Error("expected X-Workspace-Id header to be stripped")
	}
	if sanitized.Get("Content-Type") != "application/json" {
		t.Error("expected Content-Type to be preserved")
	}
}
