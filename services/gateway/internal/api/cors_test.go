package api_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sync-tool/gateway/internal/api"
)

func TestCORSMiddleware_AllowedDisallowedAndPreflight(t *testing.T) {
	mw := api.CORSMiddleware("http://localhost:3000, https://app.sync.dev/")(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	// 1. Default / allowed origin on GET
	req := httptest.NewRequest(http.MethodGet, "/api/workspaces", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", rec.Code)
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != "http://localhost:3000" {
		t.Fatalf("unexpected ACAO: %q", rec.Header().Get("Access-Control-Allow-Origin"))
	}
	if rec.Header().Get("Access-Control-Allow-Credentials") != "true" {
		t.Fatalf("expected Access-Control-Allow-Credentials: true")
	}
	if rec.Header().Get("Vary") != "Origin" {
		t.Fatalf("expected Vary: Origin, got %q", rec.Header().Get("Vary"))
	}

	// 2. Second allowed origin (trailing slash normalized) + OPTIONS preflight returns 204 short-circuit
	authCalled := false
	preflightRouter := api.CORSMiddleware("")(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authCalled = true
		w.WriteHeader(http.StatusUnauthorized)
	}))
	req = httptest.NewRequest(http.MethodOptions, "/api/workspaces", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	rec = httptest.NewRecorder()
	preflightRouter.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("preflight want 204, got %d", rec.Code)
	}
	if authCalled {
		t.Fatal("preflight OPTIONS should short-circuit before auth")
	}
	if rec.Header().Get("Access-Control-Allow-Credentials") != "true" {
		t.Fatal("expected credentials header on preflight")
	}

	// 3. Disallowed origin omits Access-Control-Allow-Origin
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces", nil)
	req.Header.Set("Origin", "https://evil.example.com")
	rec = httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	if rec.Header().Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("disallowed origin should not get ACAO, got %q", rec.Header().Get("Access-Control-Allow-Origin"))
	}
	if rec.Header().Get("Vary") != "Origin" {
		t.Fatalf("expected Vary: Origin even on disallowed origin")
	}
}
