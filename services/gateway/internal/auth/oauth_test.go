package auth_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/sync-tool/gateway/internal/auth"
)

type stubOAuthStore struct {
	user  *auth.UserProfile
	err   error
	calls int
	last  auth.GitHubUser
}

func (s *stubOAuthStore) UpsertGitHubUserAndEnsureWorkspace(_ context.Context, gh auth.GitHubUser) (*auth.UserProfile, error) {
	s.calls++
	s.last = gh
	if s.err != nil {
		return nil, s.err
	}
	return s.user, nil
}

func TestOAuthLogin_SetsStateCookieAndSanitizesRedirect(t *testing.T) {
	tests := []struct {
		name         string
		redirectArg  string
		wantRedirect string
	}{
		{"valid relative", "/conflicts?branch=main", "/conflicts?branch=main"},
		{"empty defaults to root", "", "/"},
		{"rejects external url", "https://evil.com/phish", "/"},
		{"rejects protocol-relative", "//evil.com", "/"},
		{"rejects backslash", `/\evil.com`, "/"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := auth.NewOAuthHandler(auth.OAuthConfig{
				ClientID:     "gh-client-id",
				ClientSecret: "gh-client-secret",
				RedirectURL:  "http://localhost:8080/auth/github/callback",
				OAuthBaseURL: "https://gh-oauth.local",
				FrontendURL:  "http://localhost:3000",
			})

			target := "/auth/github/login"
			if tc.redirectArg != "" {
				target += "?redirect=" + url.QueryEscape(tc.redirectArg)
			}
			req := httptest.NewRequest(http.MethodGet, target, nil)
			rec := httptest.NewRecorder()
			h.Login(rec, req)

			if rec.Code != http.StatusFound {
				t.Fatalf("want 302, got %d", rec.Code)
			}

			var stateCookie, redirectCookie *http.Cookie
			for _, c := range rec.Result().Cookies() {
				switch c.Name {
				case auth.OAuthStateCookieName:
					stateCookie = c
				case auth.OAuthRedirectCookieName:
					redirectCookie = c
				}
			}
			if stateCookie == nil || stateCookie.Value == "" {
				t.Fatal("missing sync_oauth_state cookie")
			}
			if !stateCookie.HttpOnly || stateCookie.SameSite != http.SameSiteLaxMode || stateCookie.MaxAge != 600 {
				t.Fatalf("unexpected state cookie attrs: %+v", stateCookie)
			}
			if redirectCookie == nil || redirectCookie.Value != tc.wantRedirect {
				t.Fatalf("redirect cookie = %+v, want %q", redirectCookie, tc.wantRedirect)
			}

			loc := rec.Header().Get("Location")
			u, err := url.Parse(loc)
			if err != nil {
				t.Fatalf("invalid redirect location %q: %v", loc, err)
			}
			if u.Scheme+"://"+u.Host+u.Path != "https://gh-oauth.local/login/oauth/authorize" {
				t.Fatalf("unexpected authorize base: %s", loc)
			}
			q := u.Query()
			if q.Get("client_id") != "gh-client-id" || q.Get("scope") != "read:user" || q.Get("state") != stateCookie.Value {
				t.Fatalf("unexpected authorize query params: %v", q)
			}
		})
	}
}

func TestOAuthCallback_ErrorCases(t *testing.T) {
	signer := testSigner(t)
	store := &stubOAuthStore{user: &auth.UserProfile{ID: "11111111-1111-1111-1111-111111111111", Login: "alice"}}

	newHandler := func(rt roundTripFunc) *auth.OAuthHandler {
		return auth.NewOAuthHandler(auth.OAuthConfig{
			ClientID:     "cid",
			ClientSecret: "csec",
			OAuthBaseURL: "https://oauth.local",
			APIBaseURL:   "https://api.local",
			FrontendURL:  "http://localhost:3000",
			Transport:    rt,
			Signer:       signer,
			Store:        store,
		})
	}

	// 1. Missing state cookie -> 403
	h := newHandler(nil)
	req := httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=abc&state=xyz", nil)
	rec := httptest.NewRecorder()
	h.Callback(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing state cookie: want 403, got %d", rec.Code)
	}

	// 2. Mismatched state -> 403
	req = httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=abc&state=wrong", nil)
	req.AddCookie(&http.Cookie{Name: auth.OAuthStateCookieName, Value: "expected"})
	rec = httptest.NewRecorder()
	h.Callback(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("mismatched state: want 403, got %d", rec.Code)
	}

	// 3. Missing code -> 400
	req = httptest.NewRequest(http.MethodGet, "/auth/github/callback?state=expected", nil)
	req.AddCookie(&http.Cookie{Name: auth.OAuthStateCookieName, Value: "expected"})
	rec = httptest.NewRecorder()
	h.Callback(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing code: want 400, got %d", rec.Code)
	}

	// 4. GitHub token exchange returns error JSON -> 401
	h = newHandler(func(r *http.Request) (*http.Response, error) {
		rr := httptest.NewRecorder()
		_ = json.NewEncoder(rr).Encode(map[string]string{"error": "bad_verification_code"})
		return rr.Result(), nil
	})
	req = httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=bad&state=s1", nil)
	req.AddCookie(&http.Cookie{Name: auth.OAuthStateCookieName, Value: "s1"})
	rec = httptest.NewRecorder()
	h.Callback(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("github bad code: want 401, got %d", rec.Code)
	}

	// 5. GitHub unreachable -> 502
	h = newHandler(func(r *http.Request) (*http.Response, error) {
		return nil, errors.New("network down")
	})
	req = httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=ok&state=s1", nil)
	req.AddCookie(&http.Cookie{Name: auth.OAuthStateCookieName, Value: "s1"})
	rec = httptest.NewRecorder()
	h.Callback(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("github network err: want 502, got %d", rec.Code)
	}

	// 6. GitHub /user 401 -> 401
	h = newHandler(func(r *http.Request) (*http.Response, error) {
		rr := httptest.NewRecorder()
		if strings.HasSuffix(r.URL.Path, "/access_token") {
			_ = json.NewEncoder(rr).Encode(map[string]string{"access_token": "gho_123"})
			return rr.Result(), nil
		}
		http.Error(rr, "unauthorized", http.StatusUnauthorized)
		return rr.Result(), nil
	})
	req = httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=ok&state=s1", nil)
	req.AddCookie(&http.Cookie{Name: auth.OAuthStateCookieName, Value: "s1"})
	rec = httptest.NewRecorder()
	h.Callback(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("github /user 401: want 401, got %d", rec.Code)
	}
}

func TestOAuthCallback_HappyPathIssuesSessionCookieAndRedirects(t *testing.T) {
	signer := testSigner(t)
	userID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	store := &stubOAuthStore{
		user: &auth.UserProfile{
			ID:        userID,
			GitHubID:  4242,
			Login:     "alice",
			Name:      "Alice Dev",
			AvatarURL: "https://avatars.example/alice.png",
		},
	}

	h := auth.NewOAuthHandler(auth.OAuthConfig{
		ClientID:     "cid",
		ClientSecret: "csec",
		RedirectURL:  "http://localhost:8080/auth/github/callback",
		OAuthBaseURL: "https://oauth.local",
		APIBaseURL:   "https://api.local",
		FrontendURL:  "http://localhost:3000",
		Signer:       signer,
		Store:        store,
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rr := httptest.NewRecorder()
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/login/oauth/access_token":
				if err := r.ParseForm(); err != nil {
					t.Fatal(err)
				}
				if r.Form.Get("code") != "gh-code-1" || r.Form.Get("client_secret") != "csec" {
					t.Fatalf("unexpected token form: %v", r.Form)
				}
				_ = json.NewEncoder(rr).Encode(map[string]string{"access_token": "gho_valid_token"})
			case r.Method == http.MethodGet && r.URL.Path == "/user":
				if r.Header.Get("Authorization") != "Bearer gho_valid_token" {
					http.Error(rr, "bad auth", http.StatusUnauthorized)
					return rr.Result(), nil
				}
				_ = json.NewEncoder(rr).Encode(map[string]any{
					"id":         4242,
					"login":      "alice",
					"name":       "Alice Dev",
					"avatar_url": "https://avatars.example/alice.png",
				})
			default:
				http.NotFound(rr, r)
			}
			return rr.Result(), nil
		}),
	})

	req := httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=gh-code-1&state=state-123", nil)
	req.AddCookie(&http.Cookie{Name: auth.OAuthStateCookieName, Value: "state-123"})
	req.AddCookie(&http.Cookie{Name: auth.OAuthRedirectCookieName, Value: "/ingest"})
	rec := httptest.NewRecorder()
	h.Callback(rec, req)

	if rec.Code != http.StatusFound {
		t.Fatalf("want 302, got %d (%s)", rec.Code, rec.Body.String())
	}
	if loc := rec.Header().Get("Location"); loc != "http://localhost:3000/ingest" {
		t.Fatalf("unexpected redirect Location: %q", loc)
	}
	if store.calls != 1 || store.last.Login != "alice" || store.last.ID != 4242 {
		t.Fatalf("unexpected upsert call: calls=%d last=%+v", store.calls, store.last)
	}

	var sessionCookie *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == auth.SessionCookieName {
			sessionCookie = c
		}
	}
	if sessionCookie == nil || sessionCookie.Value == "" {
		t.Fatal("missing sync_session cookie")
	}
	if !sessionCookie.HttpOnly || sessionCookie.SameSite != http.SameSiteLaxMode || sessionCookie.Path != "/" {
		t.Fatalf("unexpected session cookie attrs: %+v", sessionCookie)
	}

	claims, err := signer.Verify(sessionCookie.Value)
	if err != nil {
		t.Fatalf("Verify session JWT failed: %v", err)
	}
	if claims.Iss != auth.Issuer || claims.Typ != "session" || claims.Sub != userID || claims.JTI == "" {
		t.Fatalf("unexpected session claims: %+v", claims)
	}
}
