package auth_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/sync-tool/gateway/internal/auth"
)

type stubLookup struct {
	tokens   map[string]auth.Role
	branches map[string]string
}

func (s *stubLookup) CheckAPIToken(_ context.Context, jti, ws, sub string) (auth.Role, bool, error) {
	role, ok := s.tokens[jti+":"+ws+":"+sub]
	return role, ok, nil
}

func (s *stubLookup) ResolveBranchID(_ context.Context, ws, branch string) (string, error) {
	if id, ok := s.branches[ws+":"+branch]; ok {
		return id, nil
	}
	return "", auth.ErrBranchNotFound
}

func TestProxyAuth_MatrixAndHeaderRewrite(t *testing.T) {
	signer := testSigner(t)
	contribTok, _ := signer.Issue(auth.Claims{
		Sub: "user-contrib", WS: "ws-1", Typ: "api", JTI: "jti-c",
		EXP: time.Now().Add(time.Hour).Unix(),
	})
	viewerTok, _ := signer.Issue(auth.Claims{
		Sub: "user-viewer", WS: "ws-1", Typ: "api", JTI: "jti-v",
		EXP: time.Now().Add(time.Hour).Unix(),
	})
	revokedTok, _ := signer.Issue(auth.Claims{
		Sub: "user-contrib", WS: "ws-1", Typ: "api", JTI: "jti-revoked",
		EXP: time.Now().Add(time.Hour).Unix(),
	})

	store := &stubLookup{
		tokens: map[string]auth.Role{
			"jti-c:ws-1:user-contrib": auth.RoleContributor,
			"jti-v:ws-1:user-viewer":  auth.RoleViewer,
		},
		branches: map[string]string{
			"ws-1:main":                                "branch-uuid-main",
			"ws-1:branch-uuid-main":                   "branch-uuid-main",
		},
	}

	var gotWS, gotActor, gotBranch string
	downstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotWS = r.Header.Get("X-Workspace-Id")
		gotActor = r.Header.Get("X-Actor-Id")
		gotBranch = r.Header.Get("X-Branch-Id")
		w.WriteHeader(http.StatusOK)
	})
	mw := auth.ProxyAuth(signer, store, auth.RoleContributor)(downstream)

	// 1. Missing token -> 401
	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token: want 401, got %d", rec.Code)
	}

	// 2. Bad token -> 401
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer not-a-jwt")
	rec = httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad token: want 401, got %d", rec.Code)
	}

	// 3. Spoofed X-Workspace-Id -> 403
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer "+contribTok)
	req.Header.Set("X-Workspace-Id", "ws-victim")
	rec = httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("spoofed workspace: want 403, got %d", rec.Code)
	}

	// 4. Revoked token -> 403
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer "+revokedTok)
	rec = httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("revoked token: want 403, got %d", rec.Code)
	}

	// 5. Viewer role -> 403
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer "+viewerTok)
	rec = httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer role: want 403, got %d", rec.Code)
	}

	// 6. Unknown branch -> 400
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer "+contribTok)
	req.Header.Set("X-Branch-Id", "ghost")
	rec = httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown branch: want 400, got %d", rec.Code)
	}

	// 7. Valid token + spoofed X-Actor-Id + default branch -> 200 with rewritten headers
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer "+contribTok)
	req.Header.Set("X-Actor-Id", "spoofed-actor")
	rec = httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid request: want 200, got %d", rec.Code)
	}
	if gotWS != "ws-1" || gotActor != "user-contrib" || gotBranch != "branch-uuid-main" {
		t.Fatalf("headers not rewritten: ws=%q actor=%q branch=%q", gotWS, gotActor, gotBranch)
	}
}

type countingDriver struct {
	queries int
	value   string
}

func (d *countingDriver) Open(_ string) (driver.Conn, error) { return &countingConn{d: d}, nil }

type countingConn struct{ d *countingDriver }

func (c *countingConn) Prepare(_ string) (driver.Stmt, error) { return nil, nil }
func (c *countingConn) Close() error                              { return nil }
func (c *countingConn) Begin() (driver.Tx, error)                 { return nil, nil }
func (c *countingConn) QueryContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	c.d.queries++
	return &singleColRows{val: c.d.value}, nil
}

type singleColRows struct {
	val  string
	done bool
}

func (r *singleColRows) Columns() []string { return []string{"col"} }
func (r *singleColRows) Close() error      { return nil }
func (r *singleColRows) Next(dest []driver.Value) error {
	if r.done || r.val == "" {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

func TestDBTokenStore_CachesCheckAPITokenAndResolvesBranch(t *testing.T) {
	drv := &countingDriver{value: "contributor"}
	sql.Register("counting_token_driver", drv)
	db, err := sql.Open("counting_token_driver", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store := auth.NewDBTokenStore(db, time.Minute)
	role1, ok1, err := store.CheckAPIToken(context.Background(), "j1", "ws1", "u1")
	if err != nil || !ok1 || role1 != auth.RoleContributor {
		t.Fatalf("first CheckAPIToken unexpected: role=%q ok=%v err=%v", role1, ok1, err)
	}
	role2, ok2, err := store.CheckAPIToken(context.Background(), "j1", "ws1", "u1")
	if err != nil || !ok2 || role2 != auth.RoleContributor {
		t.Fatalf("cached CheckAPIToken unexpected: role=%q ok=%v err=%v", role2, ok2, err)
	}
	if drv.queries != 1 {
		t.Fatalf("expected 1 SQL query due to cache hit, got %d", drv.queries)
	}

	drv.value = "branch-uuid-123"
	br, err := store.ResolveBranchID(context.Background(), "ws1", "main")
	if err != nil || br != "branch-uuid-123" {
		t.Fatalf("ResolveBranchID failed: br=%q err=%v", br, err)
	}

	// Test InvalidateAPIToken clears cache so DB is queried again
	drv.value = ""
	store.InvalidateAPIToken("j1")
	_, ok3, err := store.CheckAPIToken(context.Background(), "j1", "ws1", "u1")
	if err != nil || ok3 {
		t.Fatalf("expected invalidated token to miss/return inactive, got ok=%v err=%v", ok3, err)
	}
	if drv.queries != 3 {
		t.Fatalf("expected 3 SQL queries after cache invalidation + branch resolve, got %d", drv.queries)
	}

	// Test GetWorkspaceRole
	drv.value = "admin"
	wsRole, found, err := store.GetWorkspaceRole(context.Background(), "ws1", "u1")
	if err != nil || !found || wsRole != auth.RoleAdmin {
		t.Fatalf("GetWorkspaceRole failed: role=%q found=%v err=%v", wsRole, found, err)
	}
}

type stubRoleLookup struct {
	roles    map[string]auth.Role
	branches map[string]string
}

func (s *stubRoleLookup) GetWorkspaceRole(_ context.Context, ws, user string) (auth.Role, bool, error) {
	r, ok := s.roles[ws+":"+user]
	return r, ok, nil
}

func (s *stubRoleLookup) ResolveBranchID(_ context.Context, ws, branch string) (string, error) {
	if id, ok := s.branches[ws+":"+branch]; ok {
		return id, nil
	}
	return "", auth.ErrBranchNotFound
}

func TestRequireSession_CookieBearerAndRejectsAPI(t *testing.T) {
	signer := testSigner(t)
	sessionTok, _ := signer.Issue(auth.Claims{
		Sub: "user-1", Typ: "session", JTI: "jti-s1",
		EXP: time.Now().Add(time.Hour).Unix(),
	})
	apiTok, _ := signer.Issue(auth.Claims{
		Sub: "user-1", WS: "ws-1", Typ: "api", JTI: "jti-a1",
		EXP: time.Now().Add(time.Hour).Unix(),
	})
	expiredTok, _ := signer.Issue(auth.Claims{
		Sub: "user-1", Typ: "session", JTI: "jti-exp",
		EXP: time.Now().Add(-time.Minute).Unix(),
	})

	var gotUser string
	h := auth.RequireSession(signer)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUser, _ = auth.UserIDFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	// Missing token -> 401
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/auth/me", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token: want 401, got %d", rec.Code)
	}

	// API token -> 401
	req := httptest.NewRequest(http.MethodGet, "/auth/me", nil)
	req.Header.Set("Authorization", "Bearer "+apiTok)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("api token on RequireSession: want 401, got %d", rec.Code)
	}

	// Expired session token -> 401
	req = httptest.NewRequest(http.MethodGet, "/auth/me", nil)
	req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: expiredTok})
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expired token: want 401, got %d", rec.Code)
	}

	// Cookie -> 200
	gotUser = ""
	req = httptest.NewRequest(http.MethodGet, "/auth/me", nil)
	req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sessionTok})
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || gotUser != "user-1" {
		t.Fatalf("cookie auth: want 200 user-1, got %d %q", rec.Code, gotUser)
	}

	// Bearer -> 200
	gotUser = ""
	req = httptest.NewRequest(http.MethodGet, "/auth/me", nil)
	req.Header.Set("Authorization", "Bearer "+sessionTok)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || gotUser != "user-1" {
		t.Fatalf("bearer auth: want 200 user-1, got %d %q", rec.Code, gotUser)
	}
}

func TestRequireWorkspaceRole_And_ResolveBranch(t *testing.T) {
	signer := testSigner(t)
	wsID := "11111111-1111-1111-1111-111111111111"
	branchUUID := "22222222-2222-2222-2222-222222222222"

	store := &stubRoleLookup{
		roles: map[string]auth.Role{
			wsID + ":u-viewer": auth.RoleViewer,
			wsID + ":u-admin":  auth.RoleAdmin,
		},
		branches: map[string]string{
			wsID + ":main":       branchUUID,
			wsID + ":" + branchUUID: branchUUID,
		},
	}

	r := chi.NewRouter()
	r.Use(auth.RequireSession(signer))
	r.With(auth.RequireWorkspaceRole(store, auth.RoleContributor)).Post("/api/workspaces/{ws}/branches", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})
	r.With(auth.RequireWorkspaceRole(store, auth.RoleViewer), auth.ResolveBranch(store)).Get("/api/workspaces/{ws}/branches/{branch}/graph", func(w http.ResponseWriter, r *http.Request) {
		ws := r.Header.Get("X-Workspace-Id")
		actor := r.Header.Get("X-Actor-Id")
		role := r.Header.Get("X-User-Role")
		br := r.Header.Get("X-Branch-Id")
		_, _ = w.Write([]byte(strings.Join([]string{ws, actor, role, br}, "|")))
	})

	issueSess := func(sub string) string {
		tok, _ := signer.Issue(auth.Claims{
			Sub: sub, Typ: "session", JTI: "j-" + sub,
			EXP: time.Now().Add(time.Hour).Unix(),
		})
		return tok
	}

	// Non-UUID workspace -> 400
	req := httptest.NewRequest(http.MethodPost, "/api/workspaces/not-a-uuid/branches", nil)
	req.Header.Set("Authorization", "Bearer "+issueSess("u-admin"))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("non-uuid ws: want 400, got %d", rec.Code)
	}

	// Non-member -> 403
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/branches", nil)
	req.Header.Set("Authorization", "Bearer "+issueSess("u-stranger"))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("non-member: want 403, got %d", rec.Code)
	}

	// Viewer on contributor route -> 403
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/branches", nil)
	req.Header.Set("Authorization", "Bearer "+issueSess("u-viewer"))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer on contributor route: want 403, got %d", rec.Code)
	}

	// Unknown branch -> 404
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches/ghost/graph", nil)
	req.Header.Set("Authorization", "Bearer "+issueSess("u-viewer"))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown branch: want 404, got %d", rec.Code)
	}

	// Viewer on graph with spoofed headers -> 200 and headers overwritten
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches/main/graph", nil)
	req.Header.Set("Authorization", "Bearer "+issueSess("u-viewer"))
	req.Header.Set("X-User-Role", "admin")
	req.Header.Set("X-Actor-Id", "spoofed")
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid viewer graph: want 200, got %d", rec.Code)
	}
	wantBody := wsID + "|u-viewer|viewer|" + branchUUID
	if rec.Body.String() != wantBody {
		t.Fatalf("expected rewritten headers %q, got %q", wantBody, rec.Body.String())
	}
}

func TestResolveBranch_PercentEncodedSlashAndMalformedEscape(t *testing.T) {
	signer := testSigner(t)
	wsID := "11111111-1111-1111-1111-111111111111"
	featBranchUUID := "44444444-4444-4444-4444-444444444444"

	store := &stubRoleLookup{
		roles: map[string]auth.Role{
			wsID + ":u-viewer": auth.RoleViewer,
		},
		branches: map[string]string{
			wsID + ":feat/auth": featBranchUUID,
		},
	}

	r := chi.NewRouter()
	r.Use(auth.RequireSession(signer))
	r.With(auth.RequireWorkspaceRole(store, auth.RoleViewer), auth.ResolveBranch(store)).Get("/api/workspaces/{ws}/branches/{branch}/graph", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(r.Header.Get("X-Branch-Id")))
	})

	tok, _ := signer.Issue(auth.Claims{
		Sub: "u-viewer", Typ: "session", JTI: "j-slash",
		EXP: time.Now().Add(time.Hour).Unix(),
	})

	// 1. %2F-encoded slash branch resolves to "feat/auth" UUID
	req := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches/feat%2Fauth/graph", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != featBranchUUID {
		t.Fatalf("feat%%2Fauth branch: want 200 with %q, got %d %q", featBranchUUID, rec.Code, rec.Body.String())
	}

	// 2. Malformed percent-encoding -> 400 Bad Request
	req = &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Path: "/api/workspaces/" + wsID + "/branches/feat%ZZauth/graph"},
		Header: make(http.Header),
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed percent-encoding: want 400, got %d", rec.Code)
	}

	// 3. Whitespace-only percent-encoded branch -> 400 Bad Request
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches/%20/graph", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("whitespace-only branch: want 400, got %d", rec.Code)
	}
}

func TestRequireSessionWithQuery_And_ResolveBranchQueryParam(t *testing.T) {
	signer := testSigner(t)
	wsID := "11111111-1111-1111-1111-111111111111"
	mainBranchUUID := "22222222-2222-2222-2222-222222222222"
	featBranchUUID := "44444444-4444-4444-4444-444444444444"

	store := &stubRoleLookup{
		roles: map[string]auth.Role{
			wsID + ":u-viewer": auth.RoleViewer,
		},
		branches: map[string]string{
			wsID + ":main":      mainBranchUUID,
			wsID + ":feat/auth": featBranchUUID,
		},
	}

	sessTok, _ := signer.Issue(auth.Claims{
		Sub: "u-viewer", Typ: "session", JTI: "j-q",
		EXP: time.Now().Add(time.Hour).Unix(),
	})
	apiTok, _ := signer.Issue(auth.Claims{
		Sub: "u-viewer", WS: wsID, Typ: "api", JTI: "j-api",
		EXP: time.Now().Add(time.Hour).Unix(),
	})

	r := chi.NewRouter()
	r.With(auth.RequireSession(signer)).Get("/rest", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	r.With(auth.RequireSessionWithQuery(signer), auth.RequireWorkspaceRole(store, auth.RoleViewer), auth.ResolveBranch(store)).Get("/api/workspaces/{ws}/ws", func(w http.ResponseWriter, r *http.Request) {
		br, _ := auth.BranchIDFromContext(r.Context())
		_, _ = w.Write([]byte(br))
	})

	// 1. REST route MUST still reject ?token=
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/rest?token="+sessTok, nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("REST route with ?token=: want 401, got %d", rec.Code)
	}

	// 2. WS route rejects typ=="api" via ?token=
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws?token="+apiTok, nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("WS route with api ?token=: want 401, got %d", rec.Code)
	}

	// 3. WS route accepts ?token= + omitted ?branch -> defaults to "main"
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws?token="+sessTok, nil))
	if rec.Code != http.StatusOK || rec.Body.String() != mainBranchUUID {
		t.Fatalf("WS omitted branch: want 200 %q, got %d %q", mainBranchUUID, rec.Code, rec.Body.String())
	}

	// 4. WS route resolves ?branch=feat%2Fauth
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws?branch=feat%2Fauth&token="+sessTok, nil))
	if rec.Code != http.StatusOK || rec.Body.String() != featBranchUUID {
		t.Fatalf("WS feat%%2Fauth: want 200 %q, got %d %q", featBranchUUID, rec.Code, rec.Body.String())
	}

	// 5. Malformed ?branch=feat%ZZauth -> 400
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws?branch=feat%ZZauth&token="+sessTok, nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed ?branch=%%ZZ: want 400, got %d", rec.Code)
	}

	// 6. Whitespace ?branch=%20 -> 400
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws?branch=%20&token="+sessTok, nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("whitespace ?branch=%%20: want 400, got %d", rec.Code)
	}

	// 7. Unknown ?branch=ghost -> 404
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws?branch=ghost&token="+sessTok, nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown ?branch=ghost: want 404, got %d", rec.Code)
	}
}

