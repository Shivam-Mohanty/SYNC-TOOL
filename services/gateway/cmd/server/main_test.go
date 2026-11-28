package main

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/sync-tool/gateway/internal/api"
	"github.com/sync-tool/gateway/internal/auth"
	"github.com/sync-tool/gateway/internal/realtime"
)

func TestValidateAuthStartup(t *testing.T) {
	if err := validateAuthStartup(true, nil); err == nil {
		t.Fatal("expected error when authRequired=true and db=nil")
	}
	if err := validateAuthStartup(false, nil); err != nil {
		t.Fatalf("expected nil when authRequired=false and db=nil, got %v", err)
	}
}

type routerTestRoleStore struct{}

func (s *routerTestRoleStore) GetWorkspaceRole(_ context.Context, _, _ string) (auth.Role, bool, error) {
	return auth.RoleViewer, true, nil
}
func (s *routerTestRoleStore) ResolveBranchID(_ context.Context, _, branch string) (string, error) {
	if branch == "feat/auth" {
		return "33333333-3333-3333-3333-333333333333", nil
	}
	if branch == "main" || branch == "22222222-2222-2222-2222-222222222222" {
		return "22222222-2222-2222-2222-222222222222", nil
	}
	return "", auth.ErrBranchNotFound
}
func (s *routerTestRoleStore) CheckAPIToken(_ context.Context, _, _, _ string) (auth.Role, bool, error) {
	return auth.RoleContributor, true, nil
}

func TestBuildRouter_RoutesCORSAndAuthSeparation(t *testing.T) {
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		t.Fatal(err)
	}
	signer, err := auth.NewSignerFromSeed(seed)
	if err != nil {
		t.Fatal(err)
	}

	roleStore := &routerTestRoleStore{}
	proxyCalled := false
	workerCalled := false

	router := buildRouter(gatewayRouterConfig{
		AllowedOrigins: "http://localhost:3000",
		AuthRequired:   true,
		Signer:         signer,
		TokenStore:     roleStore,
		RoleStore:      roleStore,
		BranchResolver: roleStore,
		ProxyHandler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxyCalled = true
			w.WriteHeader(http.StatusOK)
		}),
		WorkerProxy: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			workerCalled = true
			w.WriteHeader(http.StatusOK)
		}),
	})

	// 1. /health -> 200
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/health want 200, got %d", rec.Code)
	}

	// 2. CORS preflight OPTIONS -> 204 before auth
	req := httptest.NewRequest(http.MethodOptions, "/api/workspaces", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Credentials") != "true" {
		t.Fatalf("CORS preflight failed: code=%d headers=%v", rec.Code, rec.Header())
	}

	// 3. Unauthenticated /auth/me -> 401
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/auth/me", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /auth/me: want 401, got %d", rec.Code)
	}

	// 4. Session JWT rejected on /v1/chat/completions -> 401
	sessTok, _ := signer.Issue(auth.Claims{
		Sub: "u1", Typ: "session", JTI: "j1", EXP: time.Now().Add(time.Hour).Unix(),
	})
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer "+sessTok)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || proxyCalled {
		t.Fatalf("session token on /v1/*: want 401 and proxy not called, got %d called=%v", rec.Code, proxyCalled)
	}

	// 5. API JWT accepted on /v1/chat/completions -> 200
	apiTok, _ := signer.Issue(auth.Claims{
		Sub: "u1", WS: "11111111-1111-1111-1111-111111111111", Typ: "api", JTI: "j2", EXP: time.Now().Add(time.Hour).Unix(),
	})
	req = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	req.Header.Set("Authorization", "Bearer "+apiTok)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !proxyCalled {
		t.Fatalf("api token on /v1/*: want 200 and proxy called, got %d called=%v", rec.Code, proxyCalled)
	}

	// 6. Session JWT reaches WorkerProxy on /api/workspaces/{ws}/branches/{branch}/graph -> 200
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/11111111-1111-1111-1111-111111111111/branches/main/graph", nil)
	req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sessTok})
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !workerCalled {
		t.Fatalf("session token on worker proxy graph: want 200 and workerCalled=true, got %d called=%v", rec.Code, workerCalled)
	}
	_ = api.Branch{}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestBuildRouter_SlashBranchPercentEncodedEndToEnd(t *testing.T) {
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		t.Fatal(err)
	}
	signer, err := auth.NewSignerFromSeed(seed)
	if err != nil {
		t.Fatal(err)
	}

	wsID := "11111111-1111-1111-1111-111111111111"
	featAuthUUID := "33333333-3333-3333-3333-333333333333"
	roleStore := &routerTestRoleStore{}

	var upstreamPath string
	var upstreamBranchHdr string
	wp, err := api.NewWorkerProxy("http://worker.internal:8000", roleStore, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		upstreamPath = r.URL.Path
		upstreamBranchHdr = r.Header.Get("X-Branch-Id")
		rr := httptest.NewRecorder()
		rr.Header().Set("Content-Type", "application/json")
		rr.WriteHeader(http.StatusOK)
		_, _ = rr.WriteString(`{"ok":true}`)
		return rr.Result(), nil
	}))
	if err != nil {
		t.Fatal(err)
	}

	router := buildRouter(gatewayRouterConfig{
		AllowedOrigins: "http://localhost:3000",
		AuthRequired:   true,
		Signer:         signer,
		TokenStore:     roleStore,
		RoleStore:      roleStore,
		BranchResolver: roleStore,
		WorkerProxy:    wp,
	})

	sessTok, _ := signer.Issue(auth.Claims{
		Sub: "u1", Typ: "session", JTI: "j-slash-e2e", EXP: time.Now().Add(time.Hour).Unix(),
	})

	// 1. httptest.NewRequest preserves RawPath for feat%2Fauth; Chi v5 routes to WorkerProxy with 200
	req := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches/feat%2Fauth/graph", nil)
	if req.URL.RawPath == "" || req.URL.EscapedPath() != "/api/workspaces/"+wsID+"/branches/feat%2Fauth/graph" {
		t.Fatalf("unexpected URL escaping state: Path=%q RawPath=%q EscapedPath=%q", req.URL.Path, req.URL.RawPath, req.URL.EscapedPath())
	}
	req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sessTok})
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("feat%%2Fauth via buildRouter: want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	wantUpstream := "/internal/workspaces/" + wsID + "/branches/" + featAuthUUID + "/graph"
	if upstreamPath != wantUpstream || upstreamBranchHdr != featAuthUUID {
		t.Fatalf("unexpected upstream rewrite: path=%q branchHdr=%q", upstreamPath, upstreamBranchHdr)
	}

	// 2. Request constructed with RawPath cleared but literal %2F in Path also routes to WorkerProxy with 200
	upstreamPath = ""
	upstreamBranchHdr = ""
	req2 := &http.Request{
		Method: http.MethodGet,
		URL: &url.URL{
			Path: "/api/workspaces/" + wsID + "/branches/feat%2Fauth/graph",
		},
		Header: make(http.Header),
	}
	req2.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sessTok})
	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || upstreamPath != wantUpstream {
		t.Fatalf("feat%%2Fauth with empty RawPath: want 200 %q, got %d %q (%s)", wantUpstream, rec2.Code, upstreamPath, rec2.Body.String())
	}
}

type routerTestUserLookup struct{}

func (u *routerTestUserLookup) GetUserProfile(_ context.Context, userID string) (*auth.UserProfile, error) {
	return &auth.UserProfile{
		ID:        userID,
		GitHubID:  42,
		Login:     "alice",
		Name:      "Alice",
		AvatarURL: "https://example.com/a.png",
	}, nil
}

type routerTestRBACStore struct {
	routerTestRoleStore
	members map[string]auth.Role
}

func (s *routerTestRBACStore) GetWorkspaceRole(_ context.Context, ws, user string) (auth.Role, bool, error) {
	r, ok := s.members[ws+":"+user]
	return r, ok, nil
}

type routerHijackRecorder struct {
	*httptest.ResponseRecorder
	conn net.Conn
	rw   *bufio.ReadWriter
}

func (h *routerHijackRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return h.conn, h.rw, nil
}

func TestBuildRouter_WSAndSSEAuthRBACAndBranchRouting(t *testing.T) {
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		t.Fatal(err)
	}
	signer, err := auth.NewSignerFromSeed(seed)
	if err != nil {
		t.Fatal(err)
	}

	wsID := "11111111-1111-1111-1111-111111111111"
	memberID := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	outsiderID := "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"

	store := &routerTestRBACStore{
		members: map[string]auth.Role{
			wsID + ":" + memberID: auth.RoleViewer,
		},
	}

	hub := realtime.NewHub(nil)
	defer hub.Close()

	router := buildRouter(gatewayRouterConfig{
		AllowedOrigins: "http://localhost:3000",
		AuthRequired:   true,
		Signer:         signer,
		TokenStore:     store,
		RoleStore:      store,
		BranchResolver: store,
		UserLookup:     &routerTestUserLookup{},
		RealtimeHub:    hub,
	})

	memberTok, _ := signer.Issue(auth.Claims{
		Sub: memberID, Typ: "session", JTI: "j-mem", EXP: time.Now().Add(time.Hour).Unix(),
	})
	outsiderTok, _ := signer.Issue(auth.Claims{
		Sub: outsiderID, Typ: "session", JTI: "j-out", EXP: time.Now().Add(time.Hour).Unix(),
	})

	// 1. Unauthenticated WS & SSE -> 401
	for _, ep := range []string{"/ws", "/sse"} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+ep, nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated %s: want 401, got %d", ep, rec.Code)
		}
	}

	// 2. ?token= rejected on REST (/api/workspaces) -> 401
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces?token="+memberTok, nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("REST with ?token=: want 401, got %d", rec.Code)
	}

	// 3. Non-member on WS & SSE -> 403
	for _, ep := range []string{"/ws", "/sse"} {
		rec = httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+ep+"?token="+outsiderTok, nil))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("non-member %s: want 403, got %d", ep, rec.Code)
		}
	}

	// 4. Unknown branch -> 404
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws?branch=ghost&token="+memberTok, nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown branch: want 404, got %d", rec.Code)
	}

	// 5. Malformed %ZZ branch -> 400
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/sse?branch=feat%ZZauth&token="+memberTok, nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed branch %%ZZ: want 400, got %d", rec.Code)
	}

	// 6. ?token= + ?branch=feat%2Fauth succeeds WS upgrade through buildRouter (preserving Hijacker across LogSanitizerMiddleware & CORSMiddleware)
	sConn, cConn := net.Pipe()
	defer cConn.Close()
	wsReq := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws?branch=feat%2Fauth&token="+memberTok, nil)
	wsReq.Header.Set("Origin", "http://localhost:3000")
	wsReq.Header.Set("Upgrade", "websocket")
	wsReq.Header.Set("Connection", "Upgrade")
	wsReq.Header.Set("Sec-WebSocket-Version", "13")
	wsReq.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	hRec := &routerHijackRecorder{
		ResponseRecorder: httptest.NewRecorder(),
		conn:             sConn,
		rw:               bufio.NewReadWriter(bufio.NewReader(sConn), bufio.NewWriter(sConn)),
	}
	wsDone := make(chan struct{})
	go func() {
		defer close(wsDone)
		router.ServeHTTP(hRec, wsReq)
	}()

	br := bufio.NewReader(cConn)
	resp, err := http.ReadResponse(br, wsReq)
	if err != nil || resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("WS upgrade through buildRouter failed: resp=%v err=%v", resp, err)
	}
	// Verify resolved branch_id for feat/auth ("33333333-3333-3333-3333-333333333333") appears in hub room count
	deadlineWS := time.Now().Add(time.Second)
	for time.Now().Before(deadlineWS) {
		if hub.RoomClientCount(wsID, "33333333-3333-3333-3333-333333333333") == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if cnt := hub.RoomClientCount(wsID, "33333333-3333-3333-3333-333333333333"); cnt != 1 {
		t.Fatalf("expected 1 client in feat/auth room, got %d", cnt)
	}
	_ = cConn.Close()
	<-wsDone

	// 7. ?token= + omitted ?branch defaults to "main" ("22222222-2222-2222-2222-222222222222") on SSE through buildRouter
	sseCtx, sseCancel := context.WithCancel(context.Background())
	sseReq := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/sse?token="+memberTok, nil).WithContext(sseCtx)
	sseRec := httptest.NewRecorder()
	sseDone := make(chan struct{})
	go func() {
		defer close(sseDone)
		router.ServeHTTP(sseRec, sseReq)
	}()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if hub.RoomClientCount(wsID, "22222222-2222-2222-2222-222222222222") == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	sseCancel()
	<-sseDone
	if sseRec.Code != http.StatusOK || !strings.Contains(sseRec.Body.String(), "event: PRESENCE_STATE") {
		t.Fatalf("SSE through buildRouter failed: code=%d body=%q", sseRec.Code, sseRec.Body.String())
	}
}
