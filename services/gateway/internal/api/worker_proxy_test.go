package api_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/sync-tool/gateway/internal/api"
	"github.com/sync-tool/gateway/internal/auth"
)

func TestWorkerProxy_RewritesPathHeadersAndEnforcesRBAC(t *testing.T) {
	wsID := "11111111-1111-1111-1111-111111111111"
	branchUUID := "22222222-2222-2222-2222-222222222222"
	conflictID := "33333333-3333-3333-3333-333333333333"

	signer := testSigner(t)
	store := newFakeWorkspaceStore()
	store.branches[wsID] = []api.Branch{{
		ID: branchUUID, WorkspaceID: wsID, Name: "main", MutationVersion: 4, IsActive: true,
	}}
	store.roles[wsID+":u-viewer"] = auth.RoleViewer
	store.roles[wsID+":u-admin"] = auth.RoleAdmin

	var capturedReq *http.Request
	wp, err := api.NewWorkerProxy("http://worker.internal:8000", store, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		capturedReq = r
		rr := httptest.NewRecorder()
		rr.Header().Set("Content-Type", "application/json")
		rr.WriteHeader(http.StatusOK)
		_, _ = rr.WriteString(`{"ok":true}`)
		return rr.Result(), nil
	}))
	if err != nil {
		t.Fatal(err)
	}

	r := chi.NewRouter()
	r.Use(auth.RequireSession(signer))
	r.Route("/api/workspaces/{ws}", func(wr chi.Router) {
		wr.Group(func(vg chi.Router) {
			vg.Use(auth.RequireWorkspaceRole(store, auth.RoleViewer))
			vg.With(auth.ResolveBranch(store)).Get("/branches/{branch}/graph", wp.ServeHTTP)
			vg.With(auth.ResolveBranch(store)).Get("/branches/{branch}/conflicts", wp.ServeHTTP)
			vg.With(auth.ResolveBranch(store)).Post("/branches/{branch}/queen", wp.ServeHTTP)
			vg.With(auth.ResolveBranch(store)).Get("/branches/{branch}/blueprint", wp.ServeHTTP)
		})
		wr.Group(func(ag chi.Router) {
			ag.Use(auth.RequireWorkspaceRole(store, auth.RoleAdmin))
			ag.With(auth.ResolveBranch(store)).Post("/branches/{branch}/conflicts/{conflictId}/approve", wp.ServeHTTP)
			ag.With(auth.ResolveBranch(store)).Post("/branches/{branch}/conflicts/{conflictId}/reject", wp.ServeHTTP)
		})
	})

	sess := func(sub string) string {
		tok, _ := signer.Issue(auth.Claims{
			Sub: sub, Typ: "session", JTI: "j-" + sub,
			EXP: time.Now().Add(time.Hour).Unix(),
		})
		return tok
	}

	// 1. Viewer reads graph with query params & spoofed headers -> rewritten cleanly
	req := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches/main/graph?include=commits", nil)
	req.Header.Set("Authorization", "Bearer "+sess("u-viewer"))
	req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: "should-be-stripped"})
	req.Header.Set("X-Workspace-Id", "spoofed-ws")
	req.Header.Set("X-User-Role", "admin")
	req.Header.Set("X-Spoofed-Custom", "drop-me")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("viewer graph: want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	wantPath := "/internal/workspaces/" + wsID + "/branches/" + branchUUID + "/graph"
	if capturedReq.URL.Path != wantPath || capturedReq.URL.RawQuery != "include=commits" {
		t.Fatalf("unexpected upstream URL: path=%q query=%q", capturedReq.URL.Path, capturedReq.URL.RawQuery)
	}
	if capturedReq.Header.Get("Authorization") != "" || capturedReq.Header.Get("Cookie") != "" || capturedReq.Header.Get("X-Spoofed-Custom") != "" {
		t.Fatalf("untrusted client headers were not stripped: %v", capturedReq.Header)
	}
	if capturedReq.Header.Get("X-Workspace-Id") != wsID ||
		capturedReq.Header.Get("X-Actor-Id") != "u-viewer" ||
		capturedReq.Header.Get("X-Branch-Id") != branchUUID ||
		capturedReq.Header.Get("X-User-Role") != "viewer" {
		t.Fatalf("unexpected trusted headers: %v", capturedReq.Header)
	}

	// 2. Viewer cannot approve conflict -> 403
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/branches/main/conflicts/"+conflictID+"/approve", nil)
	req.Header.Set("Authorization", "Bearer "+sess("u-viewer"))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer approve: want 403, got %d", rec.Code)
	}

	// 3. Admin approves conflict -> 200 and rewritten path
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/branches/main/conflicts/"+conflictID+"/approve", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+sess("u-admin"))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("admin approve: want 200, got %d", rec.Code)
	}
	wantApprovePath := "/internal/workspaces/" + wsID + "/branches/" + branchUUID + "/conflicts/" + conflictID + "/approve"
	if capturedReq.URL.Path != wantApprovePath {
		t.Fatalf("unexpected approve upstream path: %q", capturedReq.URL.Path)
	}
	if capturedReq.Header.Get("X-User-Role") != "admin" {
		t.Fatalf("expected X-User-Role=admin, got %q", capturedReq.Header.Get("X-User-Role"))
	}

	// 4. Invalid conflictId UUID -> 400
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/branches/main/conflicts/not-a-uuid/reject", nil)
	req.Header.Set("Authorization", "Bearer "+sess("u-admin"))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid conflict uuid: want 400, got %d", rec.Code)
	}
}

func TestWorkerProxy_SlashContainingBranchesAndDirectCalls(t *testing.T) {
	wsID := "11111111-1111-1111-1111-111111111111"
	featAuthUUID := "44444444-4444-4444-4444-444444444444"
	featConflictsUUID := "55555555-5555-5555-5555-555555555555"
	conflictID := "33333333-3333-3333-3333-333333333333"

	signer := testSigner(t)
	store := newFakeWorkspaceStore()
	store.branches[wsID] = []api.Branch{
		{ID: featAuthUUID, WorkspaceID: wsID, Name: "feat/auth", MutationVersion: 2, IsActive: true},
		{ID: featConflictsUUID, WorkspaceID: wsID, Name: "feat/conflicts", MutationVersion: 3, IsActive: true},
	}
	store.roles[wsID+":u-viewer"] = auth.RoleViewer
	store.roles[wsID+":u-admin"] = auth.RoleAdmin

	var capturedReq *http.Request
	wp, err := api.NewWorkerProxy("http://worker.internal:8000", store, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		capturedReq = r
		rr := httptest.NewRecorder()
		rr.Header().Set("Content-Type", "application/json")
		rr.WriteHeader(http.StatusOK)
		_, _ = rr.WriteString(`{"ok":true}`)
		return rr.Result(), nil
	}))
	if err != nil {
		t.Fatal(err)
	}

	sess := func(sub string) string {
		tok, _ := signer.Issue(auth.Claims{
			Sub: sub, Typ: "session", JTI: "j-" + sub,
			EXP: time.Now().Add(time.Hour).Unix(),
		})
		return tok
	}

	// Router WITH ResolveBranch middleware
	r := chi.NewRouter()
	r.Use(auth.RequireSession(signer))
	r.Route("/api/workspaces/{ws}", func(wr chi.Router) {
		wr.Group(func(vg chi.Router) {
			vg.Use(auth.RequireWorkspaceRole(store, auth.RoleViewer))
			vg.With(auth.ResolveBranch(store)).Get("/branches/{branch}/graph", wp.ServeHTTP)
			vg.With(auth.ResolveBranch(store)).Get("/branches/{branch}/conflicts", wp.ServeHTTP)
		})
		wr.Group(func(ag chi.Router) {
			ag.Use(auth.RequireWorkspaceRole(store, auth.RoleAdmin))
			ag.With(auth.ResolveBranch(store)).Post("/branches/{branch}/conflicts/{conflictId}/approve", wp.ServeHTTP)
		})
	})

	// 1. GET .../branches/feat%2Fauth/graph -> 200 and clean upstream path
	req := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches/feat%2Fauth/graph?include=commits", nil)
	req.Header.Set("Authorization", "Bearer "+sess("u-viewer"))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("feat%%2Fauth graph: want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	wantGraph := "/internal/workspaces/" + wsID + "/branches/" + featAuthUUID + "/graph"
	if capturedReq.URL.Path != wantGraph {
		t.Fatalf("feat%%2Fauth graph upstream path = %q, want %q", capturedReq.URL.Path, wantGraph)
	}

	// 2. POST .../branches/feat%2Fauth/conflicts/{conflictId}/approve -> 200 and clean upstream path
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/branches/feat%2Fauth/conflicts/"+conflictID+"/approve", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+sess("u-admin"))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("feat%%2Fauth approve: want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	wantApprove := "/internal/workspaces/" + wsID + "/branches/" + featAuthUUID + "/conflicts/" + conflictID + "/approve"
	if capturedReq.URL.Path != wantApprove {
		t.Fatalf("feat%%2Fauth approve upstream path = %q, want %q", capturedReq.URL.Path, wantApprove)
	}

	// 3. Branch named "feat/conflicts" hitting /conflicts -> resolves featConflictsUUID and suffix "conflicts"
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches/feat%2Fconflicts/conflicts", nil)
	req.Header.Set("Authorization", "Bearer "+sess("u-viewer"))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("feat%%2Fconflicts conflicts: want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	wantConflicts := "/internal/workspaces/" + wsID + "/branches/" + featConflictsUUID + "/conflicts"
	if capturedReq.URL.Path != wantConflicts {
		t.Fatalf("feat%%2Fconflicts upstream path = %q, want %q", capturedReq.URL.Path, wantConflicts)
	}

	// 4. Direct WorkerProxy call WITHOUT ResolveBranch middleware (handles feat%2Fauth directly)
	direct := chi.NewRouter()
	direct.Use(auth.RequireSession(signer))
	direct.With(auth.RequireWorkspaceRole(store, auth.RoleViewer)).Get("/api/workspaces/{ws}/branches/{branch}/graph", wp.ServeHTTP)

	capturedReq = nil
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches/feat%2Fauth/graph", nil)
	req.Header.Set("Authorization", "Bearer "+sess("u-viewer"))
	rec = httptest.NewRecorder()
	direct.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("direct WorkerProxy feat%%2Fauth: want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if capturedReq == nil || capturedReq.URL.Path != wantGraph {
		t.Fatalf("direct WorkerProxy upstream path mismatch: %+v", capturedReq)
	}
}
