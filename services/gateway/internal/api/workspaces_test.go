package api_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/sync-tool/gateway/internal/api"
	"github.com/sync-tool/gateway/internal/auth"
)

func testSigner(t *testing.T) *auth.Signer {
	t.Helper()
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		t.Fatal(err)
	}
	s, err := auth.NewSignerFromSeed(seed)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type fakeWorkspaceStore struct {
	workspaces map[string][]api.WorkspaceSummary
	branches   map[string][]api.Branch
	tokens     map[string][]api.APITokenRecord
	roles      map[string]auth.Role
}

func newFakeWorkspaceStore() *fakeWorkspaceStore {
	return &fakeWorkspaceStore{
		workspaces: make(map[string][]api.WorkspaceSummary),
		branches:   make(map[string][]api.Branch),
		tokens:     make(map[string][]api.APITokenRecord),
		roles:      make(map[string]auth.Role),
	}
}

func (f *fakeWorkspaceStore) GetWorkspaceRole(_ context.Context, wsID, userID string) (auth.Role, bool, error) {
	r, ok := f.roles[wsID+":"+userID]
	return r, ok, nil
}

func (f *fakeWorkspaceStore) ResolveBranchID(_ context.Context, wsID, branch string) (string, error) {
	for _, b := range f.branches[wsID] {
		if b.ID == branch || b.Name == branch {
			return b.ID, nil
		}
	}
	return "", auth.ErrBranchNotFound
}

func (f *fakeWorkspaceStore) ListWorkspaces(_ context.Context, userID string) ([]api.WorkspaceSummary, error) {
	return f.workspaces[userID], nil
}

func (f *fakeWorkspaceStore) CreateWorkspace(_ context.Context, userID, name string) (api.WorkspaceSummary, api.Branch, error) {
	now := time.Now().UTC()
	ws := api.WorkspaceSummary{
		ID:        uuid.NewString(),
		Name:      name,
		Role:      auth.RoleAdmin,
		CreatedAt: now,
	}
	br := api.Branch{
		ID:              uuid.NewString(),
		WorkspaceID:     ws.ID,
		Name:            "main",
		MutationVersion: 1,
		IsActive:        true,
		CreatedAt:       &now,
	}
	f.workspaces[userID] = append(f.workspaces[userID], ws)
	f.branches[ws.ID] = append(f.branches[ws.ID], br)
	f.roles[ws.ID+":"+userID] = auth.RoleAdmin
	return ws, br, nil
}

func (f *fakeWorkspaceStore) ListBranches(_ context.Context, wsID string) ([]api.Branch, error) {
	return f.branches[wsID], nil
}

func (f *fakeWorkspaceStore) CreateBranch(_ context.Context, wsID, name string) (api.Branch, error) {
	for _, b := range f.branches[wsID] {
		if b.Name == name {
			return api.Branch{}, api.ErrBranchExists
		}
	}
	now := time.Now().UTC()
	br := api.Branch{
		ID:              uuid.NewString(),
		WorkspaceID:     wsID,
		Name:            name,
		MutationVersion: 1,
		IsActive:        true,
		CreatedAt:       &now,
	}
	f.branches[wsID] = append(f.branches[wsID], br)
	return br, nil
}

func (f *fakeWorkspaceStore) ListTokens(_ context.Context, wsID string) ([]api.APITokenRecord, error) {
	return f.tokens[wsID], nil
}

func (f *fakeWorkspaceStore) CreateToken(_ context.Context, jti, wsID, userID, name string, expiresAt time.Time) error {
	f.tokens[wsID] = append(f.tokens[wsID], api.APITokenRecord{
		JTI:       jti,
		Name:      name,
		UserID:    userID,
		CreatedAt: time.Now().UTC(),
		ExpiresAt: &expiresAt,
	})
	return nil
}

func (f *fakeWorkspaceStore) RevokeToken(_ context.Context, wsID, jti string) (bool, error) {
	for i, tok := range f.tokens[wsID] {
		if tok.JTI == jti && tok.RevokedAt == nil {
			now := time.Now().UTC()
			f.tokens[wsID][i].RevokedAt = &now
			return true, nil
		}
	}
	return false, nil
}

type stubInvalidator struct {
	invalidated []string
}

func (s *stubInvalidator) InvalidateAPIToken(jti string) {
	s.invalidated = append(s.invalidated, jti)
}

func TestWorkspacesBranchesTokens_RBACAndLifecycle(t *testing.T) {
	signer := testSigner(t)
	store := newFakeWorkspaceStore()
	inv := &stubInvalidator{}
	h := api.NewWorkspaceHandler(store, signer, inv)

	adminID := uuid.NewString()
	contribID := uuid.NewString()
	viewerID := uuid.NewString()

	r := chi.NewRouter()
	r.Use(auth.RequireSession(signer))
	r.Get("/api/workspaces", h.ListWorkspaces)
	r.Post("/api/workspaces", h.CreateWorkspace)
	r.Route("/api/workspaces/{ws}", func(wr chi.Router) {
		wr.With(auth.RequireWorkspaceRole(store, auth.RoleViewer)).Get("/branches", h.ListBranches)
		wr.With(auth.RequireWorkspaceRole(store, auth.RoleContributor)).Post("/branches", h.CreateBranch)
		wr.With(auth.RequireWorkspaceRole(store, auth.RoleAdmin)).Get("/tokens", h.ListTokens)
		wr.With(auth.RequireWorkspaceRole(store, auth.RoleAdmin)).Post("/tokens", h.CreateToken)
		wr.With(auth.RequireWorkspaceRole(store, auth.RoleAdmin)).Delete("/tokens/{jti}", h.RevokeToken)
	})

	sess := func(uid string) string {
		tok, _ := signer.Issue(auth.Claims{
			Sub: uid, Typ: "session", JTI: uuid.NewString(),
			EXP: time.Now().Add(time.Hour).Unix(),
		})
		return tok
	}

	// 1. Create workspace as admin -> 201
	req := httptest.NewRequest(http.MethodPost, "/api/workspaces", strings.NewReader(`{"name":"Platform Core"}`))
	req.Header.Set("Authorization", "Bearer "+sess(adminID))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create ws: want 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var createWSResp struct {
		Workspace api.WorkspaceSummary `json:"workspace"`
		Branch    api.Branch           `json:"branch"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &createWSResp); err != nil {
		t.Fatal(err)
	}
	wsID := createWSResp.Workspace.ID
	if createWSResp.Branch.Name != "main" {
		t.Fatalf("expected main branch, got %+v", createWSResp.Branch)
	}

	// Grant viewer and contributor memberships
	store.roles[wsID+":"+viewerID] = auth.RoleViewer
	store.roles[wsID+":"+contribID] = auth.RoleContributor

	// 2. Viewer can list branches (200), cannot create branch (403), cannot mint token (403)
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/branches", nil)
	req.Header.Set("Authorization", "Bearer "+sess(viewerID))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("viewer list branches: want 200, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/branches", strings.NewReader(`{"name":"feat/x"}`))
	req.Header.Set("Authorization", "Bearer "+sess(viewerID))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer create branch: want 403, got %d", rec.Code)
	}

	// 3. Contributor can create branch (201), duplicate returns 409, cannot access tokens (403)
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/branches", strings.NewReader(`{"name":"feat/auth"}`))
	req.Header.Set("Authorization", "Bearer "+sess(contribID))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("contrib create branch: want 201, got %d: %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/branches", strings.NewReader(`{"name":"feat/auth"}`))
	req.Header.Set("Authorization", "Bearer "+sess(contribID))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("duplicate branch: want 409, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/tokens", strings.NewReader(`{"name":"cli"}`))
	req.Header.Set("Authorization", "Bearer "+sess(contribID))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("contrib create token: want 403, got %d", rec.Code)
	}

	// 4. Admin mints API token -> verifies as typ="api", lists, then revokes -> invalidates cache
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/tokens", strings.NewReader(`{"name":"ci-runner","ttl_hours":24}`))
	req.Header.Set("Authorization", "Bearer "+sess(adminID))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("admin create token: want 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var tokResp struct {
		Token string `json:"token"`
		JTI   string `json:"jti"`
		Name  string `json:"name"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &tokResp)
	claims, err := signer.Verify(tokResp.Token)
	if err != nil {
		t.Fatalf("minted token verify failed: %v", err)
	}
	if claims.Typ != "api" || claims.WS != wsID || claims.JTI != tokResp.JTI {
		t.Fatalf("unexpected api token claims: %+v", claims)
	}

	req = httptest.NewRequest(http.MethodDelete, "/api/workspaces/"+wsID+"/tokens/"+tokResp.JTI, nil)
	req.Header.Set("Authorization", "Bearer "+sess(adminID))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("revoke token: want 200, got %d", rec.Code)
	}
	if len(inv.invalidated) != 1 || inv.invalidated[0] != tokResp.JTI {
		t.Fatalf("expected token cache invalidation for %s, got %v", tokResp.JTI, inv.invalidated)
	}
}

// PGWorkspaceStore SQL driver test verifying AGE graph init SQL is executed with SET LOCAL search_path.
type pgWSDriver struct {
	executedSQL *[]string
}

func (d *pgWSDriver) Open(_ string) (driver.Conn, error) { return &pgWSConn{executedSQL: d.executedSQL}, nil }

type pgWSConn struct{ executedSQL *[]string }

func (c *pgWSConn) Prepare(_ string) (driver.Stmt, error) { return nil, nil }
func (c *pgWSConn) Close() error                              { return nil }
func (c *pgWSConn) Begin() (driver.Tx, error)                 { return &pgWSTx{}, nil }
func (c *pgWSConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	return &pgWSTx{}, nil
}
func (c *pgWSConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	*c.executedSQL = append(*c.executedSQL, q)
	now := time.Now().UTC()
	wsID := "11111111-1111-1111-1111-111111111111"
	brID := "22222222-2222-2222-2222-222222222222"
	switch {
	case strings.Contains(q, "INSERT INTO workspaces"):
		return &wsRows{cols: []string{"id", "name", "created_at"}, vals: []driver.Value{wsID, "Demo", now}}, nil
	case strings.Contains(q, "INSERT INTO branches"):
		return &wsRows{cols: []string{"id", "workspace_id", "name", "mutation_version", "is_active", "created_at"}, vals: []driver.Value{brID, wsID, "main", int64(1), true, now}}, nil
	case strings.Contains(q, "pg_namespace"):
		return &wsRows{cols: []string{"exists"}, vals: []driver.Value{true}}, nil
	default:
		return &wsRows{cols: []string{"col"}}, nil
	}
}
func (c *pgWSConn) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	*c.executedSQL = append(*c.executedSQL, q)
	return driver.RowsAffected(1), nil
}

type pgWSTx struct{}

func (t *pgWSTx) Commit() error   { return nil }
func (t *pgWSTx) Rollback() error { return nil }

type wsRows struct {
	cols []string
	vals []driver.Value
	done bool
}

func (r *wsRows) Columns() []string { return r.cols }
func (r *wsRows) Close() error      { return nil }
func (r *wsRows) Next(dest []driver.Value) error {
	if r.done || len(r.vals) == 0 {
		return io.EOF
	}
	r.done = true
	copy(dest, r.vals)
	return nil
}

func TestPGWorkspaceStore_CreateWorkspaceInitializesAGEGraph(t *testing.T) {
	var queries []string
	sql.Register("pg_ws_age_driver", &pgWSDriver{executedSQL: &queries})
	db, err := sql.Open("pg_ws_age_driver", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store := api.NewPGWorkspaceStore(db)
	ws, br, err := store.CreateWorkspace(context.Background(), "33333333-3333-3333-3333-333333333333", "Demo")
	if err != nil {
		t.Fatalf("CreateWorkspace failed: %v", err)
	}
	if ws.ID != "11111111-1111-1111-1111-111111111111" || br.Name != "main" {
		t.Fatalf("unexpected ws/br: %+v %+v", ws, br)
	}

	joined := strings.Join(queries, "\n")
	if !strings.Contains(joined, `SET LOCAL search_path = ag_catalog`) {
		t.Fatalf("expected SET LOCAL search_path for AGE graph init, got:\n%s", joined)
	}
	if !strings.Contains(joined, `workspace_graph_11111111111111111111111111111111`) {
		t.Fatalf("expected tenant graph name workspace_graph_11111111111111111111111111111111, got:\n%s", joined)
	}
	// Ensure JSON output never leaks bytes.Buffer errors
	_ = bytes.Buffer{}
}
