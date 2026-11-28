package auth_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sync-tool/gateway/internal/auth"
)

type stubSessionStore struct {
	user       *auth.UserProfile
	workspaces []auth.WorkspaceMembership
	err        error
}

func (s *stubSessionStore) GetUserAndWorkspaces(_ context.Context, _ string) (*auth.UserProfile, []auth.WorkspaceMembership, error) {
	return s.user, s.workspaces, s.err
}

func TestSessionHandler_MeAndLogout(t *testing.T) {
	signer := testSigner(t)
	userID := "11111111-1111-1111-1111-111111111111"

	store := &stubSessionStore{
		user: &auth.UserProfile{
			ID:        userID,
			GitHubID:  99,
			Login:     "bob",
			Name:      "",
			AvatarURL: "",
		},
		workspaces: nil, // Verify JSON encodes [] rather than null
	}
	h := auth.NewSessionHandler(store, false)
	meHandler := auth.RequireSession(signer)(http.HandlerFunc(h.Me))

	sessTok, _ := signer.Issue(auth.Claims{
		Sub: userID, Typ: "session", JTI: "jti-me",
		EXP: time.Now().Add(time.Hour).Unix(),
	})

	// Cookie auth -> 200 with empty workspaces slice
	req := httptest.NewRequest(http.MethodGet, "/auth/me", nil)
	req.AddCookie(&http.Cookie{Name: auth.SessionCookieName, Value: sessTok})
	rec := httptest.NewRecorder()
	meHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/auth/me want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"workspaces":[]`) {
		t.Fatalf("expected non-null empty workspaces array, got %s", rec.Body.String())
	}

	var payload struct {
		User       auth.UserProfile           `json:"user"`
		Workspaces []auth.WorkspaceMembership `json:"workspaces"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.User.ID != userID || payload.User.Login != "bob" || payload.User.GitHubID != 99 {
		t.Fatalf("unexpected user payload: %+v", payload.User)
	}

	// User not found -> 401
	notFoundHandler := auth.RequireSession(signer)(http.HandlerFunc(auth.NewSessionHandler(&stubSessionStore{err: auth.ErrUserNotFound}, false).Me))
	req = httptest.NewRequest(http.MethodGet, "/auth/me", nil)
	req.Header.Set("Authorization", "Bearer "+sessTok)
	rec = httptest.NewRecorder()
	notFoundHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing user: want 401, got %d", rec.Code)
	}

	// Logout clears cookie
	req = httptest.NewRequest(http.MethodPost, "/auth/logout", nil)
	rec = httptest.NewRecorder()
	h.Logout(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/auth/logout want 200, got %d", rec.Code)
	}
	var cleared *http.Cookie
	for _, c := range rec.Result().Cookies() {
		if c.Name == auth.SessionCookieName {
			cleared = c
		}
	}
	if cleared == nil || cleared.MaxAge != -1 || cleared.Value != "" {
		t.Fatalf("expected cleared sync_session cookie, got %+v", cleared)
	}
	if !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("expected {\"ok\":true}, got %s", rec.Body.String())
	}
}

// SQL driver stub exercising DBAuthStore UpsertGitHubUserAndEnsureWorkspace & GetUserAndWorkspaces.
type authSQLDriver struct {
	onQuery func(query string, args []driver.NamedValue) (driver.Rows, error)
	onExec  func(query string, args []driver.NamedValue) (driver.Result, error)
}

func (d *authSQLDriver) Open(_ string) (driver.Conn, error) { return &authSQLConn{d: d}, nil }

type authSQLConn struct{ d *authSQLDriver }

func (c *authSQLConn) Prepare(_ string) (driver.Stmt, error) { return nil, nil }
func (c *authSQLConn) Close() error                              { return nil }
func (c *authSQLConn) Begin() (driver.Tx, error)                 { return &authSQLTx{}, nil }
func (c *authSQLConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	return &authSQLTx{}, nil
}
func (c *authSQLConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	return c.d.onQuery(q, args)
}
func (c *authSQLConn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if c.d.onExec != nil {
		return c.d.onExec(q, args)
	}
	return driver.RowsAffected(1), nil
}

type authSQLTx struct{}

func (t *authSQLTx) Commit() error   { return nil }
func (t *authSQLTx) Rollback() error { return nil }

type tableRows struct {
	cols []string
	data [][]driver.Value
	idx  int
}

func (r *tableRows) Columns() []string { return r.cols }
func (r *tableRows) Close() error      { return nil }
func (r *tableRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func TestDBAuthStore_UpsertTokenctlUserAndProvisionWorkspace(t *testing.T) {
	var createdWS, createdMainBranch, addedAdmin, boundGitHubID bool
	drv := &authSQLDriver{
		onQuery: func(q string, _ []driver.NamedValue) (driver.Rows, error) {
			switch {
			case strings.Contains(q, "WHERE github_id = $1"):
				return &tableRows{cols: []string{"id"}}, nil // no row yet
			case strings.Contains(q, "WHERE login = $1 AND github_id IS NULL"):
				return &tableRows{
					cols: []string{"id"},
					data: [][]driver.Value{{"11111111-1111-1111-1111-111111111111"}},
				}, nil
			case strings.Contains(q, "SELECT COUNT(*) FROM workspace_members"):
				return &tableRows{cols: []string{"count"}, data: [][]driver.Value{{int64(0)}}}, nil
			case strings.Contains(q, "INSERT INTO workspaces"):
				createdWS = true
				return &tableRows{
					cols: []string{"id"},
					data: [][]driver.Value{{"22222222-2222-2222-2222-222222222222"}},
				}, nil
			case strings.Contains(q, "pg_namespace"):
				return &tableRows{cols: []string{"exists"}, data: [][]driver.Value{{false}}}, nil
			case strings.Contains(q, "FROM users"):
				return &tableRows{
					cols: []string{"id", "github_id", "login", "name", "avatar_url"},
					data: [][]driver.Value{{"11111111-1111-1111-1111-111111111111", int64(555), "alice", "", ""}},
				}, nil
			case strings.Contains(q, "FROM workspace_members m"):
				return &tableRows{
					cols: []string{"id", "name", "role"},
					data: [][]driver.Value{{"22222222-2222-2222-2222-222222222222", "alice's Workspace", "admin"}},
				}, nil
			default:
				return &tableRows{cols: []string{"col"}}, nil
			}
		},
		onExec: func(q string, _ []driver.NamedValue) (driver.Result, error) {
			switch {
			case strings.Contains(q, "SET github_id = $1"):
				boundGitHubID = true
			case strings.Contains(q, "INSERT INTO branches"):
				createdMainBranch = true
			case strings.Contains(q, "INSERT INTO workspace_members"):
				addedAdmin = true
			}
			return driver.RowsAffected(1), nil
		},
	}

	sql.Register("auth_store_driver", drv)
	db, err := sql.Open("auth_store_driver", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	store := auth.NewDBAuthStore(db)
	prof, err := store.UpsertGitHubUserAndEnsureWorkspace(context.Background(), auth.GitHubUser{
		ID:    555,
		Login: "alice",
		Name:  "",
	})
	if err != nil {
		t.Fatalf("UpsertGitHubUserAndEnsureWorkspace failed: %v", err)
	}
	if prof.ID != "11111111-1111-1111-1111-111111111111" {
		t.Fatalf("unexpected user id: %s", prof.ID)
	}
	if !boundGitHubID || !createdWS || !createdMainBranch || !addedAdmin {
		t.Fatalf("missing provisioning steps: bound=%v ws=%v br=%v admin=%v", boundGitHubID, createdWS, createdMainBranch, addedAdmin)
	}

	gotUser, workspaces, err := store.GetUserAndWorkspaces(context.Background(), prof.ID)
	if err != nil {
		t.Fatalf("GetUserAndWorkspaces failed: %v", err)
	}
	if gotUser.Login != "alice" || len(workspaces) != 1 || workspaces[0].Role != auth.RoleAdmin {
		t.Fatalf("unexpected GetUserAndWorkspaces result: user=%+v workspaces=%+v", gotUser, workspaces)
	}

	// Verify GetUserProfile directly
	singleUser, err := store.GetUserProfile(context.Background(), prof.ID)
	if err != nil {
		t.Fatalf("GetUserProfile failed: %v", err)
	}
	if singleUser.ID != prof.ID || singleUser.Login != "alice" || singleUser.GitHubID != 555 {
		t.Fatalf("unexpected GetUserProfile result: %+v", singleUser)
	}
	if _, err := store.GetUserProfile(context.Background(), "not-a-uuid"); err != auth.ErrUserNotFound {
		t.Fatalf("expected ErrUserNotFound for invalid uuid, got %v", err)
	}
	var nilStore *auth.DBAuthStore
	if _, err := nilStore.GetUserProfile(context.Background(), prof.ID); err != auth.ErrDBNotConfigured {
		t.Fatalf("expected ErrDBNotConfigured for nil store, got %v", err)
	}
}
