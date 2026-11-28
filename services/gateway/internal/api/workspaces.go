package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/sync-tool/gateway/internal/auth"
)

var (
	ErrBranchExists   = errors.New("branch already exists")
	ErrTokenNotFound  = errors.New("api token not found")
	branchNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._\-/]{0,99}$`)
)

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

type WorkspaceSummary struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Role      auth.Role `json:"role"`
	CreatedAt time.Time `json:"created_at"`
}

type Branch struct {
	ID              string     `json:"id"`
	WorkspaceID     string     `json:"workspace_id"`
	Name            string     `json:"name"`
	MutationVersion int64      `json:"mutation_version"`
	IsActive        bool       `json:"is_active"`
	CreatedAt       *time.Time `json:"created_at,omitempty"`
}

type APITokenRecord struct {
	JTI       string     `json:"jti"`
	Name      string     `json:"name"`
	UserID    string     `json:"user_id"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at"`
	RevokedAt *time.Time `json:"revoked_at"`
}

type WorkspaceStore interface {
	ListWorkspaces(ctx context.Context, userID string) ([]WorkspaceSummary, error)
	CreateWorkspace(ctx context.Context, userID, name string) (WorkspaceSummary, Branch, error)
	ListBranches(ctx context.Context, workspaceID string) ([]Branch, error)
	CreateBranch(ctx context.Context, workspaceID, name string) (Branch, error)
	ListTokens(ctx context.Context, workspaceID string) ([]APITokenRecord, error)
	CreateToken(ctx context.Context, jti, workspaceID, userID, name string, expiresAt time.Time) error
	RevokeToken(ctx context.Context, workspaceID, jti string) (bool, error)
}

// TokenInvalidator clears cached API token state upon revocation.
type TokenInvalidator interface {
	InvalidateAPIToken(jti string)
}

type PGWorkspaceStore struct {
	db *sql.DB
}

func NewPGWorkspaceStore(db *sql.DB) *PGWorkspaceStore {
	return &PGWorkspaceStore{db: db}
}

func (s *PGWorkspaceStore) ListWorkspaces(ctx context.Context, userID string) ([]WorkspaceSummary, error) {
	if s == nil || s.db == nil {
		return nil, auth.ErrDBNotConfigured
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT w.id::text, w.name, m.role, w.created_at
		FROM workspaces w
		JOIN workspace_members m ON m.workspace_id = w.id
		WHERE m.user_id = $1
		ORDER BY w.created_at ASC
	`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]WorkspaceSummary, 0)
	for rows.Next() {
		var ws WorkspaceSummary
		var roleStr string
		if err := rows.Scan(&ws.ID, &ws.Name, &roleStr, &ws.CreatedAt); err != nil {
			return nil, err
		}
		ws.Role = auth.Role(roleStr)
		out = append(out, ws)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *PGWorkspaceStore) CreateWorkspace(ctx context.Context, userID, name string) (WorkspaceSummary, Branch, error) {
	if s == nil || s.db == nil {
		return WorkspaceSummary{}, Branch{}, auth.ErrDBNotConfigured
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return WorkspaceSummary{}, Branch{}, err
	}
	defer tx.Rollback()

	var ws WorkspaceSummary
	if err := tx.QueryRowContext(ctx, `
		INSERT INTO workspaces (name)
		VALUES ($1)
		RETURNING id::text, name, created_at
	`, name).Scan(&ws.ID, &ws.Name, &ws.CreatedAt); err != nil {
		return WorkspaceSummary{}, Branch{}, err
	}
	ws.Role = auth.RoleAdmin

	var br Branch
	var brCreatedAt time.Time
	if err := tx.QueryRowContext(ctx, `
		INSERT INTO branches (workspace_id, name, mutation_version, is_active)
		VALUES ($1, 'main', 1, TRUE)
		RETURNING id::text, workspace_id::text, name, mutation_version, is_active, created_at
	`, ws.ID).Scan(&br.ID, &br.WorkspaceID, &br.Name, &br.MutationVersion, &br.IsActive, &brCreatedAt); err != nil {
		return WorkspaceSummary{}, Branch{}, err
	}
	br.CreatedAt = &brCreatedAt

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO workspace_members (workspace_id, user_id, role)
		VALUES ($1, $2, 'admin')
	`, ws.ID, userID); err != nil {
		return WorkspaceSummary{}, Branch{}, err
	}

	// Best-effort AGE graph initialization using SET LOCAL search_path inside SAVEPOINT.
	_ = auth.EnsureWorkspaceGraphTx(ctx, tx, ws.ID)

	if err := tx.Commit(); err != nil {
		return WorkspaceSummary{}, Branch{}, err
	}
	return ws, br, nil
}

func (s *PGWorkspaceStore) ListBranches(ctx context.Context, workspaceID string) ([]Branch, error) {
	if s == nil || s.db == nil {
		return nil, auth.ErrDBNotConfigured
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id::text, workspace_id::text, name, mutation_version, is_active, created_at
		FROM branches
		WHERE workspace_id = $1 AND is_active = TRUE
		ORDER BY created_at ASC
	`, workspaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]Branch, 0)
	for rows.Next() {
		var br Branch
		var createdAt time.Time
		if err := rows.Scan(&br.ID, &br.WorkspaceID, &br.Name, &br.MutationVersion, &br.IsActive, &createdAt); err != nil {
			return nil, err
		}
		br.CreatedAt = &createdAt
		out = append(out, br)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *PGWorkspaceStore) CreateBranch(ctx context.Context, workspaceID, name string) (Branch, error) {
	if s == nil || s.db == nil {
		return Branch{}, auth.ErrDBNotConfigured
	}
	var br Branch
	var createdAt time.Time
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO branches (workspace_id, name, mutation_version, is_active)
		VALUES ($1, $2, 1, TRUE)
		RETURNING id::text, workspace_id::text, name, mutation_version, is_active, created_at
	`, workspaceID, name).Scan(&br.ID, &br.WorkspaceID, &br.Name, &br.MutationVersion, &br.IsActive, &createdAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Branch{}, ErrBranchExists
		}
		return Branch{}, err
	}
	br.CreatedAt = &createdAt
	return br, nil
}

func (s *PGWorkspaceStore) ListTokens(ctx context.Context, workspaceID string) ([]APITokenRecord, error) {
	if s == nil || s.db == nil {
		return nil, auth.ErrDBNotConfigured
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT jti::text, name, user_id::text, created_at, expires_at, revoked_at
		FROM api_tokens
		WHERE workspace_id = $1
		ORDER BY created_at DESC
	`, workspaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]APITokenRecord, 0)
	for rows.Next() {
		var rec APITokenRecord
		var exp, rev sql.NullTime
		if err := rows.Scan(&rec.JTI, &rec.Name, &rec.UserID, &rec.CreatedAt, &exp, &rev); err != nil {
			return nil, err
		}
		if exp.Valid {
			t := exp.Time
			rec.ExpiresAt = &t
		}
		if rev.Valid {
			t := rev.Time
			rec.RevokedAt = &t
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *PGWorkspaceStore) CreateToken(ctx context.Context, jti, workspaceID, userID, name string, expiresAt time.Time) error {
	if s == nil || s.db == nil {
		return auth.ErrDBNotConfigured
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO api_tokens (jti, workspace_id, user_id, name, created_at, expires_at)
		VALUES ($1, $2, $3, $4, NOW(), $5)
	`, jti, workspaceID, userID, name, expiresAt)
	return err
}

func (s *PGWorkspaceStore) RevokeToken(ctx context.Context, workspaceID, jti string) (bool, error) {
	if s == nil || s.db == nil {
		return false, auth.ErrDBNotConfigured
	}
	res, err := s.db.ExecContext(ctx, `
		UPDATE api_tokens
		SET revoked_at = NOW()
		WHERE jti = $1 AND workspace_id = $2 AND revoked_at IS NULL
	`, jti, workspaceID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

type WorkspaceHandler struct {
	store       WorkspaceStore
	signer      *auth.Signer
	invalidator TokenInvalidator
}

func NewWorkspaceHandler(store WorkspaceStore, signer *auth.Signer, invalidator TokenInvalidator) *WorkspaceHandler {
	return &WorkspaceHandler{
		store:       store,
		signer:      signer,
		invalidator: invalidator,
	}
}

func (h *WorkspaceHandler) ListWorkspaces(w http.ResponseWriter, r *http.Request) {
	userID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "missing authenticated user")
		return
	}
	workspaces, err := h.store.ListWorkspaces(r.Context(), userID)
	if err != nil {
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to list workspaces")
		return
	}
	if workspaces == nil {
		workspaces = make([]WorkspaceSummary, 0)
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspaces": workspaces})
}

func (h *WorkspaceHandler) CreateWorkspace(w http.ResponseWriter, r *http.Request) {
	userID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "missing authenticated user")
		return
	}
	var req struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" || len(name) > 255 {
		writeError(w, http.StatusBadRequest, "workspace name must be 1..255 characters")
		return
	}

	ws, br, err := h.store.CreateWorkspace(r.Context(), userID, name)
	if err != nil {
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to create workspace")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"workspace": ws,
		"branch":    br,
	})
}

func (h *WorkspaceHandler) ListBranches(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	branches, err := h.store.ListBranches(r.Context(), wsID)
	if err != nil {
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to list branches")
		return
	}
	if branches == nil {
		branches = make([]Branch, 0)
	}
	writeJSON(w, http.StatusOK, map[string]any{"branches": branches})
}

func isValidBranchName(name string) bool {
	if name == "" || len(name) > 100 || strings.Contains(name, "..") {
		return false
	}
	return branchNamePattern.MatchString(name)
}

func (h *WorkspaceHandler) CreateBranch(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	var req struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	name := strings.TrimSpace(req.Name)
	if !isValidBranchName(name) {
		writeError(w, http.StatusBadRequest, "invalid branch name")
		return
	}

	br, err := h.store.CreateBranch(r.Context(), wsID, name)
	if err != nil {
		if errors.Is(err, ErrBranchExists) {
			writeError(w, http.StatusConflict, "branch already exists")
			return
		}
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to create branch")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"branch": br})
}

func (h *WorkspaceHandler) ListTokens(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	tokens, err := h.store.ListTokens(r.Context(), wsID)
	if err != nil {
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to list api tokens")
		return
	}
	if tokens == nil {
		tokens = make([]APITokenRecord, 0)
	}
	writeJSON(w, http.StatusOK, map[string]any{"tokens": tokens})
}

func (h *WorkspaceHandler) CreateToken(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	actorID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "missing authenticated user")
		return
	}
	if h.signer == nil {
		writeError(w, http.StatusServiceUnavailable, "jwt signer not configured")
		return
	}

	var req struct {
		Name     string `json:"name"`
		TTLHours int    `json:"ttl_hours"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" || len(name) > 100 {
		writeError(w, http.StatusBadRequest, "token name must be 1..100 characters")
		return
	}
	ttlHours := req.TTLHours
	if ttlHours <= 0 {
		ttlHours = 720
	}
	if ttlHours > 8760 {
		writeError(w, http.StatusBadRequest, "ttl_hours cannot exceed 8760")
		return
	}

	jti := uuid.NewString()
	now := time.Now().UTC()
	exp := now.Add(time.Duration(ttlHours) * time.Hour)

	if err := h.store.CreateToken(r.Context(), jti, wsID, actorID, name, exp); err != nil {
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to persist api token")
		return
	}

	tok, err := h.signer.Issue(auth.Claims{
		Iss: auth.Issuer,
		Sub: actorID,
		WS:  wsID,
		Typ: "api",
		JTI: jti,
		IAT: now.Unix(),
		EXP: exp.Unix(),
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to sign api token")
		return
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"token":      tok,
		"jti":        jti,
		"name":       name,
		"expires_at": exp,
	})
}

func (h *WorkspaceHandler) RevokeToken(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	jti := strings.TrimSpace(chi.URLParam(r, "jti"))
	if _, err := uuid.Parse(jti); err != nil {
		writeError(w, http.StatusBadRequest, "invalid token jti")
		return
	}

	revoked, err := h.store.RevokeToken(r.Context(), wsID, jti)
	if err != nil {
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to revoke api token")
		return
	}
	if !revoked {
		writeError(w, http.StatusNotFound, "api token not found")
		return
	}

	if h.invalidator != nil {
		h.invalidator.InvalidateAPIToken(jti)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"revoked": true,
		"jti":     jti,
	})
}
