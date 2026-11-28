package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type Role string

const (
	RoleViewer      Role = "viewer"
	RoleContributor Role = "contributor"
	RoleAdmin       Role = "admin"
)

func RoleLevel(r Role) int {
	switch r {
	case RoleViewer:
		return 1
	case RoleContributor:
		return 2
	case RoleAdmin:
		return 3
	default:
		return 0
	}
}

var (
	ErrBranchNotFound  = errors.New("branch not found")
	ErrDBNotConfigured = errors.New("database not configured")
	ErrUserNotFound    = errors.New("user not found")
)

type contextKey int

const (
	ctxKeyClaims contextKey = iota
	ctxKeyWorkspaceID
	ctxKeyUserRole
	ctxKeyBranchID
)

// WithClaims attaches verified JWT claims to the context.
func WithClaims(ctx context.Context, claims *Claims) context.Context {
	return context.WithValue(ctx, ctxKeyClaims, claims)
}

// ClaimsFromContext retrieves verified JWT claims from the context.
func ClaimsFromContext(ctx context.Context) (*Claims, bool) {
	c, ok := ctx.Value(ctxKeyClaims).(*Claims)
	return c, ok && c != nil
}

// UserIDFromContext retrieves the authenticated actor user ID from claims in context.
func UserIDFromContext(ctx context.Context) (string, bool) {
	c, ok := ClaimsFromContext(ctx)
	if !ok || c.Sub == "" {
		return "", false
	}
	return c.Sub, true
}

// WorkspaceIDFromContext retrieves the verified workspace UUID from context.
func WorkspaceIDFromContext(ctx context.Context) (string, bool) {
	ws, ok := ctx.Value(ctxKeyWorkspaceID).(string)
	return ws, ok && ws != ""
}

// UserRoleFromContext retrieves the verified workspace RBAC role from context.
func UserRoleFromContext(ctx context.Context) (Role, bool) {
	r, ok := ctx.Value(ctxKeyUserRole).(Role)
	return r, ok && r != ""
}

// BranchIDFromContext retrieves the resolved branch UUID from context.
func BranchIDFromContext(ctx context.Context) (string, bool) {
	b, ok := ctx.Value(ctxKeyBranchID).(string)
	return b, ok && b != ""
}

// TokenLookup verifies token revocation/membership and resolves branch names to UUIDs.
type TokenLookup interface {
	CheckAPIToken(ctx context.Context, jti, workspaceID, userID string) (Role, bool, error)
	ResolveBranchID(ctx context.Context, workspaceID, branch string) (string, error)
}

// WorkspaceRoleLookup resolves a user's RBAC role in a workspace and resolves branch names/UUIDs.
type WorkspaceRoleLookup interface {
	GetWorkspaceRole(ctx context.Context, workspaceID, userID string) (Role, bool, error)
	ResolveBranchID(ctx context.Context, workspaceID, branch string) (string, error)
}

type cachedTokenEntry struct {
	role      Role
	active    bool
	expiresAt time.Time
}

// DBTokenStore implements TokenLookup against PostgreSQL with a short-TTL cache for token checks.
type DBTokenStore struct {
	db    *sql.DB
	ttl   time.Duration
	mu    sync.RWMutex
	cache map[string]cachedTokenEntry
}

func NewDBTokenStore(db *sql.DB, cacheTTL time.Duration) *DBTokenStore {
	if cacheTTL <= 0 {
		cacheTTL = 60 * time.Second
	}
	return &DBTokenStore{
		db:    db,
		ttl:   cacheTTL,
		cache: make(map[string]cachedTokenEntry),
	}
}

func (s *DBTokenStore) CheckAPIToken(ctx context.Context, jti, workspaceID, userID string) (Role, bool, error) {
	if s == nil || s.db == nil {
		return "", false, ErrDBNotConfigured
	}
	key := jti + ":" + workspaceID + ":" + userID
	now := time.Now()

	s.mu.RLock()
	if entry, ok := s.cache[key]; ok && now.Before(entry.expiresAt) {
		s.mu.RUnlock()
		return entry.role, entry.active, nil
	}
	s.mu.RUnlock()

	var roleStr string
	err := s.db.QueryRowContext(ctx, `
		SELECT m.role
		FROM api_tokens t
		JOIN workspace_members m
		  ON m.workspace_id = t.workspace_id AND m.user_id = t.user_id
		WHERE t.jti = $1
		  AND t.workspace_id = $2
		  AND t.user_id = $3
		  AND t.revoked_at IS NULL
		  AND (t.expires_at IS NULL OR t.expires_at > NOW())
		LIMIT 1
	`, jti, workspaceID, userID).Scan(&roleStr)

	var role Role
	active := false
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return "", false, err
		}
	} else {
		role = Role(roleStr)
		active = true
	}

	s.mu.Lock()
	s.cache[key] = cachedTokenEntry{
		role:      role,
		active:    active,
		expiresAt: now.Add(s.ttl),
	}
	s.mu.Unlock()

	return role, active, nil
}

// InvalidateAPIToken removes cached CheckAPIToken entries for a revoked JTI.
func (s *DBTokenStore) InvalidateAPIToken(jti string) {
	if s == nil || jti == "" {
		return
	}
	prefix := jti + ":"
	s.mu.Lock()
	for k := range s.cache {
		if k == jti || strings.HasPrefix(k, prefix) {
			delete(s.cache, k)
		}
	}
	s.mu.Unlock()
}

// GetWorkspaceRole looks up the user's role in workspace_members.
func (s *DBTokenStore) GetWorkspaceRole(ctx context.Context, workspaceID, userID string) (Role, bool, error) {
	if s == nil || s.db == nil {
		return "", false, ErrDBNotConfigured
	}
	var roleStr string
	err := s.db.QueryRowContext(ctx, `
		SELECT role
		FROM workspace_members
		WHERE workspace_id = $1 AND user_id = $2
		LIMIT 1
	`, workspaceID, userID).Scan(&roleStr)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", false, nil
		}
		return "", false, err
	}
	return Role(roleStr), true, nil
}

func (s *DBTokenStore) ResolveBranchID(ctx context.Context, workspaceID, branch string) (string, error) {
	if s == nil || s.db == nil {
		return "", ErrDBNotConfigured
	}
	var id string
	err := s.db.QueryRowContext(ctx, `
		SELECT id::text
		FROM branches
		WHERE workspace_id = $1 AND (id::text = $2 OR name = $2) AND is_active = TRUE
		LIMIT 1
	`, workspaceID, branch).Scan(&id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", ErrBranchNotFound
		}
		return "", err
	}
	return id, nil
}

func bearerToken(r *http.Request) (string, bool) {
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(authz) < 8 || !strings.EqualFold(authz[:7], "Bearer ") {
		return "", false
	}
	tok := strings.TrimSpace(authz[7:])
	return tok, tok != ""
}

// ExtractAuthToken extracts a JWT from Authorization: Bearer or the sync_session cookie.
func ExtractAuthToken(r *http.Request) (string, bool) {
	if tok, ok := bearerToken(r); ok {
		return tok, true
	}
	c, err := r.Cookie(SessionCookieName)
	if err != nil {
		return "", false
	}
	val := strings.TrimSpace(c.Value)
	return val, val != ""
}

// ExtractAuthTokenWithQuery extracts a JWT from Authorization: Bearer, sync_session cookie, or ?token=<jwt>.
// Intended strictly for WebSocket and SSE handshake endpoints.
func ExtractAuthTokenWithQuery(r *http.Request) (string, bool) {
	if tok, ok := ExtractAuthToken(r); ok {
		return tok, true
	}
	if r == nil || r.URL == nil {
		return "", false
	}
	tok := strings.TrimSpace(r.URL.Query().Get("token"))
	return tok, tok != ""
}

func writeAuthError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func requireSession(signer *Signer, allowQuery bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if signer == nil {
				writeAuthError(w, http.StatusServiceUnavailable, "authentication not configured")
				return
			}
			var (
				rawToken string
				ok       bool
			)
			if allowQuery {
				rawToken, ok = ExtractAuthTokenWithQuery(r)
			} else {
				rawToken, ok = ExtractAuthToken(r)
			}
			if !ok {
				writeAuthError(w, http.StatusUnauthorized, "missing session token")
				return
			}
			claims, err := signer.Verify(rawToken)
			if err != nil || claims.Typ != "session" {
				writeAuthError(w, http.StatusUnauthorized, "invalid or expired session")
				return
			}
			ctx := WithClaims(r.Context(), claims)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// RequireSession enforces an Ed25519 JWT with typ == "session" from Authorization Bearer or sync_session cookie.
func RequireSession(signer *Signer) func(http.Handler) http.Handler {
	return requireSession(signer, false)
}

// RequireSessionWithQuery enforces an Ed25519 JWT with typ == "session" from Bearer, sync_session cookie, or ?token=.
func RequireSessionWithQuery(signer *Signer) func(http.Handler) http.Handler {
	return requireSession(signer, true)
}

// RequireWorkspaceRole verifies membership and minimum role in workspace {ws} and injects trusted headers.
func RequireWorkspaceRole(store WorkspaceRoleLookup, minRole Role) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			claims, ok := ClaimsFromContext(r.Context())
			if !ok {
				writeAuthError(w, http.StatusUnauthorized, "missing authenticated session")
				return
			}

			wsID := strings.TrimSpace(chi.URLParam(r, "ws"))
			if wsID == "" {
				wsID = strings.TrimSpace(r.Header.Get("X-Workspace-Id"))
			}
			if wsID == "" {
				writeAuthError(w, http.StatusBadRequest, "invalid workspace id")
				return
			}
			if _, err := uuid.Parse(wsID); err != nil {
				writeAuthError(w, http.StatusBadRequest, "invalid workspace id")
				return
			}
			if store == nil {
				writeAuthError(w, http.StatusServiceUnavailable, "workspace role store not configured")
				return
			}

			var (
				role  Role
				found bool
				err   error
			)
			if claims.Typ == "api" {
				if claims.WS != wsID {
					writeAuthError(w, http.StatusForbidden, "workspace mismatch")
					return
				}
				if tl, ok := store.(TokenLookup); ok {
					role, found, err = tl.CheckAPIToken(r.Context(), claims.JTI, wsID, claims.Sub)
				} else {
					role, found, err = store.GetWorkspaceRole(r.Context(), wsID, claims.Sub)
				}
			} else {
				role, found, err = store.GetWorkspaceRole(r.Context(), wsID, claims.Sub)
			}

			if err != nil {
				if errors.Is(err, ErrDBNotConfigured) {
					writeAuthError(w, http.StatusServiceUnavailable, "database not configured")
					return
				}
				writeAuthError(w, http.StatusInternalServerError, "workspace membership lookup failed")
				return
			}
			if !found || RoleLevel(role) < RoleLevel(minRole) {
				writeAuthError(w, http.StatusForbidden, "forbidden")
				return
			}

			ctx := context.WithValue(r.Context(), ctxKeyWorkspaceID, wsID)
			ctx = context.WithValue(ctx, ctxKeyUserRole, role)
			r2 := r.Clone(ctx)
			r2.Header.Set("X-Workspace-Id", wsID)
			r2.Header.Set("X-Actor-Id", claims.Sub)
			r2.Header.Set("X-User-Role", string(role))
			next.ServeHTTP(w, r2)
		})
	}
}

// ResolveBranch resolves {branch} (UUID or name, defaulting to "main") into X-Branch-Id and context.
func ResolveBranch(store WorkspaceRoleLookup) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			wsID, ok := WorkspaceIDFromContext(r.Context())
			if !ok {
				wsID = strings.TrimSpace(r.Header.Get("X-Workspace-Id"))
			}
			if wsID == "" {
				writeAuthError(w, http.StatusBadRequest, "missing workspace id")
				return
			}
			if store == nil {
				writeAuthError(w, http.StatusServiceUnavailable, "branch store not configured")
				return
			}

			rawBranch := chi.URLParam(r, "branch")
			var branch string
			if rawBranch != "" {
				unescaped, err := url.PathUnescape(rawBranch)
				if err != nil {
					writeAuthError(w, http.StatusBadRequest, "invalid branch name")
					return
				}
				branch = strings.TrimSpace(unescaped)
				if branch == "" {
					writeAuthError(w, http.StatusBadRequest, "invalid branch name")
					return
				}
			} else if rawQueryBranch, hasQueryBranch := rawQueryParam(r, "branch"); hasQueryBranch && rawQueryBranch != "" {
				unescaped, err := url.QueryUnescape(rawQueryBranch)
				if err != nil {
					writeAuthError(w, http.StatusBadRequest, "invalid branch name")
					return
				}
				branch = strings.TrimSpace(unescaped)
				if branch == "" {
					writeAuthError(w, http.StatusBadRequest, "invalid branch name")
					return
				}
			} else {
				branch = strings.TrimSpace(r.Header.Get("X-Branch-Id"))
				if branch == "" {
					branch = "main"
				} else {
					unescaped, err := url.PathUnescape(branch)
					if err != nil {
						writeAuthError(w, http.StatusBadRequest, "invalid branch name")
						return
					}
					branch = strings.TrimSpace(unescaped)
					if branch == "" {
						writeAuthError(w, http.StatusBadRequest, "invalid branch name")
						return
					}
				}
			}

			branchUUID, err := store.ResolveBranchID(r.Context(), wsID, branch)
			if err != nil {
				if errors.Is(err, ErrBranchNotFound) {
					writeAuthError(w, http.StatusNotFound, "branch not found")
					return
				}
				if errors.Is(err, ErrDBNotConfigured) {
					writeAuthError(w, http.StatusServiceUnavailable, "database not configured")
					return
				}
				writeAuthError(w, http.StatusInternalServerError, "branch lookup failed")
				return
			}

			ctx := context.WithValue(r.Context(), ctxKeyBranchID, branchUUID)
			r2 := r.Clone(ctx)
			r2.Header.Set("X-Branch-Id", branchUUID)
			next.ServeHTTP(w, r2)
		})
	}
}

// rawQueryParam extracts the raw unescaped value of key from r.URL.RawQuery
// so callers can distinguish malformed percent-escapes from omitted keys.
func rawQueryParam(r *http.Request, key string) (string, bool) {
	if r == nil || r.URL == nil || r.URL.RawQuery == "" {
		return "", false
	}
	prefix := key + "="
	for _, part := range strings.Split(r.URL.RawQuery, "&") {
		if part == key {
			return "", true
		}
		if strings.HasPrefix(part, prefix) {
			return part[len(prefix):], true
		}
	}
	return "", false
}

// ProxyAuth enforces Ed25519 API token authentication, RBAC, and branch UUID resolution on /v1/*.
// Client-supplied X-Workspace-Id / X-Actor-Id are verified against or overwritten from JWT claims.
func ProxyAuth(signer *Signer, store TokenLookup, minRole Role) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rawToken, ok := bearerToken(r)
			if !ok {
				http.Error(w, "missing bearer token", http.StatusUnauthorized)
				return
			}

			claims, err := signer.Verify(rawToken)
			if err != nil || claims.WS == "" || claims.Typ != "api" {
				http.Error(w, "invalid or expired token", http.StatusUnauthorized)
				return
			}

			if hdrWS := strings.TrimSpace(r.Header.Get("X-Workspace-Id")); hdrWS != "" && hdrWS != claims.WS {
				http.Error(w, "workspace header does not match token", http.StatusForbidden)
				return
			}

			role, active, err := store.CheckAPIToken(r.Context(), claims.JTI, claims.WS, claims.Sub)
			if err != nil {
				http.Error(w, "auth check failed", http.StatusInternalServerError)
				return
			}
			if !active || RoleLevel(role) < RoleLevel(minRole) {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}

			branch := strings.TrimSpace(r.Header.Get("X-Branch-Id"))
			if branch == "" {
				branch = "main"
			}
			branchUUID, err := store.ResolveBranchID(r.Context(), claims.WS, branch)
			if err != nil {
				if errors.Is(err, ErrBranchNotFound) {
					http.Error(w, "unknown branch", http.StatusBadRequest)
					return
				}
				http.Error(w, "branch lookup failed", http.StatusInternalServerError)
				return
			}

			r2 := r.Clone(r.Context())
			r2.Header.Set("X-Workspace-Id", claims.WS)
			r2.Header.Set("X-Actor-Id", claims.Sub)
			r2.Header.Set("X-Branch-Id", branchUUID)
			next.ServeHTTP(w, r2)
		})
	}
}

