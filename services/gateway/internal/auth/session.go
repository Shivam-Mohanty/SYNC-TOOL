package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

const SessionCookieName = "sync_session"

type UserProfile struct {
	ID        string `json:"id"`
	GitHubID  int64  `json:"github_id"`
	Login     string `json:"login"`
	Name      string `json:"name"`
	AvatarURL string `json:"avatar_url"`
}

type WorkspaceMembership struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Role Role   `json:"role"`
}

type SessionStore interface {
	GetUserAndWorkspaces(ctx context.Context, userID string) (*UserProfile, []WorkspaceMembership, error)
}

// UserProfileLookup resolves a single authenticated user profile by user ID.
type UserProfileLookup interface {
	GetUserProfile(ctx context.Context, userID string) (*UserProfile, error)
}

// DBAuthStore implements SessionStore, UserProfileLookup, and OAuthUserStore against PostgreSQL.
type DBAuthStore struct {
	db     *sql.DB
	logger *slog.Logger
}

func NewDBAuthStore(db *sql.DB) *DBAuthStore {
	return &DBAuthStore{db: db, logger: slog.Default()}
}

func (s *DBAuthStore) GetUserProfile(ctx context.Context, userID string) (*UserProfile, error) {
	if s == nil || s.db == nil {
		return nil, ErrDBNotConfigured
	}
	if _, err := uuid.Parse(userID); err != nil {
		return nil, ErrUserNotFound
	}

	var u UserProfile
	err := s.db.QueryRowContext(ctx, `
		SELECT id::text, COALESCE(github_id, 0), login, COALESCE(name, ''), COALESCE(avatar_url, '')
		FROM users
		WHERE id = $1
	`, userID).Scan(&u.ID, &u.GitHubID, &u.Login, &u.Name, &u.AvatarURL)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrUserNotFound
		}
		return nil, err
	}
	return &u, nil
}

func (s *DBAuthStore) GetUserAndWorkspaces(ctx context.Context, userID string) (*UserProfile, []WorkspaceMembership, error) {
	u, err := s.GetUserProfile(ctx, userID)
	if err != nil {
		return nil, nil, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT w.id::text, w.name, m.role
		FROM workspace_members m
		JOIN workspaces w ON w.id = m.workspace_id
		WHERE m.user_id = $1
		ORDER BY w.created_at ASC
	`, userID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	workspaces := make([]WorkspaceMembership, 0)
	for rows.Next() {
		var m WorkspaceMembership
		var roleStr string
		if err := rows.Scan(&m.ID, &m.Name, &roleStr); err != nil {
			return nil, nil, err
		}
		m.Role = Role(roleStr)
		workspaces = append(workspaces, m)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return u, workspaces, nil
}

func (s *DBAuthStore) UpsertGitHubUserAndEnsureWorkspace(ctx context.Context, gh GitHubUser) (*UserProfile, error) {
	if s == nil || s.db == nil {
		return nil, ErrDBNotConfigured
	}
	if gh.ID <= 0 || strings.TrimSpace(gh.Login) == "" {
		return nil, errors.New("invalid github user profile")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var userID string
	err = tx.QueryRowContext(ctx, `SELECT id::text FROM users WHERE github_id = $1`, gh.ID).Scan(&userID)
	switch {
	case err == nil:
		if _, err := tx.ExecContext(ctx, `
			UPDATE users
			SET login = $1, name = NULLIF($2, ''), avatar_url = NULLIF($3, '')
			WHERE id = $4
		`, gh.Login, gh.Name, gh.AvatarURL, userID); err != nil {
			return nil, err
		}
	case errors.Is(err, sql.ErrNoRows):
		// Check if tokenctl pre-created this login without a github_id.
		err = tx.QueryRowContext(ctx, `SELECT id::text FROM users WHERE login = $1 AND github_id IS NULL`, gh.Login).Scan(&userID)
		if err == nil {
			if _, err := tx.ExecContext(ctx, `
				UPDATE users
				SET github_id = $1, name = NULLIF($2, ''), avatar_url = NULLIF($3, '')
				WHERE id = $4
			`, gh.ID, gh.Name, gh.AvatarURL, userID); err != nil {
				return nil, err
			}
		} else if errors.Is(err, sql.ErrNoRows) {
			err = tx.QueryRowContext(ctx, `
				INSERT INTO users (github_id, login, name, avatar_url)
				VALUES ($1, $2, NULLIF($3, ''), NULLIF($4, ''))
				ON CONFLICT (github_id) DO UPDATE
				SET login = EXCLUDED.login,
				    name = EXCLUDED.name,
				    avatar_url = EXCLUDED.avatar_url
				RETURNING id::text
			`, gh.ID, gh.Login, gh.Name, gh.AvatarURL).Scan(&userID)
			if err != nil {
				return nil, err
			}
		} else {
			return nil, err
		}
	default:
		return nil, err
	}

	var memberCount int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM workspace_members WHERE user_id = $1`, userID).Scan(&memberCount); err != nil {
		return nil, err
	}

	var createdWorkspaceID string
	if memberCount == 0 {
		wsName := fmt.Sprintf("%s's Workspace", gh.Login)
		if err := tx.QueryRowContext(ctx, `INSERT INTO workspaces (name) VALUES ($1) RETURNING id::text`, wsName).Scan(&createdWorkspaceID); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO branches (workspace_id, name, mutation_version, is_active)
			VALUES ($1, 'main', 1, TRUE)
		`, createdWorkspaceID); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO workspace_members (workspace_id, user_id, role)
			VALUES ($1, $2, 'admin')
		`, createdWorkspaceID, userID); err != nil {
			return nil, err
		}
		if graphErr := EnsureWorkspaceGraphTx(ctx, tx, createdWorkspaceID); graphErr != nil && s.logger != nil {
			s.logger.Warn("best-effort workspace AGE graph init failed", "workspace_id", createdWorkspaceID, "err", graphErr)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return &UserProfile{
		ID:        userID,
		GitHubID:  gh.ID,
		Login:     gh.Login,
		Name:      gh.Name,
		AvatarURL: gh.AvatarURL,
	}, nil
}

// EnsureWorkspaceGraphTx initializes the per-tenant Apache AGE graph inside an open SQL transaction
// using a SAVEPOINT and SET LOCAL search_path so pooled connections cleanly revert search_path
// and non-AGE PostgreSQL instances remain unaffected.
func EnsureWorkspaceGraphTx(ctx context.Context, tx *sql.Tx, workspaceID string) error {
	if tx == nil {
		return ErrDBNotConfigured
	}
	if _, err := uuid.Parse(workspaceID); err != nil {
		return fmt.Errorf("invalid workspace id for AGE graph: %w", err)
	}
	var hasAGE bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'ag_catalog')`).Scan(&hasAGE); err != nil {
		return nil
	}
	if !hasAGE {
		return nil
	}

	hexID := strings.ReplaceAll(strings.ToLower(workspaceID), "-", "")
	graphName := "workspace_graph_" + hexID

	if _, err := tx.ExecContext(ctx, `SAVEPOINT sp_age_graph_init`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SET LOCAL search_path = ag_catalog, "$user", public`); err != nil {
		_, _ = tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_age_graph_init`)
		return err
	}

	stmt := fmt.Sprintf(`
DO $$
DECLARE
    gname text := '%s';
BEGIN
    IF NOT EXISTS (SELECT 1 FROM ag_catalog.ag_graph WHERE name = gname) THEN
        PERFORM ag_catalog.create_graph(gname);
    END IF;
    PERFORM ag_catalog.create_vlabel(gname, 'Component');
    PERFORM ag_catalog.create_vlabel(gname, 'Decision');
    PERFORM ag_catalog.create_vlabel(gname, 'Constraint');
    PERFORM ag_catalog.create_vlabel(gname, 'Task');
    PERFORM ag_catalog.create_elabel(gname, 'DEPENDS_ON');
    PERFORM ag_catalog.create_elabel(gname, 'MODIFIES');
    PERFORM ag_catalog.create_elabel(gname, 'CONSTRAINED_BY');
    PERFORM ag_catalog.create_elabel(gname, 'DECIDED_IN');
    PERFORM ag_catalog.create_elabel(gname, 'BLOCKS');
EXCEPTION WHEN OTHERS THEN
    RAISE NOTICE 'Graph %% or labels already configured: %%', gname, SQLERRM;
END $$;
`, graphName)

	if _, err := tx.ExecContext(ctx, stmt); err != nil {
		_, _ = tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_age_graph_init`)
		return err
	}
	_, _ = tx.ExecContext(ctx, `RELEASE SAVEPOINT sp_age_graph_init`)
	return nil
}

// SessionHandler handles /auth/me and /auth/logout.
type SessionHandler struct {
	store        SessionStore
	cookieSecure bool
}

func NewSessionHandler(store SessionStore, cookieSecure bool) *SessionHandler {
	return &SessionHandler{
		store:        store,
		cookieSecure: cookieSecure,
	}
}

func (h *SessionHandler) Me(w http.ResponseWriter, r *http.Request) {
	claims, ok := ClaimsFromContext(r.Context())
	if !ok {
		writeAuthError(w, http.StatusUnauthorized, "missing authenticated session")
		return
	}
	if h.store == nil {
		writeAuthError(w, http.StatusServiceUnavailable, "session store not configured")
		return
	}

	user, workspaces, err := h.store.GetUserAndWorkspaces(r.Context(), claims.Sub)
	if err != nil {
		if errors.Is(err, ErrUserNotFound) {
			writeAuthError(w, http.StatusUnauthorized, "user not found")
			return
		}
		if errors.Is(err, ErrDBNotConfigured) {
			writeAuthError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeAuthError(w, http.StatusInternalServerError, "failed to load session user")
		return
	}
	if workspaces == nil {
		workspaces = make([]WorkspaceMembership, 0)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"user":       user,
		"workspaces": workspaces,
	})
}

func (h *SessionHandler) Logout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   h.cookieSecure,
		MaxAge:   -1,
		Expires:  time.Unix(0, 0).UTC(),
	})

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}
