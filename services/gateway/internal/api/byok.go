package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/sync-tool/gateway/internal/auth"
	"github.com/sync-tool/gateway/internal/crypto"
)

type VaultDataKeyClient interface {
	GenerateDataKey(ctx context.Context) (wrappedDEK []byte, plaintextDEK []byte, err error)
}

type HTTPVaultDataKeyClient struct {
	vaultAddr  string
	vaultToken string
	httpClient *http.Client
}

func NewHTTPVaultDataKeyClient(vaultAddr, vaultToken string, client *http.Client) *HTTPVaultDataKeyClient {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &HTTPVaultDataKeyClient{
		vaultAddr:  strings.TrimRight(strings.TrimSpace(vaultAddr), "/"),
		vaultToken: vaultToken,
		httpClient: client,
	}
}

func (c *HTTPVaultDataKeyClient) GenerateDataKey(ctx context.Context) ([]byte, []byte, error) {
	url := fmt.Sprintf("%s/v1/transit/datakey/plaintext/workspace-kek", c.vaultAddr)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader([]byte(`{}`)))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("X-Vault-Token", c.vaultToken)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, nil, fmt.Errorf("vault datakey returned HTTP %d: %s", resp.StatusCode, string(body))
	}

	var vaultResp struct {
		Data struct {
			Ciphertext string `json:"ciphertext"`
			Plaintext  string `json:"plaintext"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&vaultResp); err != nil {
		return nil, nil, fmt.Errorf("failed to decode vault datakey response: %w", err)
	}
	if vaultResp.Data.Ciphertext == "" || vaultResp.Data.Plaintext == "" {
		return nil, nil, errors.New("vault datakey response missing ciphertext or plaintext")
	}

	dek, err := base64.StdEncoding.DecodeString(vaultResp.Data.Plaintext)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to decode plaintext DEK: %w", err)
	}
	return []byte(vaultResp.Data.Ciphertext), dek, nil
}

type BYOKKeyMetadata struct {
	Provider  string    `json:"provider"`
	KeyHash   string    `json:"key_hash"`
	CreatedBy string    `json:"created_by"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type BYOKUpsertResult struct {
	Provider  string    `json:"provider"`
	KeyHash   string    `json:"key_hash"`
	UpdatedAt time.Time `json:"updated_at"`
}

type BYOKStore interface {
	ListKeys(ctx context.Context, workspaceID string) ([]BYOKKeyMetadata, error)
	UpsertKey(ctx context.Context, workspaceID, provider string, encDEK, encKey, nonce []byte, keyHash, actorID string) (BYOKUpsertResult, error)
	DeleteKey(ctx context.Context, workspaceID, provider string) (bool, error)
}

type PGBYOKStore struct {
	db *sql.DB
}

func NewPGBYOKStore(db *sql.DB) *PGBYOKStore {
	return &PGBYOKStore{db: db}
}

func (s *PGBYOKStore) ListKeys(ctx context.Context, workspaceID string) ([]BYOKKeyMetadata, error) {
	if s == nil || s.db == nil {
		return nil, auth.ErrDBNotConfigured
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT provider, key_hash, created_by::text, created_at, updated_at
		FROM workspace_provider_keys
		WHERE workspace_id = $1
		ORDER BY provider ASC
	`, workspaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]BYOKKeyMetadata, 0)
	for rows.Next() {
		var item BYOKKeyMetadata
		if err := rows.Scan(&item.Provider, &item.KeyHash, &item.CreatedBy, &item.CreatedAt, &item.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *PGBYOKStore) UpsertKey(ctx context.Context, workspaceID, provider string, encDEK, encKey, nonce []byte, keyHash, actorID string) (BYOKUpsertResult, error) {
	if s == nil || s.db == nil {
		return BYOKUpsertResult{}, auth.ErrDBNotConfigured
	}
	var res BYOKUpsertResult
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO workspace_provider_keys (workspace_id, provider, encrypted_dek, encrypted_key, key_nonce, key_hash, created_by, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
		ON CONFLICT (workspace_id, provider) DO UPDATE
		SET encrypted_dek = EXCLUDED.encrypted_dek,
		    encrypted_key = EXCLUDED.encrypted_key,
		    key_nonce = EXCLUDED.key_nonce,
		    key_hash = EXCLUDED.key_hash,
		    created_by = EXCLUDED.created_by,
		    updated_at = NOW()
		RETURNING provider, key_hash, updated_at
	`, workspaceID, provider, encDEK, encKey, nonce, keyHash, actorID).Scan(&res.Provider, &res.KeyHash, &res.UpdatedAt)
	if err != nil {
		return BYOKUpsertResult{}, err
	}
	return res, nil
}

func (s *PGBYOKStore) DeleteKey(ctx context.Context, workspaceID, provider string) (bool, error) {
	if s == nil || s.db == nil {
		return false, auth.ErrDBNotConfigured
	}
	res, err := s.db.ExecContext(ctx, `
		DELETE FROM workspace_provider_keys
		WHERE workspace_id = $1 AND provider = $2
	`, workspaceID, provider)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

type BYOKHandler struct {
	store BYOKStore
	vault VaultDataKeyClient
}

func NewBYOKHandler(store BYOKStore, vault VaultDataKeyClient) *BYOKHandler {
	return &BYOKHandler{
		store: store,
		vault: vault,
	}
}

func normalizeBYOKProvider(raw string) (string, bool) {
	p := strings.ToLower(strings.TrimSpace(raw))
	switch p {
	case "openai", "anthropic", "gemini":
		return p, true
	default:
		return "", false
	}
}

func (h *BYOKHandler) ListKeys(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	keys, err := h.store.ListKeys(r.Context(), wsID)
	if err != nil {
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to list provider keys")
		return
	}
	if keys == nil {
		keys = make([]BYOKKeyMetadata, 0)
	}
	writeJSON(w, http.StatusOK, map[string]any{"keys": keys})
}

func (h *BYOKHandler) PutKey(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	actorID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "missing authenticated user")
		return
	}
	if h.vault == nil {
		writeError(w, http.StatusServiceUnavailable, "vault kms not configured")
		return
	}

	bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, 64*1024))
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed to read request body")
		return
	}
	defer crypto.WipeBytes(bodyBytes)

	var req struct {
		Provider string `json:"provider"`
		APIKey   string `json:"api_key"`
	}
	if err := json.Unmarshal(bodyBytes, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json payload")
		return
	}

	provider, validProvider := normalizeBYOKProvider(req.Provider)
	if !validProvider {
		writeError(w, http.StatusBadRequest, "unsupported provider: must be openai, anthropic, or gemini")
		return
	}

	trimmedKey := strings.TrimSpace(req.APIKey)
	if trimmedKey == "" {
		writeError(w, http.StatusBadRequest, "api_key is required")
		return
	}
	rawKey := []byte(trimmedKey)
	defer crypto.WipeBytes(rawKey)

	wrappedDEK, dek, err := h.vault.GenerateDataKey(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, "failed to generate data encryption key")
		return
	}
	defer crypto.WipeBytes(dek)

	encKey, nonce, keyHash, err := crypto.EncryptWithDEK(dek, rawKey)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to encrypt api key")
		return
	}

	res, err := h.store.UpsertKey(r.Context(), wsID, provider, wrappedDEK, encKey, nonce, keyHash, actorID)
	if err != nil {
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to store encrypted key")
		return
	}

	writeJSON(w, http.StatusOK, res)
}

func (h *BYOKHandler) DeleteKey(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	provider, valid := normalizeBYOKProvider(chi.URLParam(r, "provider"))
	if !valid {
		writeError(w, http.StatusBadRequest, "unsupported provider: must be openai, anthropic, or gemini")
		return
	}

	deleted, err := h.store.DeleteKey(r.Context(), wsID, provider)
	if err != nil {
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to delete provider key")
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, "provider key not found")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"deleted":  true,
		"provider": provider,
	})
}
