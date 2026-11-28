package api_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/sync-tool/gateway/internal/api"
	"github.com/sync-tool/gateway/internal/auth"
	"github.com/sync-tool/gateway/internal/crypto"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type storedBYOK struct {
	encDEK    []byte
	encKey    []byte
	nonce     []byte
	keyHash   string
	createdBy string
	createdAt time.Time
	updatedAt time.Time
}

type fakeBYOKStore struct {
	keys map[string]storedBYOK
}

func newFakeBYOKStore() *fakeBYOKStore {
	return &fakeBYOKStore{keys: make(map[string]storedBYOK)}
}

func (f *fakeBYOKStore) ListKeys(_ context.Context, wsID string) ([]api.BYOKKeyMetadata, error) {
	out := make([]api.BYOKKeyMetadata, 0)
	prefix := wsID + ":"
	for k, v := range f.keys {
		if strings.HasPrefix(k, prefix) {
			out = append(out, api.BYOKKeyMetadata{
				Provider:  strings.TrimPrefix(k, prefix),
				KeyHash:   v.keyHash,
				CreatedBy: v.createdBy,
				CreatedAt: v.createdAt,
				UpdatedAt: v.updatedAt,
			})
		}
	}
	return out, nil
}

func (f *fakeBYOKStore) UpsertKey(_ context.Context, wsID, provider string, encDEK, encKey, nonce []byte, keyHash, actorID string) (api.BYOKUpsertResult, error) {
	now := time.Now().UTC()
	key := wsID + ":" + provider
	createdAt := now
	if existing, ok := f.keys[key]; ok {
		createdAt = existing.createdAt
	}
	f.keys[key] = storedBYOK{
		encDEK:    append([]byte(nil), encDEK...),
		encKey:    append([]byte(nil), encKey...),
		nonce:     append([]byte(nil), nonce...),
		keyHash:   keyHash,
		createdBy: actorID,
		createdAt: createdAt,
		updatedAt: now,
	}
	return api.BYOKUpsertResult{
		Provider:  provider,
		KeyHash:   keyHash,
		UpdatedAt: now,
	}, nil
}

func (f *fakeBYOKStore) DeleteKey(_ context.Context, wsID, provider string) (bool, error) {
	key := wsID + ":" + provider
	if _, ok := f.keys[key]; !ok {
		return false, nil
	}
	delete(f.keys, key)
	return true, nil
}

func TestBYOK_VaultEncryptionRotationAndMaskedList(t *testing.T) {
	dek := make([]byte, 32)
	if _, err := rand.Read(dek); err != nil {
		t.Fatal(err)
	}

	var vaultTokenSeen string
	vaultClient := api.NewHTTPVaultDataKeyClient("http://vault.local", "hvs.test-vault-root-token", &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			rr := httptest.NewRecorder()
			if r.Method != http.MethodPost || r.URL.Path != "/v1/transit/datakey/plaintext/workspace-kek" {
				http.NotFound(rr, r)
				return rr.Result(), nil
			}
			vaultTokenSeen = r.Header.Get("X-Vault-Token")
			_ = json.NewEncoder(rr).Encode(map[string]any{
				"data": map[string]string{
					"ciphertext": "vault:v1:wrapped-dek-123",
					"plaintext":  base64.StdEncoding.EncodeToString(dek),
				},
			})
			return rr.Result(), nil
		}),
	})

	store := newFakeBYOKStore()
	h := api.NewBYOKHandler(store, vaultClient)
	wsID := "11111111-1111-1111-1111-111111111111"
	actorID := "22222222-2222-2222-2222-222222222222"

	r := chi.NewRouter()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			ctx := auth.WithClaims(req.Context(), &auth.Claims{Sub: actorID, Typ: "session", JTI: "j1", EXP: time.Now().Add(time.Hour).Unix()})
			next.ServeHTTP(w, req.WithContext(ctx))
		})
	})
	r.Get("/api/workspaces/{ws}/byok", h.ListKeys)
	r.Put("/api/workspaces/{ws}/byok", h.PutKey)
	r.Delete("/api/workspaces/{ws}/byok/{provider}", h.DeleteKey)

	// 1. Invalid provider -> 400
	req := httptest.NewRequest(http.MethodPut, "/api/workspaces/"+wsID+"/byok", strings.NewReader(`{"provider":"cohere","api_key":"secret"}`))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid provider: want 400, got %d", rec.Code)
	}

	// 2. PUT openai key -> 200, encrypted with 12-byte nonce, decryptable with DEK
	secretKey := "sk-live-supersecret-byok-1234567890"
	req = httptest.NewRequest(http.MethodPut, "/api/workspaces/"+wsID+"/byok", strings.NewReader(`{"provider":"OpenAI","api_key":"`+secretKey+`"}`))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("put key: want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if vaultTokenSeen != "hvs.test-vault-root-token" {
		t.Fatalf("expected X-Vault-Token header, got %q", vaultTokenSeen)
	}
	if strings.Contains(rec.Body.String(), secretKey) {
		t.Fatal("response body must never contain raw API key")
	}

	stored1 := store.keys[wsID+":openai"]
	if len(stored1.nonce) != 12 {
		t.Fatalf("expected 12-byte GCM nonce, got %d", len(stored1.nonce))
	}
	plain1, err := crypto.DecryptWithDEK(dek, stored1.encKey, stored1.nonce)
	if err != nil || string(plain1) != secretKey {
		t.Fatalf("decrypt stored key failed: err=%v plain=%q", err, string(plain1))
	}

	// 3. Key rotation with same key regenerates both encrypted_key and key_nonce while keeping key_hash identical
	req = httptest.NewRequest(http.MethodPut, "/api/workspaces/"+wsID+"/byok", strings.NewReader(`{"provider":"openai","api_key":"`+secretKey+`"}`))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("rotate key: want 200, got %d", rec.Code)
	}
	stored2 := store.keys[wsID+":openai"]
	if bytes.Equal(stored1.nonce, stored2.nonce) || bytes.Equal(stored1.encKey, stored2.encKey) {
		t.Fatal("key rotation must regenerate both encrypted_key and key_nonce")
	}
	if stored1.keyHash != stored2.keyHash {
		t.Fatalf("key_hash changed across same-key rotation: %s vs %s", stored1.keyHash, stored2.keyHash)
	}

	// 4. GET /byok returns metadata + key_hash only (never raw key)
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/byok", nil)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list keys: want 200, got %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), secretKey) {
		t.Fatal("list response leaked raw API key")
	}
	if !strings.Contains(rec.Body.String(), stored2.keyHash) {
		t.Fatalf("list response missing key_hash: %s", rec.Body.String())
	}

	// 5. DELETE /byok/openai -> 200, second DELETE -> 404
	req = httptest.NewRequest(http.MethodDelete, "/api/workspaces/"+wsID+"/byok/openai", nil)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete key: want 200, got %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodDelete, "/api/workspaces/"+wsID+"/byok/openai", nil)
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("delete missing key: want 404, got %d", rec.Code)
	}
}
