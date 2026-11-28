package auth_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sync-tool/gateway/internal/auth"
	"github.com/sync-tool/gateway/internal/crypto"
)

func TestStaticKeyResolver(t *testing.T) {
	r := auth.NewStaticKeyResolver(map[string]string{
		"ws-1:openai": "sk-workspace-key",
	})

	key, err := r.ResolveWorkspaceKey(context.Background(), "ws-1", "openai")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(key) != "sk-workspace-key" {
		t.Fatalf("expected sk-workspace-key, got %q", string(key))
	}

	// Env fallback
	t.Setenv("GEMINI_API_KEY", "AIza-env-fallback-key")
	gKey, err := r.ResolveWorkspaceKey(context.Background(), "ws-other", "gemini")
	if err != nil {
		t.Fatalf("expected env fallback to succeed, got %v", err)
	}
	if string(gKey) != "AIza-env-fallback-key" {
		t.Fatalf("unexpected env key: %q", string(gKey))
	}

	// Missing key returns ErrKeyNotFound
	_, err = r.ResolveWorkspaceKey(context.Background(), "ws-missing", "anthropic")
	if !errors.Is(err, auth.ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

// Minimal sql/driver stub for testing VaultDBKeyResolver without a live Postgres instance.
type fakeRow struct {
	encDEK   []byte
	encKey   []byte
	keyNonce []byte
	found    bool
}

type fakeDriver struct {
	row fakeRow
}

func (d *fakeDriver) Open(name string) (driver.Conn, error) { return &fakeConn{row: d.row}, nil }

type fakeConn struct{ row fakeRow }

func (c *fakeConn) Prepare(query string) (driver.Stmt, error) { return nil, nil }
func (c *fakeConn) Close() error                              { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)                 { return nil, nil }
func (c *fakeConn) QueryContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	return &fakeRows{row: c.row}, nil
}

type fakeRows struct {
	row  fakeRow
	read bool
}

func (r *fakeRows) Columns() []string { return []string{"encrypted_dek", "encrypted_key", "key_nonce"} }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if !r.row.found || r.read {
		return io.EOF
	}
	r.read = true
	dest[0] = r.row.encDEK
	dest[1] = r.row.encKey
	dest[2] = r.row.keyNonce
	return nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newHandlerClient(h http.Handler) *http.Client {
	return &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			return rec.Result(), nil
		}),
	}
}

func TestVaultDBKeyResolver_UnwrapAndDecrypt(t *testing.T) {
	dek := make([]byte, 32)
	if _, err := rand.Read(dek); err != nil {
		t.Fatal(err)
	}
	plainKey := []byte("sk-live-secret-byok-key")
	encKey, nonce, _, err := crypto.EncryptWithDEK(dek, plainKey)
	if err != nil {
		t.Fatal(err)
	}

	vaultHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/transit/decrypt/workspace-kek" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("X-Vault-Token") != "test-vault-token" {
			http.Error(w, "unauthorized", http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]string{
				"plaintext": base64.StdEncoding.EncodeToString(dek),
			},
		})
	})
	vaultClient := newHandlerClient(vaultHandler)
	vaultAddr := "http://vault.local"

	sql.Register("fake_pg_found", &fakeDriver{row: fakeRow{
		encDEK:   []byte("vault:v1:wrapped-dek"),
		encKey:   encKey,
		keyNonce: nonce,
		found:    true,
	}})
	db, err := sql.Open("fake_pg_found", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	resolver := auth.NewVaultDBKeyResolverWithClient(db, vaultAddr, "test-vault-token", vaultClient)
	got, err := resolver.ResolveWorkspaceKey(context.Background(), "ws-1", "openai")
	if err != nil {
		t.Fatalf("ResolveWorkspaceKey failed: %v", err)
	}
	if string(got) != string(plainKey) {
		t.Fatalf("expected %q, got %q", string(plainKey), string(got))
	}

	// Vault error propagates as ErrVaultDecryption
	badVault := auth.NewVaultDBKeyResolverWithClient(db, vaultAddr, "wrong-token", vaultClient)
	_, err = badVault.ResolveWorkspaceKey(context.Background(), "ws-1", "openai")
	if !errors.Is(err, auth.ErrVaultDecryption) {
		t.Fatalf("expected ErrVaultDecryption, got %v", err)
	}

	// Missing DB row returns ErrKeyNotFound
	sql.Register("fake_pg_empty", &fakeDriver{row: fakeRow{found: false}})
	emptyDB, _ := sql.Open("fake_pg_empty", "")
	defer emptyDB.Close()
	emptyResolver := auth.NewVaultDBKeyResolverWithClient(emptyDB, vaultAddr, "test-vault-token", vaultClient)
	_, err = emptyResolver.ResolveWorkspaceKey(context.Background(), "ws-missing", "openai")
	if !errors.Is(err, auth.ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

