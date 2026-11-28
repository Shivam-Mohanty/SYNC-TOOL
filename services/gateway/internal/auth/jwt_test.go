package auth_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

func TestJWT_SignVerifyRoundTrip(t *testing.T) {
	signer := testSigner(t)
	tok, err := signer.Issue(auth.Claims{
		Sub: "user-1",
		WS:  "ws-1",
		Typ: "api",
		JTI: "jti-1",
		EXP: time.Now().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("Issue failed: %v", err)
	}

	got, err := signer.Verify(tok)
	if err != nil {
		t.Fatalf("Verify failed: %v", err)
	}
	if got.Sub != "user-1" || got.WS != "ws-1" || got.JTI != "jti-1" || got.Iss != auth.Issuer {
		t.Fatalf("unexpected claims: %+v", got)
	}
}

func TestJWT_RejectsExpiredWrongKeyTamperAndBadAlg(t *testing.T) {
	signer := testSigner(t)
	other := testSigner(t)

	// Expired
	expTok, _ := signer.Issue(auth.Claims{
		Sub: "user-1", WS: "ws-1", Typ: "api", JTI: "jti-exp",
		EXP: time.Now().Add(-time.Minute).Unix(),
	})
	if _, err := signer.Verify(expTok); !errors.Is(err, auth.ErrTokenExpired) {
		t.Fatalf("expected ErrTokenExpired, got %v", err)
	}

	// Wrong key
	validTok, _ := signer.Issue(auth.Claims{
		Sub: "user-1", WS: "ws-1", Typ: "api", JTI: "jti-ok",
		EXP: time.Now().Add(time.Hour).Unix(),
	})
	if _, err := other.Verify(validTok); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for wrong key, got %v", err)
	}

	// Tampered payload
	parts := strings.Split(validTok, ".")
	tamperedPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"sync-tool","sub":"admin","ws":"ws-2","typ":"api","jti":"jti-ok","iat":1,"exp":9999999999}`))
	if _, err := signer.Verify(parts[0] + "." + tamperedPayload + "." + parts[2]); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for tampered payload, got %v", err)
	}

	// alg=none and alg=HS256 rejected
	for _, alg := range []string{"none", "HS256"} {
		hdr, _ := json.Marshal(map[string]string{"alg": alg, "typ": "JWT"})
		forged := base64.RawURLEncoding.EncodeToString(hdr) + "." + parts[1] + "." + parts[2]
		if _, err := signer.Verify(forged); !errors.Is(err, auth.ErrInvalidToken) {
			t.Fatalf("expected ErrInvalidToken for alg=%s, got %v", alg, err)
		}
	}
}

func TestLoadOrCreateSigner_PersistsAndReloads(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "keys")
	s1, err := auth.LoadOrCreateSigner("", dir)
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}
	s2, err := auth.LoadOrCreateSigner("", dir)
	if err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	if s1.PublicKeyBase64() != s2.PublicKeyBase64() {
		t.Fatalf("reloaded public key mismatch")
	}

	tok, _ := s1.Issue(auth.Claims{
		Sub: "u1", WS: "ws1", Typ: "api", JTI: "j1", EXP: time.Now().Add(time.Hour).Unix(),
	})
	if _, err := s2.Verify(tok); err != nil {
		t.Fatalf("reloaded signer failed to verify token: %v", err)
	}
}

