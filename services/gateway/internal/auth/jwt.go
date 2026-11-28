package auth

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const Issuer = "sync-tool"

var (
	ErrInvalidToken = errors.New("invalid token")
	ErrTokenExpired = errors.New("token expired")
	ErrInvalidSeed  = errors.New("invalid ed25519 seed")
)

// Claims represents the signed Ed25519 JWT payload for session and workspace API tokens.
type Claims struct {
	Iss string `json:"iss"`
	Sub string `json:"sub"`
	WS  string `json:"ws,omitempty"`
	Typ string `json:"typ"`
	JTI string `json:"jti"`
	IAT int64  `json:"iat"`
	EXP int64  `json:"exp"`
}

// Signer issues and verifies EdDSA (Ed25519) JWTs in memory.
type Signer struct {
	priv ed25519.PrivateKey
	pub  ed25519.PublicKey
}

// NewSignerFromSeed constructs a Signer from a 32-byte Ed25519 seed.
func NewSignerFromSeed(seed []byte) (*Signer, error) {
	if len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("%w: expected %d bytes, got %d", ErrInvalidSeed, ed25519.SeedSize, len(seed))
	}
	priv := ed25519.NewKeyFromSeed(seed)
	pub := priv.Public().(ed25519.PublicKey)
	return &Signer{priv: priv, pub: pub}, nil
}

func decodeBase64Seed(raw string) ([]byte, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, ErrInvalidSeed
	}
	if b, err := base64.StdEncoding.DecodeString(s); err == nil {
		return b, nil
	}
	return base64.RawStdEncoding.DecodeString(s)
}

// LoadOrCreateSigner loads an Ed25519 seed from seedEnv (base64) or <keyDir>/jwt_ed25519.seed,
// generating and persisting a new seed (0600) and public key (0644) on first run in dev.
func LoadOrCreateSigner(seedEnv, keyDir string) (*Signer, error) {
	if strings.TrimSpace(seedEnv) != "" {
		seed, err := decodeBase64Seed(seedEnv)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidSeed, err)
		}
		return NewSignerFromSeed(seed)
	}

	if strings.TrimSpace(keyDir) == "" {
		keyDir = filepath.Join(".", "data", "keys")
	}
	seedPath := filepath.Join(keyDir, "jwt_ed25519.seed")
	pubPath := filepath.Join(keyDir, "jwt_ed25519.pub")

	if raw, err := os.ReadFile(seedPath); err == nil {
		seed, decErr := decodeBase64Seed(string(raw))
		if decErr != nil {
			return nil, fmt.Errorf("%w in %s: %v", ErrInvalidSeed, seedPath, decErr)
		}
		signer, err := NewSignerFromSeed(seed)
		if err != nil {
			return nil, err
		}
		if _, statErr := os.Stat(pubPath); os.IsNotExist(statErr) {
			_ = os.WriteFile(pubPath, []byte(base64.StdEncoding.EncodeToString(signer.pub)+"\n"), 0o644)
		}
		return signer, nil
	} else if !os.IsNotExist(err) {
		return nil, err
	}

	if err := os.MkdirAll(keyDir, 0o700); err != nil {
		return nil, err
	}
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		return nil, err
	}
	signer, err := NewSignerFromSeed(seed)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(seedPath, []byte(base64.StdEncoding.EncodeToString(seed)+"\n"), 0o600); err != nil {
		return nil, err
	}
	if err := os.WriteFile(pubPath, []byte(base64.StdEncoding.EncodeToString(signer.pub)+"\n"), 0o644); err != nil {
		return nil, err
	}
	return signer, nil
}

// PublicKeyBase64 returns the base64-encoded 32-byte Ed25519 public key.
func (s *Signer) PublicKeyBase64() string {
	return base64.StdEncoding.EncodeToString(s.pub)
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

// Issue signs claims into a compact EdDSA JWT.
func (s *Signer) Issue(c Claims) (string, error) {
	if c.Sub == "" || c.JTI == "" || c.EXP <= 0 {
		return "", fmt.Errorf("%w: sub, jti, and positive exp are required", ErrInvalidToken)
	}
	if c.Iss == "" {
		c.Iss = Issuer
	}
	if c.IAT == 0 {
		c.IAT = time.Now().Unix()
	}
	if c.Typ == "" {
		c.Typ = "api"
	}

	hdrBytes, err := json.Marshal(jwtHeader{Alg: "EdDSA", Typ: "JWT"})
	if err != nil {
		return "", err
	}
	payBytes, err := json.Marshal(c)
	if err != nil {
		return "", err
	}

	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(payBytes)
	sig := ed25519.Sign(s.priv, []byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// Verify checks algorithm, Ed25519 signature, issuer, required fields, and expiry.
func (s *Signer) Verify(token string) (*Claims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return nil, ErrInvalidToken
	}

	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, ErrInvalidToken
	}
	var hdr jwtHeader
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil || hdr.Alg != "EdDSA" {
		return nil, ErrInvalidToken
	}

	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(sig) != ed25519.SignatureSize {
		return nil, ErrInvalidToken
	}

	signingInput := parts[0] + "." + parts[1]
	if !ed25519.Verify(s.pub, []byte(signingInput), sig) {
		return nil, ErrInvalidToken
	}

	payBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, ErrInvalidToken
	}
	var claims Claims
	if err := json.Unmarshal(payBytes, &claims); err != nil {
		return nil, ErrInvalidToken
	}
	if claims.Iss != Issuer || claims.Sub == "" || claims.JTI == "" || claims.EXP <= 0 {
		return nil, ErrInvalidToken
	}
	if time.Now().Unix() >= claims.EXP {
		return nil, ErrTokenExpired
	}
	return &claims, nil
}

