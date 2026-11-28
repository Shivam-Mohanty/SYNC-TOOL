package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	OAuthStateCookieName    = "sync_oauth_state"
	OAuthRedirectCookieName = "sync_oauth_redirect"
	DefaultGitHubOAuthURL   = "https://github.com"
	DefaultGitHubAPIURL     = "https://api.github.com"
	DefaultFrontendURL      = "http://localhost:3000"
	DefaultSessionTTL       = 7 * 24 * time.Hour
)

type GitHubUser struct {
	ID        int64  `json:"id"`
	Login     string `json:"login"`
	Name      string `json:"name"`
	AvatarURL string `json:"avatar_url"`
}

type OAuthUserStore interface {
	UpsertGitHubUserAndEnsureWorkspace(ctx context.Context, gh GitHubUser) (*UserProfile, error)
}

type OAuthConfig struct {
	ClientID     string
	ClientSecret string
	RedirectURL  string
	OAuthBaseURL string
	APIBaseURL   string
	FrontendURL  string
	SessionTTL   time.Duration
	CookieSecure bool
	HTTPClient   *http.Client
	Transport    http.RoundTripper
	Signer       *Signer
	Store        OAuthUserStore
	Logger       *slog.Logger
}

type OAuthHandler struct {
	cfg        OAuthConfig
	httpClient *http.Client
	logger     *slog.Logger
}

func NewOAuthHandler(cfg OAuthConfig) *OAuthHandler {
	if strings.TrimSpace(cfg.OAuthBaseURL) == "" {
		cfg.OAuthBaseURL = DefaultGitHubOAuthURL
	}
	cfg.OAuthBaseURL = strings.TrimRight(strings.TrimSpace(cfg.OAuthBaseURL), "/")

	if strings.TrimSpace(cfg.APIBaseURL) == "" {
		cfg.APIBaseURL = DefaultGitHubAPIURL
	}
	cfg.APIBaseURL = strings.TrimRight(strings.TrimSpace(cfg.APIBaseURL), "/")

	if strings.TrimSpace(cfg.FrontendURL) == "" {
		cfg.FrontendURL = DefaultFrontendURL
	}
	cfg.FrontendURL = strings.TrimRight(strings.TrimSpace(cfg.FrontendURL), "/")

	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = DefaultSessionTTL
	}

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{
			Timeout:   10 * time.Second,
			Transport: cfg.Transport,
		}
	} else if cfg.Transport != nil && client.Transport == nil {
		client.Transport = cfg.Transport
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &OAuthHandler{
		cfg:        cfg,
		httpClient: client,
		logger:     logger,
	}
}

// sanitizeRedirect ensures redirect paths are strictly relative to the frontend origin (anti-open-redirect).
func sanitizeRedirect(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "/"
	}
	if strings.ContainsAny(s, "\r\n\x00\\") {
		return "/"
	}
	if !strings.HasPrefix(s, "/") || strings.HasPrefix(s, "//") {
		return "/"
	}
	u, err := url.Parse(s)
	if err != nil || u.Scheme != "" || u.Host != "" {
		return "/"
	}
	return s
}

func generateOAuthState() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func (h *OAuthHandler) resolveRedirectURI(r *http.Request) string {
	if strings.TrimSpace(h.cfg.RedirectURL) != "" {
		return strings.TrimSpace(h.cfg.RedirectURL)
	}
	scheme := "http"
	if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	host := r.Host
	if host == "" {
		host = "localhost:8080"
	}
	return scheme + "://" + host + "/auth/github/callback"
}

func (h *OAuthHandler) Login(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(h.cfg.ClientID) == "" {
		writeAuthError(w, http.StatusServiceUnavailable, "github oauth client id not configured")
		return
	}

	state, err := generateOAuthState()
	if err != nil {
		writeAuthError(w, http.StatusInternalServerError, "failed to generate oauth state")
		return
	}

	safeRedirect := sanitizeRedirect(r.URL.Query().Get("redirect"))
	now := time.Now().UTC()

	http.SetCookie(w, &http.Cookie{
		Name:     OAuthStateCookieName,
		Value:    state,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   h.cfg.CookieSecure,
		MaxAge:   600,
		Expires:  now.Add(10 * time.Minute),
	})

	http.SetCookie(w, &http.Cookie{
		Name:     OAuthRedirectCookieName,
		Value:    safeRedirect,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   h.cfg.CookieSecure,
		MaxAge:   600,
		Expires:  now.Add(10 * time.Minute),
	})

	params := url.Values{}
	params.Set("client_id", h.cfg.ClientID)
	params.Set("redirect_uri", h.resolveRedirectURI(r))
	params.Set("scope", "read:user")
	params.Set("state", state)

	authorizeURL := h.cfg.OAuthBaseURL + "/login/oauth/authorize?" + params.Encode()
	http.Redirect(w, r, authorizeURL, http.StatusFound)
}

func (h *OAuthHandler) clearOAuthCookies(w http.ResponseWriter) {
	for _, name := range []string{OAuthStateCookieName, OAuthRedirectCookieName} {
		http.SetCookie(w, &http.Cookie{
			Name:     name,
			Value:    "",
			Path:     "/",
			HttpOnly: true,
			SameSite: http.SameSiteLaxMode,
			Secure:   h.cfg.CookieSecure,
			MaxAge:   -1,
			Expires:  time.Unix(0, 0).UTC(),
		})
	}
}

func (h *OAuthHandler) Callback(w http.ResponseWriter, r *http.Request) {
	h.clearOAuthCookies(w)

	if errParam := strings.TrimSpace(r.URL.Query().Get("error")); errParam != "" {
		writeAuthError(w, http.StatusUnauthorized, "github authorization denied")
		return
	}

	stateCookie, err := r.Cookie(OAuthStateCookieName)
	stateParam := r.URL.Query().Get("state")
	if err != nil || stateCookie.Value == "" || stateParam == "" ||
		subtle.ConstantTimeCompare([]byte(stateCookie.Value), []byte(stateParam)) != 1 {
		writeAuthError(w, http.StatusForbidden, "invalid oauth state")
		return
	}

	code := strings.TrimSpace(r.URL.Query().Get("code"))
	if code == "" {
		writeAuthError(w, http.StatusBadRequest, "missing authorization code")
		return
	}

	if h.cfg.Signer == nil || h.cfg.Store == nil {
		writeAuthError(w, http.StatusServiceUnavailable, "authentication backend not configured")
		return
	}

	accessToken, status, err := h.exchangeCode(r.Context(), code, h.resolveRedirectURI(r))
	if err != nil {
		h.logger.Warn("github oauth token exchange failed", "status", status, "err", err)
		writeAuthError(w, status, err.Error())
		return
	}

	ghUser, status, err := h.fetchGitHubUser(r.Context(), accessToken)
	if err != nil {
		h.logger.Warn("github user profile fetch failed", "status", status, "err", err)
		writeAuthError(w, status, err.Error())
		return
	}

	user, err := h.cfg.Store.UpsertGitHubUserAndEnsureWorkspace(r.Context(), ghUser)
	if err != nil {
		if errors.Is(err, ErrDBNotConfigured) {
			writeAuthError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		h.logger.Error("failed to upsert github user", "err", err)
		writeAuthError(w, http.StatusInternalServerError, "failed to provision user")
		return
	}

	now := time.Now().UTC()
	exp := now.Add(h.cfg.SessionTTL)
	jwtTok, err := h.cfg.Signer.Issue(Claims{
		Iss: Issuer,
		Sub: user.ID,
		Typ: "session",
		JTI: uuid.NewString(),
		IAT: now.Unix(),
		EXP: exp.Unix(),
	})
	if err != nil {
		h.logger.Error("failed to sign session jwt", "err", err)
		writeAuthError(w, http.StatusInternalServerError, "failed to issue session")
		return
	}

	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    jwtTok,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   h.cfg.CookieSecure,
		MaxAge:   int(h.cfg.SessionTTL.Seconds()),
		Expires:  exp,
	})

	safeRedirect := "/"
	if rc, err := r.Cookie(OAuthRedirectCookieName); err == nil {
		safeRedirect = sanitizeRedirect(rc.Value)
	}
	http.Redirect(w, r, h.cfg.FrontendURL+safeRedirect, http.StatusFound)
}

func (h *OAuthHandler) exchangeCode(ctx context.Context, code, redirectURI string) (string, int, error) {
	form := url.Values{}
	form.Set("client_id", h.cfg.ClientID)
	form.Set("client_secret", h.cfg.ClientSecret)
	form.Set("code", code)
	if redirectURI != "" {
		form.Set("redirect_uri", redirectURI)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.cfg.OAuthBaseURL+"/login/oauth/access_token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", http.StatusInternalServerError, errors.New("failed to build token request")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := h.httpClient.Do(req)
	if err != nil {
		return "", http.StatusBadGateway, errors.New("github oauth unreachable")
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", http.StatusBadGateway, errors.New("failed to read github oauth response")
	}
	if resp.StatusCode >= 500 {
		return "", http.StatusBadGateway, errors.New("github oauth upstream error")
	}
	if resp.StatusCode >= 400 {
		return "", http.StatusUnauthorized, errors.New("github oauth rejected code")
	}

	var tokenResp struct {
		AccessToken string `json:"access_token"`
		Error       string `json:"error"`
		ErrorDesc   string `json:"error_description"`
	}
	if err := json.Unmarshal(body, &tokenResp); err != nil {
		return "", http.StatusBadGateway, errors.New("invalid github oauth response")
	}
	if tokenResp.Error != "" || strings.TrimSpace(tokenResp.AccessToken) == "" {
		return "", http.StatusUnauthorized, errors.New("github oauth token exchange failed")
	}
	return tokenResp.AccessToken, http.StatusOK, nil
}

func (h *OAuthHandler) fetchGitHubUser(ctx context.Context, accessToken string) (GitHubUser, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.cfg.APIBaseURL+"/user", nil)
	if err != nil {
		return GitHubUser{}, http.StatusInternalServerError, errors.New("failed to build github user request")
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "sync-tool-gateway")

	resp, err := h.httpClient.Do(req)
	if err != nil {
		return GitHubUser{}, http.StatusBadGateway, errors.New("github api unreachable")
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return GitHubUser{}, http.StatusBadGateway, errors.New("failed to read github user response")
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return GitHubUser{}, http.StatusUnauthorized, errors.New("github rejected access token")
	}
	if resp.StatusCode >= 500 || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return GitHubUser{}, http.StatusBadGateway, errors.New("github user api error")
	}

	var ghUser GitHubUser
	if err := json.Unmarshal(body, &ghUser); err != nil || ghUser.ID <= 0 || strings.TrimSpace(ghUser.Login) == "" {
		return GitHubUser{}, http.StatusBadGateway, errors.New("invalid github user profile")
	}
	return ghUser, http.StatusOK, nil
}
