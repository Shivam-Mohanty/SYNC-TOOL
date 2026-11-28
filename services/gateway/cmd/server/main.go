package main

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
	"github.com/sync-tool/gateway/internal/api"
	"github.com/sync-tool/gateway/internal/auth"
	"github.com/sync-tool/gateway/internal/middleware"
	"github.com/sync-tool/gateway/internal/proxy"
	"github.com/sync-tool/gateway/internal/queue"
	"github.com/sync-tool/gateway/internal/realtime"
)

type gatewayRouterConfig struct {
	AllowedOrigins string
	AuthRequired   bool
	Signer         *auth.Signer
	TokenStore     auth.TokenLookup
	RoleStore      auth.WorkspaceRoleLookup
	Invalidator    api.TokenInvalidator
	SessionStore   auth.SessionStore
	UserLookup     auth.UserProfileLookup
	OAuthStore     auth.OAuthUserStore
	WorkspaceStore api.WorkspaceStore
	BYOKStore      api.BYOKStore
	VaultClient    api.VaultDataKeyClient
	BranchResolver api.BranchResolver
	Publisher      queue.QueuePublisher
	RealtimeHub    *realtime.Hub
	ProxyHandler   http.Handler
	WorkerProxy    http.Handler
	OAuthConfig    auth.OAuthConfig
	CookieSecure   bool
	Logger         *slog.Logger
}

func main() {
	// Configure structured logger with sanitization
	sanitizingWriter := &middleware.SanitizingWriter{Target: os.Stdout}
	logger := slog.New(slog.NewJSONHandler(sanitizingWriter, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	port := envOrDefault("PORT", "8080")
	redisURL := envOrDefault("REDIS_URL", "localhost:6379")
	vaultAddr := envOrDefault("VAULT_ADDR", "http://localhost:8200")
	vaultToken := envOrDefault("VAULT_TOKEN", "root")
	frontendURL := envOrDefault("FRONTEND_URL", "http://localhost:3000")
	corsOrigins := envOrDefault("CORS_ALLOWED_ORIGINS", frontendURL)
	workerAPIURL := envOrDefault("WORKER_API_URL", "http://localhost:8000")
	cookieSecure := strings.EqualFold(strings.TrimSpace(os.Getenv("COOKIE_SECURE")), "true")

	// 1. Initialize Redis Publisher
	redisOpts := parseRedisOptions(redisURL, logger)
	rdb := redis.NewClient(redisOpts)
	ctxPing, cancelPing := context.WithTimeout(context.Background(), 2*time.Second)
	if err := rdb.Ping(ctxPing).Err(); err != nil {
		logger.Warn("redis ping failed; publisher running in degraded mode", "err", err)
	} else {
		logger.Info("connected to redis", "addr", redisOpts.Addr)
	}
	cancelPing()
	publisher := queue.NewRedisPublisher(rdb, "queue:transcripts:completed")

	// 2. Initialize WAL & replay any pending events from prior outage
	walPath := envOrDefault("WAL_PATH", "./data/wal/gateway.wal")
	wal, err := proxy.NewLocalWAL(walPath)
	if err != nil {
		logger.Error("failed to initialize WAL fallback", "err", err)
	} else {
		defer wal.Close()
		replayCtx, cancelReplay := context.WithTimeout(context.Background(), 10*time.Second)
		replayed, replayErr := wal.Replay(replayCtx, publisher)
		cancelReplay()
		if replayErr != nil {
			logger.Warn("startup WAL replay finished with errors", "replayed", replayed, "err", replayErr)
		} else if replayed > 0 {
			logger.Info("startup WAL replay completed", "replayed", replayed)
		}
	}

	// 3. Key Resolver & Database setup
	dbURL := os.Getenv("DATABASE_URL")
	var db *sql.DB
	var keyResolver auth.KeyResolver
	if dbURL != "" {
		openedDB, err := sql.Open("pgx", dbURL)
		if err != nil {
			logger.Error("failed to open postgres connection", "err", err)
		} else {
			db = openedDB
			defer db.Close()
			ctxDB, cancelDB := context.WithTimeout(context.Background(), 2*time.Second)
			if pingErr := db.PingContext(ctxDB); pingErr != nil {
				logger.Warn("postgres ping failed; database-backed endpoints may fail until DB is ready", "err", pingErr)
			}
			cancelDB()
			keyResolver = auth.NewVaultDBKeyResolver(db, vaultAddr, vaultToken)
			logger.Info("using Vault+Postgres key resolver")
		}
	}

	authRequired := strings.ToLower(strings.TrimSpace(os.Getenv("AUTH_REQUIRED"))) != "false"
	if err := validateAuthStartup(authRequired, db); err != nil {
		logger.Error("startup auth configuration error", "err", err)
		os.Exit(1)
	}

	var signer *auth.Signer
	if authRequired {
		signer, err = auth.LoadOrCreateSigner(os.Getenv("JWT_ED25519_SEED"), os.Getenv("JWT_KEY_DIR"))
		if err != nil {
			logger.Error("failed to initialize JWT signing key", "err", err)
			os.Exit(1)
		}
		logger.Info("proxy Ed25519 authentication enabled")
	} else {
		logger.Warn("AUTH_REQUIRED=false: /v1/* proxy authentication is DISABLED (dev mode only)")
		if s, sErr := auth.LoadOrCreateSigner(os.Getenv("JWT_ED25519_SEED"), os.Getenv("JWT_KEY_DIR")); sErr == nil {
			signer = s
		}
	}

	dbTokenStore := auth.NewDBTokenStore(db, 60*time.Second)
	dbAuthStore := auth.NewDBAuthStore(db)
	wsStore := api.NewPGWorkspaceStore(db)
	byokStore := api.NewPGBYOKStore(db)
	vaultClient := api.NewHTTPVaultDataKeyClient(vaultAddr, vaultToken, nil)

	if keyResolver == nil {
		logger.Info("using static/env fallback key resolver")
		keyResolver = auth.NewStaticKeyResolver(map[string]string{
			"default:openai":    os.Getenv("OPENAI_API_KEY"),
			"default:gemini":    os.Getenv("GEMINI_API_KEY"),
			"default:anthropic": os.Getenv("ANTHROPIC_API_KEY"),
		})
	}

	// 4. Handlers & Reverse Proxies
	providerRouter := proxy.NewRouter(nil)
	proxyHandler := proxy.NewProxyHandler(proxy.HandlerConfig{
		Router:      providerRouter,
		KeyResolver: keyResolver,
		Publisher:   publisher,
		WAL:         wal,
		Logger:      logger,
	})

	workerProxy, err := api.NewWorkerProxy(workerAPIURL, dbTokenStore, nil)
	if err != nil {
		logger.Error("invalid WORKER_API_URL", "url", workerAPIURL, "err", err)
		os.Exit(1)
	}

	// 4.5 Real-time WebSocket/SSE Hub & Redis Pub/Sub Bridge
	hub := realtime.NewHub(logger)
	pubsubCtx, pubsubCancel := context.WithCancel(context.Background())
	if rdb != nil {
		pubsubBridge := realtime.NewRedisPubSubBridge(rdb, hub, logger)
		hub.SetPresencePublisher(pubsubBridge)
		go pubsubBridge.Run(pubsubCtx)
	}

	// 5. Chi HTTP Routing
	r := buildRouter(gatewayRouterConfig{
		AllowedOrigins: corsOrigins,
		AuthRequired:   authRequired,
		Signer:         signer,
		TokenStore:     dbTokenStore,
		RoleStore:      dbTokenStore,
		Invalidator:    dbTokenStore,
		SessionStore:   dbAuthStore,
		UserLookup:     dbAuthStore,
		OAuthStore:     dbAuthStore,
		WorkspaceStore: wsStore,
		BYOKStore:      byokStore,
		VaultClient:    vaultClient,
		BranchResolver: dbTokenStore,
		Publisher:      publisher,
		RealtimeHub:    hub,
		ProxyHandler:   proxyHandler,
		WorkerProxy:    workerProxy,
		CookieSecure:   cookieSecure,
		Logger:         logger,
		OAuthConfig: auth.OAuthConfig{
			ClientID:     os.Getenv("GITHUB_CLIENT_ID"),
			ClientSecret: os.Getenv("GITHUB_CLIENT_SECRET"),
			RedirectURL:  os.Getenv("GITHUB_REDIRECT_URL"),
			OAuthBaseURL: os.Getenv("GITHUB_OAUTH_BASE_URL"),
			APIBaseURL:   os.Getenv("GITHUB_API_BASE_URL"),
			FrontendURL:  frontendURL,
			CookieSecure: cookieSecure,
			Signer:       signer,
			Store:        dbAuthStore,
			Logger:       logger,
		},
	})

	server := &http.Server{
		Addr:         ":" + port,
		Handler:      r,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 0, // SSE streaming requires unbounded write timeout
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		logger.Info("starting gateway server", "port", port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server error", "err", err)
			os.Exit(1)
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down gateway server...")
	pubsubCancel()
	ctxShutdown, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()

	if err := hub.Shutdown(ctxShutdown); err != nil {
		logger.Warn("realtime hub shutdown timed out", "err", err)
	}
	if err := server.Shutdown(ctxShutdown); err != nil {
		logger.Error("server forced to shutdown", "err", err)
	}

	logger.Info("gateway server exiting")
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func parseRedisOptions(redisURL string, logger *slog.Logger) *redis.Options {
	if strings.Contains(redisURL, "://") {
		opts, err := redis.ParseURL(redisURL)
		if err == nil {
			return opts
		}
		if logger != nil {
			logger.Warn("failed to parse REDIS_URL; falling back to host:port", "err", err)
		}
	}
	return &redis.Options{Addr: redisURL}
}

func buildRouter(cfg gatewayRouterConfig) http.Handler {
	r := chi.NewRouter()
	r.Use(chimw.RequestID)
	r.Use(chimw.RealIP)
	r.Use(chimw.Recoverer)
	r.Use(middleware.LogSanitizerMiddleware)
	r.Use(api.CORSMiddleware(cfg.AllowedOrigins))

	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok","service":"sync-gateway"}`))
	})

	// Auth routes (/auth/*)
	oauthCfg := cfg.OAuthConfig
	if oauthCfg.Signer == nil {
		oauthCfg.Signer = cfg.Signer
	}
	if oauthCfg.Store == nil {
		oauthCfg.Store = cfg.OAuthStore
	}
	if oauthCfg.Logger == nil {
		oauthCfg.Logger = cfg.Logger
	}
	oauthHandler := auth.NewOAuthHandler(oauthCfg)
	sessionHandler := auth.NewSessionHandler(cfg.SessionStore, cfg.CookieSecure)

	r.Get("/auth/github/login", oauthHandler.Login)
	r.Get("/auth/github/callback", oauthHandler.Callback)
	r.Post("/auth/logout", sessionHandler.Logout)
	r.With(auth.RequireSession(cfg.Signer)).Get("/auth/me", sessionHandler.Me)

	// Web REST API routes (/api/workspaces/*)
	wsHandler := api.NewWorkspaceHandler(cfg.WorkspaceStore, cfg.Signer, cfg.Invalidator)
	byokHandler := api.NewBYOKHandler(cfg.BYOKStore, cfg.VaultClient)
	ingestHandler := api.NewIngestHandler(cfg.BranchResolver, cfg.Publisher)
	resolveBranch := auth.ResolveBranch(cfg.RoleStore)

	r.Group(func(ar chi.Router) {
		ar.Use(auth.RequireSession(cfg.Signer))
		ar.Get("/api/workspaces", wsHandler.ListWorkspaces)
		ar.Post("/api/workspaces", wsHandler.CreateWorkspace)

		ar.Route("/api/workspaces/{ws}", func(wr chi.Router) {
			// Viewer+ endpoints
			wr.Group(func(vg chi.Router) {
				vg.Use(auth.RequireWorkspaceRole(cfg.RoleStore, auth.RoleViewer))
				vg.Get("/branches", wsHandler.ListBranches)
				if cfg.WorkerProxy != nil {
					vg.With(resolveBranch).Get("/branches/{branch}/graph", cfg.WorkerProxy.ServeHTTP)
					vg.With(resolveBranch).Get("/branches/{branch}/conflicts", cfg.WorkerProxy.ServeHTTP)
					vg.With(resolveBranch).Post("/branches/{branch}/queen", cfg.WorkerProxy.ServeHTTP)
					vg.With(resolveBranch).Get("/branches/{branch}/blueprint", cfg.WorkerProxy.ServeHTTP)
				}
			})

			// Contributor+ endpoints
			wr.Group(func(cg chi.Router) {
				cg.Use(auth.RequireWorkspaceRole(cfg.RoleStore, auth.RoleContributor))
				cg.Post("/branches", wsHandler.CreateBranch)
				cg.Post("/ingest", ingestHandler.Ingest)
			})

			// Admin-only endpoints
			wr.Group(func(ag chi.Router) {
				ag.Use(auth.RequireWorkspaceRole(cfg.RoleStore, auth.RoleAdmin))
				ag.Get("/tokens", wsHandler.ListTokens)
				ag.Post("/tokens", wsHandler.CreateToken)
				ag.Delete("/tokens/{jti}", wsHandler.RevokeToken)
				ag.Get("/byok", byokHandler.ListKeys)
				ag.Put("/byok", byokHandler.PutKey)
				ag.Delete("/byok/{provider}", byokHandler.DeleteKey)
				if cfg.WorkerProxy != nil {
					ag.With(resolveBranch).Post("/branches/{branch}/conflicts/{conflictId}/approve", cfg.WorkerProxy.ServeHTTP)
					ag.With(resolveBranch).Post("/branches/{branch}/conflicts/{conflictId}/reject", cfg.WorkerProxy.ServeHTTP)
				}
			})
		})
	})

	// Real-time WebSocket / SSE routes (/api/workspaces/{ws}/ws & /sse)
	// Uses RequireSessionWithQuery so ?token=<jwt> works on WS/SSE while REST remains Bearer+Cookie only.
	if cfg.RealtimeHub != nil {
		wsHandler := realtime.NewWSHandler(cfg.RealtimeHub, cfg.UserLookup, cfg.Logger, cfg.AllowedOrigins)
		sseHandler := realtime.NewSSEHandler(cfg.RealtimeHub, cfg.UserLookup, cfg.Logger)
		r.Group(func(rt chi.Router) {
			rt.Use(auth.RequireSessionWithQuery(cfg.Signer))
			rt.With(auth.RequireWorkspaceRole(cfg.RoleStore, auth.RoleViewer), resolveBranch).Get("/api/workspaces/{ws}/ws", wsHandler.ServeHTTP)
			rt.With(auth.RequireWorkspaceRole(cfg.RoleStore, auth.RoleViewer), resolveBranch).Get("/api/workspaces/{ws}/sse", sseHandler.ServeHTTP)
		})
	}

	// LLM Proxy routes (/v1/*)
	if cfg.ProxyHandler != nil {
		registerProxyRoutes(r, cfg.ProxyHandler, cfg.AuthRequired, cfg.Signer, cfg.TokenStore)
	}

	return r
}

func validateAuthStartup(authRequired bool, db *sql.DB) error {
	if authRequired && db == nil {
		return errors.New("DATABASE_URL is required when AUTH_REQUIRED is enabled (set AUTH_REQUIRED=false for unauthenticated dev mode)")
	}
	return nil
}

func registerProxyRoutes(r chi.Router, proxyHandler http.Handler, authRequired bool, signer *auth.Signer, store auth.TokenLookup) {
	r.Group(func(pr chi.Router) {
		if authRequired {
			pr.Use(auth.ProxyAuth(signer, store, auth.RoleContributor))
		}
		pr.Handle("/v1/*", proxyHandler)
		pr.Handle("/v1/chat/completions", proxyHandler)
		pr.Handle("/v1/messages", proxyHandler)
	})
}
