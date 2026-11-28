package api

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/sync-tool/gateway/internal/auth"
)

type WorkerProxy struct {
	target         *url.URL
	branchResolver BranchResolver
	transport      http.RoundTripper
}

func NewWorkerProxy(workerBaseURL string, branchResolver BranchResolver, transport http.RoundTripper) (*WorkerProxy, error) {
	if strings.TrimSpace(workerBaseURL) == "" {
		workerBaseURL = "http://localhost:8000"
	}
	u, err := url.Parse(strings.TrimRight(strings.TrimSpace(workerBaseURL), "/"))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid worker base url %q", workerBaseURL)
	}
	if transport == nil {
		transport = http.DefaultTransport
	}
	return &WorkerProxy{
		target:         u,
		branchResolver: branchResolver,
		transport:      transport,
	}, nil
}

func joinURLPaths(basePath, relPath string) string {
	b := strings.TrimRight(basePath, "/")
	r := "/" + strings.TrimLeft(relPath, "/")
	if b == "" {
		return r
	}
	return b + r
}

func extractBranchAndSuffix(reqPath string) (string, string, bool) {
	trimmed := strings.TrimPrefix(reqPath, "/")
	parts := strings.SplitN(trimmed, "/", 5)
	// Expected prefix: api / workspaces / {ws} / branches / {branch...}/{suffix}
	if len(parts) < 5 || parts[0] != "api" || parts[1] != "workspaces" || parts[2] == "" || parts[3] != "branches" || parts[4] == "" {
		return "", "", false
	}
	segs := strings.Split(parts[4], "/")
	// Match 3-segment conflict actions: conflicts/{conflictId}/approve|reject
	if len(segs) >= 4 && segs[len(segs)-3] == "conflicts" && segs[len(segs)-2] != "" {
		action := segs[len(segs)-1]
		if action == "approve" || action == "reject" {
			branchPart := strings.Join(segs[:len(segs)-3], "/")
			if branchPart != "" {
				return branchPart, strings.Join(segs[len(segs)-3:], "/"), true
			}
		}
	}
	// Match 1-segment worker actions: graph, conflicts, queen, blueprint
	if len(segs) >= 2 {
		last := segs[len(segs)-1]
		switch last {
		case "graph", "conflicts", "queen", "blueprint":
			branchPart := strings.Join(segs[:len(segs)-1], "/")
			if branchPart != "" {
				return branchPart, last, true
			}
		}
	}
	return "", "", false
}

func extractBranchSuffix(reqPath string) (string, bool) {
	_, suffix, ok := extractBranchAndSuffix(reqPath)
	return suffix, ok
}

func (p *WorkerProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	actorID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "missing authenticated user")
		return
	}
	role, ok := auth.UserRoleFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusForbidden, "missing workspace role")
		return
	}

	pathBranch, suffix, ok := extractBranchAndSuffix(r.URL.Path)
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid worker proxy route")
		return
	}

	branchID, ok := auth.BranchIDFromContext(r.Context())
	if !ok {
		if p.branchResolver == nil {
			writeError(w, http.StatusServiceUnavailable, "branch resolver not configured")
			return
		}
		rawBranchParam := chi.URLParam(r, "branch")
		if rawBranchParam == "" {
			rawBranchParam = pathBranch
		}
		var branchParam string
		if rawBranchParam == "" {
			branchParam = "main"
		} else {
			unescaped, err := url.PathUnescape(rawBranchParam)
			if err != nil {
				writeError(w, http.StatusBadRequest, "invalid branch name")
				return
			}
			branchParam = strings.TrimSpace(unescaped)
			if branchParam == "" {
				writeError(w, http.StatusBadRequest, "invalid branch name")
				return
			}
		}
		var err error
		branchID, err = p.branchResolver.ResolveBranchID(r.Context(), wsID, branchParam)
		if err != nil {
			if errors.Is(err, auth.ErrBranchNotFound) {
				writeError(w, http.StatusNotFound, "branch not found")
				return
			}
			if errors.Is(err, auth.ErrDBNotConfigured) {
				writeError(w, http.StatusServiceUnavailable, "database not configured")
				return
			}
			writeError(w, http.StatusInternalServerError, "failed to resolve branch")
			return
		}
	}

	conflictID := strings.TrimSpace(chi.URLParam(r, "conflictId"))
	if conflictID == "" && strings.HasPrefix(suffix, "conflicts/") {
		if segs := strings.Split(suffix, "/"); len(segs) == 3 {
			conflictID = segs[1]
		}
	}
	if conflictID != "" {
		if _, err := uuid.Parse(conflictID); err != nil {
			writeError(w, http.StatusBadRequest, "invalid conflict id")
			return
		}
	}

	upstreamPath := fmt.Sprintf("/internal/workspaces/%s/branches/%s/%s", wsID, branchID, suffix)

	rp := &httputil.ReverseProxy{
		Transport: p.transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(p.target)
			pr.Out.URL.Path = joinURLPaths(p.target.Path, upstreamPath)
			pr.Out.URL.RawPath = ""
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery

			// Strip untrusted client auth, cookie, and X-* headers before setting verified headers.
			pr.Out.Header.Del("Authorization")
			pr.Out.Header.Del("Cookie")
			for k := range pr.Out.Header {
				if strings.HasPrefix(strings.ToLower(k), "x-") {
					pr.Out.Header.Del(k)
				}
			}

			pr.Out.Header.Set("X-Workspace-Id", wsID)
			pr.Out.Header.Set("X-Actor-Id", actorID)
			pr.Out.Header.Set("X-Branch-Id", branchID)
			pr.Out.Header.Set("X-User-Role", string(role))
		},
		ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, _ error) {
			writeError(rw, http.StatusBadGateway, "worker unavailable")
		},
	}

	rp.ServeHTTP(w, r)
}
