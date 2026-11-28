package realtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/sync-tool/gateway/internal/auth"
)

const defaultSSEKeepaliveInterval = 25 * time.Second

// SSEHandler streams room-scoped presence and mutation events over text/event-stream.
type SSEHandler struct {
	hub               *Hub
	users             auth.UserProfileLookup
	logger            *slog.Logger
	keepaliveInterval time.Duration
}

// NewSSEHandler creates an SSE HTTP handler backed by hub and user profile lookup.
func NewSSEHandler(hub *Hub, users auth.UserProfileLookup, logger *slog.Logger) *SSEHandler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &SSEHandler{
		hub:               hub,
		users:             users,
		logger:            logger,
		keepaliveInterval: defaultSSEKeepaliveInterval,
	}
}

func supportsFlusher(w http.ResponseWriter) bool {
	for w != nil {
		if _, ok := w.(http.Flusher); ok {
			return true
		}
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return false
		}
		w = u.Unwrap()
	}
	return false
}

func (h *SSEHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		http.Error(w, "missing workspace context", http.StatusBadRequest)
		return
	}
	branchID, ok := auth.BranchIDFromContext(r.Context())
	if !ok {
		http.Error(w, "missing branch context", http.StatusBadRequest)
		return
	}
	userID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user context", http.StatusUnauthorized)
		return
	}
	if h.users == nil {
		http.Error(w, "user store not configured", http.StatusServiceUnavailable)
		return
	}

	user, err := h.users.GetUserProfile(r.Context(), userID)
	if err != nil {
		switch {
		case errors.Is(err, auth.ErrDBNotConfigured):
			http.Error(w, "database not configured", http.StatusServiceUnavailable)
		case errors.Is(err, auth.ErrUserNotFound):
			http.Error(w, "user not found", http.StatusUnauthorized)
		default:
			http.Error(w, "failed to load user profile", http.StatusInternalServerError)
		}
		return
	}

	if !supportsFlusher(w) {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return
	}

	client := NewClient(wsID, branchID, *user, defaultSendQueueSize)
	h.hub.Register(client)
	defer h.hub.Unregister(client)

	interval := h.keepaliveInterval
	if interval <= 0 {
		interval = defaultSSEKeepaliveInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-client.Done():
			return
		case msg := <-client.SendChan():
			eventName := extractEventType(msg)
			if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, msg); err != nil {
				return
			}
			if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
				return
			}
		case <-ticker.C:
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
				return
			}
		}
	}
}

func extractEventType(raw []byte) string {
	var envelope struct {
		Type  string `json:"type"`
		Event string `json:"event"`
	}
	if err := json.Unmarshal(raw, &envelope); err == nil {
		if envelope.Type != "" {
			return envelope.Type
		}
		if envelope.Event != "" {
			return envelope.Event
		}
	}
	return "message"
}
