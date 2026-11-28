package realtime

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/sync-tool/gateway/internal/auth"
)

const (
	defaultWSWriteTimeout = 5 * time.Second
	defaultWSPingInterval = 30 * time.Second
	defaultWSPongWait     = 90 * time.Second
)

var errClientClosed = errors.New("websocket client closed")

// WSHandler upgrades authenticated HTTP requests to RFC 6455 WebSocket connections.
type WSHandler struct {
	hub            *Hub
	users          auth.UserProfileLookup
	logger         *slog.Logger
	allowedOrigins map[string]struct{}
	pingInterval   time.Duration
	pongWait       time.Duration
}

// NewWSHandler creates a WebSocket HTTP handler backed by hub and user profile lookup.
func NewWSHandler(hub *Hub, users auth.UserProfileLookup, logger *slog.Logger, allowedOriginsCSV ...string) *WSHandler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	allowed := make(map[string]struct{})
	csv := "http://localhost:3000"
	if len(allowedOriginsCSV) > 0 && strings.TrimSpace(allowedOriginsCSV[0]) != "" {
		csv = allowedOriginsCSV[0]
	}
	for _, raw := range strings.Split(csv, ",") {
		norm := strings.TrimRight(strings.TrimSpace(raw), "/")
		if norm != "" {
			allowed[norm] = struct{}{}
		}
	}
	return &WSHandler{
		hub:            hub,
		users:          users,
		logger:         logger,
		allowedOrigins: allowed,
		pingInterval:   defaultWSPingInterval,
		pongWait:       defaultWSPongWait,
	}
}

func (h *WSHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// CSWSH check: if Origin is non-empty and AllowedOrigins is configured, reject mismatches with 403.
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" && len(h.allowedOrigins) > 0 {
		norm := strings.TrimRight(origin, "/")
		if _, ok := h.allowedOrigins[norm]; !ok {
			http.Error(w, "origin not allowed", http.StatusForbidden)
			return
		}
	}

	// Validate RFC 6455 handshake headers before hijacking.
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") ||
		!headerContainsToken(r.Header.Values("Connection"), "upgrade") {
		http.Error(w, "expected websocket upgrade", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(r.Header.Get("Sec-WebSocket-Version")) != "13" {
		w.Header().Set("Sec-WebSocket-Version", "13")
		http.Error(w, "unsupported websocket version", http.StatusUpgradeRequired)
		return
	}
	wsKey := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if wsKey == "" {
		http.Error(w, "missing Sec-WebSocket-Key", http.StatusBadRequest)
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

	rc := http.NewResponseController(w)
	conn, rw, err := rc.Hijack()
	if err != nil {
		http.Error(w, "websocket hijack failed", http.StatusInternalServerError)
		return
	}

	// Clear http.Server.ReadTimeout (30s) inherited prior to Hijack().
	_ = conn.SetReadDeadline(time.Time{})

	accept := computeWebSocketAccept(wsKey)
	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
	if _, err := rw.WriteString(resp); err != nil {
		_ = conn.Close()
		return
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return
	}

	h.ServeConn(r.Context(), conn, rw, wsID, branchID, *user)
}

// ServeConn runs the RFC 6455 WebSocket read/write pumps over an already-upgraded net.Conn.
// Exported so net.Pipe() unit and benchmark tests exercise the exact production loop.
func (h *WSHandler) ServeConn(ctx context.Context, conn net.Conn, rw *bufio.ReadWriter, wsID, branchID string, user auth.UserProfile) {
	if conn == nil || h.hub == nil {
		if conn != nil {
			_ = conn.Close()
		}
		return
	}

	var reader io.Reader = conn
	if rw != nil && rw.Reader != nil {
		reader = rw.Reader
	}

	client := NewClient(wsID, branchID, user, defaultSendQueueSize)
	h.hub.Register(client)

	var (
		writeMu   sync.Mutex
		closeSent bool
	)
	writeFrame := func(opcode byte, payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		if closeSent {
			return errClientClosed
		}
		_ = conn.SetWriteDeadline(time.Now().Add(defaultWSWriteTimeout))
		return writeWSFrame(conn, opcode, payload)
	}
	writeClose := func(code uint16, reason string) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		if closeSent {
			return nil
		}
		closeSent = true
		_ = conn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
		return writeWSCloseFrame(conn, code, reason)
	}

	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		pingTicker := time.NewTicker(h.pingInterval)
		defer pingTicker.Stop()

		for {
			select {
			case <-ctx.Done():
				_ = writeClose(closeNormal, "server shutdown")
				return
			case <-client.Done():
				_ = writeClose(closeNormal, "closing")
				return
			case msg := <-client.SendChan():
				if err := writeFrame(opText, msg); err != nil {
					client.Close()
					return
				}
			case <-pingTicker.C:
				if err := writeFrame(opPing, nil); err != nil {
					client.Close()
					return
				}
			}
		}
	}()

	// Close conn if context or hub disconnects client while readPump is blocked.
	stopMonitor := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			client.Close()
			_ = conn.Close()
		case <-client.Done():
			_ = conn.Close()
		case <-stopMonitor:
		}
	}()

	h.readPump(reader, conn, client, writeFrame, writeClose)

	close(stopMonitor)
	h.hub.Unregister(client)
	client.Close()
	_ = conn.Close()
	<-writeDone
}

func (h *WSHandler) readPump(
	reader io.Reader,
	conn net.Conn,
	client *Client,
	writeFrame func(opcode byte, payload []byte) error,
	writeClose func(code uint16, reason string) error,
) {
	for {
		if h.pongWait > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(h.pongWait))
		} else {
			_ = conn.SetReadDeadline(time.Time{})
		}

		op, payload, err := readWSMessage(reader, true, maxPayloadBytes, func(ctrlOp byte, ctrlPayload []byte) error {
			switch ctrlOp {
			case opPing:
				client.TouchHeartbeat(time.Now().UnixMilli())
				return writeFrame(opPong, ctrlPayload)
			case opPong:
				client.TouchHeartbeat(time.Now().UnixMilli())
				return nil
			case opClose:
				_ = writeClose(closeNormal, "")
				return errClientClosed
			default:
				return errWSProtocolError
			}
		})
		if err != nil {
			switch {
			case errors.Is(err, errClientClosed):
				return
			case errors.Is(err, errWSPayloadTooLarge):
				_ = writeClose(closeMessageTooBig, "payload too large")
				return
			case errors.Is(err, errWSProtocolError):
				_ = writeClose(closeProtocolError, "protocol error")
				return
			default:
				return
			}
		}

		switch op {
		case opClose:
			return
		case opPing, opPong:
			continue
		case opBinary:
			_ = writeClose(closeUnsupportedData, "binary frames not supported")
			return
		case opText:
			var frame InboundWSFrame
			if err := json.Unmarshal(payload, &frame); err != nil {
				h.logger.Warn("ignoring malformed inbound ws JSON", "client_id", client.ID, "err", err)
				continue
			}
			switch frame.Type {
			case EventCursorMove:
				h.hub.HandleCursorMove(client, frame.X, frame.Y, frame.FocusedNodeID)
			case EventPing:
				nowMs := time.Now().UnixMilli()
				client.TouchHeartbeat(nowMs)
				if pongBytes, err := json.Marshal(PongEvent{Type: EventPong, TimestampMs: nowMs}); err == nil {
					client.TrySend(pongBytes)
				}
			default:
				h.logger.Warn("rejected unknown inbound ws frame type", "client_id", client.ID, "type", frame.Type)
			}
		}
	}
}
