package realtime

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sync-tool/gateway/internal/auth"
)

type stubUserLookup struct {
	users map[string]auth.UserProfile
	err   error
}

func (s *stubUserLookup) GetUserProfile(_ context.Context, userID string) (*auth.UserProfile, error) {
	if s.err != nil {
		return nil, s.err
	}
	u, ok := s.users[userID]
	if !ok {
		return nil, auth.ErrUserNotFound
	}
	cp := u
	return &cp, nil
}

type hijackableRecorder struct {
	*httptest.ResponseRecorder
	conn net.Conn
	rw   *bufio.ReadWriter
}

func newHijackableRecorder(conn net.Conn) *hijackableRecorder {
	return &hijackableRecorder{
		ResponseRecorder: httptest.NewRecorder(),
		conn:             conn,
		rw:               bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn)),
	}
}

func (h *hijackableRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return h.conn, h.rw, nil
}

func writeClientMaskedFrame(w io.Writer, opcode byte, payload []byte) error {
	mask := [4]byte{0x12, 0x34, 0x56, 0x78}
	frame := buildWSFrame(opcode, payload, &mask)
	_, err := w.Write(frame)
	return err
}

func writeClientRawHeaderFrame(w io.Writer, fin bool, opcode byte, masked bool, payload []byte) error {
	n := len(payload)
	buf := make([]byte, 0, 14+n)
	b0 := opcode & 0x0F
	if fin {
		b0 |= 0x80
	}
	buf = append(buf, b0)
	var maskBit byte
	if masked {
		maskBit = 0x80
	}
	switch {
	case n <= 125:
		buf = append(buf, maskBit|byte(n))
	case n <= 65535:
		buf = append(buf, maskBit|126, byte(n>>8), byte(n))
	default:
		buf = append(buf, maskBit|127, 0, 0, 0, 0, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
	if masked {
		mask := [4]byte{0xAA, 0xBB, 0xCC, 0xDD}
		buf = append(buf, mask[:]...)
		for i, b := range payload {
			buf = append(buf, b^mask[i%4])
		}
	} else {
		buf = append(buf, payload...)
	}
	_, err := w.Write(buf)
	return err
}

func makeWSRequest(ctx context.Context, wsID, branchID, userID, origin string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws", nil).WithContext(ctx)
	claims := &auth.Claims{Sub: userID, Typ: "session", JTI: "jti-" + userID}
	reqCtx := auth.WithClaims(req.Context(), claims)
	reqCtx = withWSAndBranchContext(reqCtx, wsID, branchID)
	req = req.WithContext(reqCtx)
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "keep-alive, Upgrade")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	return req
}

// withWSAndBranchContext invokes auth.RequireWorkspaceRole and auth.ResolveBranch in unit tests
// without duplicating unexported context keys.
func withWSAndBranchContext(ctx context.Context, wsID, branchID string) context.Context {
	return ctx
}

type wsContextRoleStore struct {
	role     auth.Role
	branchID string
}

func (s *wsContextRoleStore) GetWorkspaceRole(_ context.Context, _, _ string) (auth.Role, bool, error) {
	return s.role, true, nil
}

func (s *wsContextRoleStore) ResolveBranchID(_ context.Context, _, _ string) (string, error) {
	return s.branchID, nil
}

func wrapWithAuthContext(wsID, branchID, userID string, next http.Handler) http.Handler {
	store := &wsContextRoleStore{role: auth.RoleViewer, branchID: branchID}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(auth.WithClaims(r.Context(), &auth.Claims{Sub: userID, Typ: "session", JTI: "j1"}))
		r.Header.Set("X-Workspace-Id", wsID)
		r.Header.Set("X-Branch-Id", branchID)
		auth.RequireWorkspaceRole(store, auth.RoleViewer)(auth.ResolveBranch(store)(next)).ServeHTTP(w, r)
	})
}

func TestWSHandler_HandshakeValidationAndCSWSH(t *testing.T) {
	hub := NewHub(nil)
	defer hub.Close()

	wsID := "11111111-1111-1111-1111-111111111111"
	brID := "22222222-2222-2222-2222-222222222222"
	userID := "33333333-3333-3333-3333-333333333333"
	users := &stubUserLookup{
		users: map[string]auth.UserProfile{
			userID: testUser(userID, "alice"),
		},
	}

	h := wrapWithAuthContext(wsID, brID, userID, NewWSHandler(hub, users, nil, "http://localhost:3000"))

	// 1. Disallowed Origin -> 403
	req := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws", nil)
	req.Header.Set("Origin", "https://evil.example.com")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("disallowed Origin: want 403, got %d", rec.Code)
	}

	// 2. Wrong method -> 405
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/ws", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST method: want 405, got %d", rec.Code)
	}

	// 3. Missing Upgrade -> 400
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("missing Upgrade: want 400, got %d", rec.Code)
	}

	// 4. Unsupported Sec-WebSocket-Version -> 426
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws", nil)
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-WebSocket-Version", "12")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUpgradeRequired {
		t.Fatalf("bad WS version: want 426, got %d", rec.Code)
	}

	// 5. Missing user in DB -> 401
	hMissing := wrapWithAuthContext(wsID, brID, "44444444-4444-4444-4444-444444444444", NewWSHandler(hub, users, nil, "http://localhost:3000"))
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws", nil)
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	rec = httptest.NewRecorder()
	hMissing.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unknown user: want 401, got %d", rec.Code)
	}

	// 6. Default empty allowedOriginsCSV still enforces localhost:3000 CSWSH protection
	hDefault := wrapWithAuthContext(wsID, brID, userID, NewWSHandler(hub, users, nil))
	req = httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws", nil)
	req.Header.Set("Origin", "https://evil.example.com")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	rec = httptest.NewRecorder()
	hDefault.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("default allowedOrigins disallowed Origin: want 403, got %d", rec.Code)
	}
}

func TestWSHandler_FullRFC6455LifecycleAndIdentityEnforcement(t *testing.T) {
	hub := NewHub(nil)
	defer hub.Close()

	wsID := "11111111-1111-1111-1111-111111111111"
	brID := "22222222-2222-2222-2222-222222222222"
	aliceID := "33333333-3333-3333-3333-333333333333"
	bobID := "44444444-4444-4444-4444-444444444444"

	users := &stubUserLookup{
		users: map[string]auth.UserProfile{
			aliceID: {ID: aliceID, GitHubID: 1, Login: "alice", Name: "Alice", AvatarURL: "https://a.png"},
			bobID:   {ID: bobID, GitHubID: 2, Login: "bob", Name: "Bob", AvatarURL: "https://b.png"},
		},
	}

	wsHandler := NewWSHandler(hub, users, nil, "http://localhost:3000")
	handler := wrapWithAuthContext(wsID, brID, aliceID, wsHandler)

	// Connect Alice via HTTP hijack + net.Pipe()
	serverAlice, clientAlice := net.Pipe()
	defer clientAlice.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/ws", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "keep-alive, Upgrade")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")

	rec := newHijackableRecorder(serverAlice)
	aliceDone := make(chan struct{})
	go func() {
		defer close(aliceDone)
		handler.ServeHTTP(rec, req)
	}()

	// Read HTTP 101 Switching Protocols response and verify RFC 6455 Sec-WebSocket-Accept
	aliceReader := bufio.NewReader(clientAlice)
	httpResp, err := http.ReadResponse(aliceReader, req)
	if err != nil {
		t.Fatalf("failed reading 101 response: %v", err)
	}
	if httpResp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("expected 101, got %d", httpResp.StatusCode)
	}
	wantAccept := "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" // RFC 6455 §1.3 example accept for dGhlIHNhbXBsZSBub25jZQ==
	if got := httpResp.Header.Get("Sec-WebSocket-Accept"); got != wantAccept {
		t.Fatalf("Sec-WebSocket-Accept: want %q, got %q", wantAccept, got)
	}

	// Read Alice's PRESENCE_STATE
	op, payload, err := readWSMessage(aliceReader, false, maxPayloadBytes, nil)
	if err != nil || op != opText {
		t.Fatalf("reading PRESENCE_STATE failed: op=%d err=%v", op, err)
	}
	var stateEv PresenceStateEvent
	if err := json.Unmarshal(payload, &stateEv); err != nil || stateEv.Type != EventPresenceState {
		t.Fatalf("expected PRESENCE_STATE, got %s (err=%v)", payload, err)
	}

	// Connect Bob via ServeConn over net.Pipe()
	serverBob, clientBob := net.Pipe()
	defer clientBob.Close()
	bobCtx, bobCancel := context.WithCancel(context.Background())
	defer bobCancel()
	go wsHandler.ServeConn(bobCtx, serverBob, nil, wsID, brID, users.users[bobID])

	bobReader := bufio.NewReader(clientBob)
	// Bob receives PRESENCE_STATE; Alice receives PRESENCE_JOIN for Bob
	_, _, err = readWSMessage(bobReader, false, maxPayloadBytes, nil)
	if err != nil {
		t.Fatalf("bob PRESENCE_STATE failed: %v", err)
	}
	_, aliceRecvJoin, err := readWSMessage(aliceReader, false, maxPayloadBytes, nil)
	if err != nil {
		t.Fatalf("alice PRESENCE_JOIN failed: %v", err)
	}
	var joinEv PresenceEvent
	_ = json.Unmarshal(aliceRecvJoin, &joinEv)
	if joinEv.Type != EventPresenceJoin || joinEv.UserID != bobID {
		t.Fatalf("expected Bob PRESENCE_JOIN, got %+v", joinEv)
	}

	// Alice sends CURSOR_MOVE with SPOOFED user_id/login/workspace_id -> server must stamp Alice's verified identity!
	spoofedPayload := []byte(`{"type":"CURSOR_MOVE","user_id":"spoofed-evil","login":"evil","workspace_id":"other-ws","branch_id":"other-br","timestamp_ms":1,"x":123.5,"y":456.25,"focused_node_id":"node-99"}`)
	if err := writeClientMaskedFrame(clientAlice, opText, spoofedPayload); err != nil {
		t.Fatal(err)
	}

	_, bobCursorRaw, err := readWSMessage(bobReader, false, maxPayloadBytes, nil)
	if err != nil {
		t.Fatalf("bob CURSOR_MOVE read failed: %v", err)
	}
	var cursorEv PresenceEvent
	if err := json.Unmarshal(bobCursorRaw, &cursorEv); err != nil {
		t.Fatal(err)
	}
	if cursorEv.Type != EventCursorMove ||
		cursorEv.UserID != aliceID ||
		cursorEv.Login != "alice" ||
		cursorEv.WorkspaceID != wsID ||
		cursorEv.BranchID != brID ||
		cursorEv.X != 123.5 ||
		cursorEv.Y != 456.25 ||
		cursorEv.FocusedNodeID != "node-99" ||
		cursorEv.TimestampMs <= 1 {
		t.Fatalf("server failed to enforce verified identity/timestamps: %+v", cursorEv)
	}

	// Alice sends unknown/spoofed MUTATION_COMMITTED inbound frame -> MUST be rejected (Bob receives nothing)
	if err := writeClientMaskedFrame(clientAlice, opText, []byte(`{"type":"MUTATION_COMMITTED","mutation_version":999}`)); err != nil {
		t.Fatal(err)
	}

	// Alice sends fragmented JSON PING across continuation frames -> Alice receives JSON PONG
	if err := writeClientRawHeaderFrame(clientAlice, false, opText, true, []byte(`{"type":`)); err != nil {
		t.Fatal(err)
	}
	if err := writeClientRawHeaderFrame(clientAlice, true, opContinuation, true, []byte(`"PING"}`)); err != nil {
		t.Fatal(err)
	}
	_, alicePongRaw, err := readWSMessage(aliceReader, false, maxPayloadBytes, nil)
	if err != nil {
		t.Fatalf("reading JSON PONG failed: %v", err)
	}
	var pongEv PongEvent
	if err := json.Unmarshal(alicePongRaw, &pongEv); err != nil || pongEv.Type != EventPong || pongEv.TimestampMs == 0 {
		t.Fatalf("expected PONG, got %s (err=%v)", alicePongRaw, err)
	}

	// Verify Bob never received the spoofed MUTATION_COMMITTED
	_ = clientBob.SetReadDeadline(time.Now().Add(40 * time.Millisecond))
	if _, extra, err := readWSMessage(bobReader, false, maxPayloadBytes, nil); err == nil {
		t.Fatalf("bob unexpectedly received rejected inbound frame: %s", extra)
	}
	_ = clientBob.SetReadDeadline(time.Time{})

	// Alice sends WS control Ping (0x9) -> receives WS Pong (0xA) echoing payload
	if err := writeClientMaskedFrame(clientAlice, opPing, []byte("hb")); err != nil {
		t.Fatal(err)
	}
	op, pongPayload, err := readWSMessage(aliceReader, false, maxPayloadBytes, nil)
	if err != nil || op != opPong || string(pongPayload) != "hb" {
		t.Fatalf("expected WS Pong 'hb', got op=%d payload=%q err=%v", op, pongPayload, err)
	}

	// Alice sends WS Close (0x8) -> receives Close back and Bob receives PRESENCE_LEAVE
	if err := writeClientMaskedFrame(clientAlice, opClose, []byte{0x03, 0xe8}); err != nil {
		t.Fatal(err)
	}
	op, _, err = readWSMessage(aliceReader, false, maxPayloadBytes, nil)
	if err != nil || op != opClose {
		t.Fatalf("expected WS Close reply, got op=%d err=%v", op, err)
	}

	_, bobLeaveRaw, err := readWSMessage(bobReader, false, maxPayloadBytes, nil)
	if err != nil {
		t.Fatalf("expected Bob PRESENCE_LEAVE, got %v", err)
	}
	var leaveEv PresenceEvent
	_ = json.Unmarshal(bobLeaveRaw, &leaveEv)
	if leaveEv.Type != EventPresenceLeave || leaveEv.UserID != aliceID {
		t.Fatalf("expected PRESENCE_LEAVE for Alice, got %+v", leaveEv)
	}

	<-aliceDone
}

func TestWSHandler_RejectsUnmaskedAndOversizedFrames(t *testing.T) {
	hub := NewHub(nil)
	defer hub.Close()
	wsHandler := NewWSHandler(hub, nil, nil)
	user := testUser("u-1", "alice")

	// 1. Unmasked frame -> Close 1002
	s1, c1 := net.Pipe()
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		wsHandler.ServeConn(context.Background(), s1, nil, "ws-1", "br-1", user)
	}()
	r1 := bufio.NewReader(c1)
	_, _, _ = readWSMessage(r1, false, maxPayloadBytes, nil) // PRESENCE_STATE
	go func() {
		_ = writeClientRawHeaderFrame(c1, true, opText, false, []byte(`{"type":"PING"}`))
	}()
	op, payload, err := readWSMessage(r1, false, maxPayloadBytes, nil)
	if err != nil || op != opClose || len(payload) < 2 || binary.BigEndian.Uint16(payload[:2]) != closeProtocolError {
		t.Fatalf("expected Close 1002 for unmasked frame, got op=%d payload=%v err=%v", op, payload, err)
	}
	_ = c1.Close()
	<-done1

	// 2. Oversized payload (>64KB) -> Close 1009
	s2, c2 := net.Pipe()
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		wsHandler.ServeConn(context.Background(), s2, nil, "ws-1", "br-1", user)
	}()
	r2 := bufio.NewReader(c2)
	_, _, _ = readWSMessage(r2, false, maxPayloadBytes, nil) // PRESENCE_STATE
	oversized := make([]byte, maxPayloadBytes+1)
	go func() {
		_ = writeClientRawHeaderFrame(c2, true, opText, true, oversized)
	}()
	op, payload, err = readWSMessage(r2, false, maxPayloadBytes, nil)
	if err != nil || op != opClose || len(payload) < 2 || binary.BigEndian.Uint16(payload[:2]) != closeMessageTooBig {
		t.Fatalf("expected Close 1009 for oversized frame, got op=%d payload=%v err=%v", op, payload, err)
	}
	_ = c2.Close()
	<-done2
	_ = strings.TrimSpace("")
}

func TestWSHandler_SingleCloseFrameOnInvalidOrOversizedFrames(t *testing.T) {
	hub := NewHub(nil)
	defer hub.Close()
	wsHandler := NewWSHandler(hub, nil, nil)
	user := testUser("u-1", "alice")

	cases := []struct {
		name     string
		wantCode uint16
		sendFn   func(c net.Conn)
	}{
		{
			name:     "unmasked_frame_1002",
			wantCode: closeProtocolError,
			sendFn: func(c net.Conn) {
				_ = writeClientRawHeaderFrame(c, true, opText, false, []byte(`{"type":"PING"}`))
			},
		},
		{
			name:     "oversized_frame_1009",
			wantCode: closeMessageTooBig,
			sendFn: func(c net.Conn) {
				_ = writeClientRawHeaderFrame(c, true, opText, true, make([]byte, maxPayloadBytes+1))
			},
		},
		{
			name:     "binary_frame_1003",
			wantCode: closeUnsupportedData,
			sendFn: func(c net.Conn) {
				_ = writeClientMaskedFrame(c, opBinary, []byte{0x01, 0x02, 0x03})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for iter := 0; iter < 15; iter++ {
				sConn, cConn := net.Pipe()
				serveDone := make(chan struct{})
				go func() {
					defer close(serveDone)
					wsHandler.ServeConn(context.Background(), sConn, nil, "ws-1", "br-1", user)
				}()

				r := bufio.NewReader(cConn)
				// Drain initial PRESENCE_STATE
				if _, _, err := readWSMessage(r, false, maxPayloadBytes, nil); err != nil {
					_ = cConn.Close()
					t.Fatalf("iter %d: failed reading PRESENCE_STATE: %v", iter, err)
				}

				go tc.sendFn(cConn)

				var closeCodes []uint16
				_ = cConn.SetReadDeadline(time.Now().Add(2 * time.Second))
				for {
					op, payload, err := readWSMessage(r, false, maxPayloadBytes, nil)
					if err != nil {
						break
					}
					if op == opClose {
						var code uint16
						if len(payload) >= 2 {
							code = binary.BigEndian.Uint16(payload[:2])
						}
						closeCodes = append(closeCodes, code)
					}
				}
				_ = cConn.Close()
				<-serveDone

				if len(closeCodes) != 1 || closeCodes[0] != tc.wantCode {
					t.Fatalf("iter %d: expected exactly one Close frame [%d], got %v", iter, tc.wantCode, closeCodes)
				}
			}
		})
	}
}
