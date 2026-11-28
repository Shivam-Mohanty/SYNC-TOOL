package realtime

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sync-tool/gateway/internal/auth"
)

type ssePipeRecorder struct {
	header     http.Header
	code       int
	pw         *io.PipeWriter
	flushedCh  chan struct{}
	mu         sync.Mutex
	wroteHdr   bool
}

func newSSEPipeRecorder() (*ssePipeRecorder, *io.PipeReader) {
	pr, pw := io.Pipe()
	return &ssePipeRecorder{
		header:    make(http.Header),
		pw:        pw,
		flushedCh: make(chan struct{}, 32),
	}, pr
}

func (s *ssePipeRecorder) Header() http.Header {
	return s.header
}

func (s *ssePipeRecorder) WriteHeader(code int) {
	s.mu.Lock()
	if !s.wroteHdr {
		s.code = code
		s.wroteHdr = true
	}
	s.mu.Unlock()
}

func (s *ssePipeRecorder) Write(p []byte) (int, error) {
	s.mu.Lock()
	if !s.wroteHdr {
		s.code = http.StatusOK
		s.wroteHdr = true
	}
	s.mu.Unlock()
	return s.pw.Write(p)
}

func (s *ssePipeRecorder) Flush() {
	select {
	case s.flushedCh <- struct{}{}:
	default:
	}
}

type nonFlusherWriter struct {
	header http.Header
	code   int
}

func (n *nonFlusherWriter) Header() http.Header         { return n.header }
func (n *nonFlusherWriter) Write(p []byte) (int, error) { return len(p), nil }
func (n *nonFlusherWriter) WriteHeader(code int)        { n.code = code }

func readSSEEvent(r *bufio.Reader) (event string, data string, err error) {
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return "", "", err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if event != "" || data != "" {
				return event, data, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			return ":", line, nil
		}
		if strings.HasPrefix(line, "event:") {
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		} else if strings.HasPrefix(line, "data:") {
			data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		}
	}
}

func TestSSEHandler_StreamingEventsKeepaliveAndDisconnect(t *testing.T) {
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

	sseHandler := NewSSEHandler(hub, users, nil)
	sseHandler.keepaliveInterval = 40 * time.Millisecond
	handler := wrapWithAuthContext(wsID, brID, userID, sseHandler)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rec, pr := newSSEPipeRecorder()
	defer pr.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/sse", nil).WithContext(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		handler.ServeHTTP(rec, req)
		_ = rec.pw.Close()
	}()

	// Wait for initial flush (headers written)
	select {
	case <-rec.flushedCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial SSE flush")
	}

	if rec.code != http.StatusOK {
		t.Fatalf("SSE status: want 200, got %d", rec.code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type: want text/event-stream, got %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-cache, no-transform" {
		t.Fatalf("Cache-Control: want no-cache, no-transform, got %q", cc)
	}
	if xab := rec.Header().Get("X-Accel-Buffering"); xab != "no" {
		t.Fatalf("X-Accel-Buffering: want no, got %q", xab)
	}

	reader := bufio.NewReader(pr)

	// 1. PRESENCE_STATE
	ev, data, err := readSSEEvent(reader)
	if err != nil || ev != EventPresenceState {
		t.Fatalf("expected PRESENCE_STATE event, got ev=%q data=%q err=%v", ev, data, err)
	}

	// 2. Broadcast MUTATION_COMMITTED
	mutBytes, _ := json.Marshal(MutationCommittedEvent{
		Type: EventMutationCommitted, WorkspaceID: wsID, BranchID: brID, MutationVersion: 7, NodesWritten: 2, EdgesWritten: 1, TimestampMs: 1700000000000,
	})
	hub.BroadcastRoom(wsID, brID, mutBytes, nil)

	for {
		ev, data, err = readSSEEvent(reader)
		if err != nil {
			t.Fatalf("reading MUTATION_COMMITTED failed: %v", err)
		}
		if ev == ":" {
			continue // skip keepalive if it arrived first
		}
		break
	}
	if ev != EventMutationCommitted || !strings.Contains(data, `"mutation_version":7`) {
		t.Fatalf("expected MUTATION_COMMITTED, got ev=%q data=%q", ev, data)
	}

	// 3. Keepalive comment arrives
	sawKeepalive := false
	for i := 0; i < 5; i++ {
		ev, data, err = readSSEEvent(reader)
		if err != nil {
			t.Fatalf("reading keepalive failed: %v", err)
		}
		if ev == ":" && data == ": keepalive" {
			sawKeepalive = true
			break
		}
	}
	if !sawKeepalive {
		t.Fatal("expected : keepalive SSE comment")
	}

	// 4. Cancel context -> clean unregister
	cancel()
	<-done
	if cnt := hub.RoomClientCount(wsID, brID); cnt != 0 {
		t.Fatalf("expected room count 0 after SSE disconnect, got %d", cnt)
	}
}

func TestSSEHandler_ErrorsAndNonFlusher(t *testing.T) {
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

	// Non-flusher writer -> 500
	h := wrapWithAuthContext(wsID, brID, userID, NewSSEHandler(hub, users, nil))
	nf := &nonFlusherWriter{header: make(http.Header)}
	h.ServeHTTP(nf, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/sse", nil))
	if nf.code != http.StatusInternalServerError {
		t.Fatalf("non-flusher writer: want 500, got %d", nf.code)
	}

	// Missing user -> 401
	hMissing := wrapWithAuthContext(wsID, brID, "44444444-4444-4444-4444-444444444444", NewSSEHandler(hub, users, nil))
	rec := httptest.NewRecorder()
	hMissing.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/workspaces/"+wsID+"/sse", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unknown user: want 401, got %d", rec.Code)
	}
}
