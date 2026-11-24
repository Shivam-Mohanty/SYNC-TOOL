package proxy_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sync-tool/gateway/internal/auth"
	"github.com/sync-tool/gateway/internal/proxy"
	"github.com/sync-tool/gateway/internal/queue"
)

type MockPublisher struct {
	mu        sync.Mutex
	enqueued  []*queue.StreamEvent
	failTimes int
}

func (m *MockPublisher) PublishEvent(ctx context.Context, event *queue.StreamEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failTimes > 0 {
		m.failTimes--
		return fmt.Errorf("simulated redis failure")
	}
	m.enqueued = append(m.enqueued, event)
	return nil
}

func (m *MockPublisher) EnqueueWithRetry(ctx context.Context, event *queue.StreamEvent, maxRetries int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failTimes > 0 {
		m.failTimes--
		return fmt.Errorf("simulated redis retry failure")
	}
	m.enqueued = append(m.enqueued, event)
	return nil
}

type MockWAL struct {
	mu      sync.Mutex
	records map[string][]byte
}

func (m *MockWAL) Write(key string, payload []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.records == nil {
		m.records = make(map[string][]byte)
	}
	m.records[key] = payload
	return nil
}

func (m *MockWAL) Close() error { return nil }

func setupTestProxy(t *testing.T, upstreamHandler http.HandlerFunc) (*httptest.Server, *proxy.ProxyHandler, *MockPublisher, *MockWAL) {
	upstreamSrv := httptest.NewServer(upstreamHandler)

	customProviders := map[string]proxy.ProviderConfig{
		"test-openai": {
			BaseURL: upstreamSrv.URL,
			FinishDetector: func(chunk []byte) bool {
				return bytes.Contains(chunk, []byte("data: [DONE]"))
			},
		},
	}

	router := proxy.NewRouter(customProviders)
	keyResolver := auth.NewStaticKeyResolver(map[string]string{
		"ws-1:test-openai": "sk-test-key-12345",
	})
	publisher := &MockPublisher{}
	wal := &MockWAL{}

	handler := proxy.NewProxyHandler(proxy.HandlerConfig{
		Router:      router,
		KeyResolver: keyResolver,
		Publisher:   publisher,
		WAL:         wal,
		HTTPClient:  upstreamSrv.Client(),
	})

	return upstreamSrv, handler, publisher, wal
}

func TestProxyCleanStreamEnqueues(t *testing.T) {
	upstreamSrv, handler, publisher, _ := setupTestProxy(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"Hello \"}}]}\n\n"))
		flusher.Flush()
		time.Sleep(10 * time.Millisecond)

		w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"World\"}}]}\n\n"))
		flusher.Flush()
		time.Sleep(10 * time.Millisecond)

		w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	})
	defer upstreamSrv.Close()

	reqBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"Hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(reqBody))
	req.Header.Set("X-Workspace-Id", "ws-1")
	req.Header.Set("X-Provider", "test-openai")
	req.Header.Set("X-Branch-Id", "main")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec.Code)
	}

	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	if len(publisher.enqueued) != 1 {
		t.Fatalf("expected 1 event enqueued, got %d", len(publisher.enqueued))
	}

	event := publisher.enqueued[0]
	if event.WorkspaceID != "ws-1" || event.BranchID != "main" {
		t.Errorf("unexpected event workspace/branch: %+v", event)
	}
	if len(event.Turns) < 2 {
		t.Errorf("expected at least 2 turns (user + assistant), got %d", len(event.Turns))
	}
}

func TestProxyIncompleteStreamDoesNotEnqueue(t *testing.T) {
	// Upstream closes stream unexpectedly without sending "data: [DONE]"
	upstreamSrv, handler, publisher, _ := setupTestProxy(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"Half sentence...\"}}]}\n\n"))
		// Premature EOF without [DONE]
	})
	defer upstreamSrv.Close()

	reqBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"Hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(reqBody))
	req.Header.Set("X-Workspace-Id", "ws-1")
	req.Header.Set("X-Provider", "test-openai")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	if len(publisher.enqueued) != 0 {
		t.Fatalf("expected 0 events enqueued on unclean termination, got %d", len(publisher.enqueued))
	}
}

func TestProxyClientDisconnectDiscardsBuffer(t *testing.T) {
	upstreamSrv, handler, publisher, _ := setupTestProxy(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		w.Write([]byte("data: chunk 1\n\n"))
		flusher.Flush()

		// Wait to allow client to cancel
		time.Sleep(100 * time.Millisecond)

		w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	})
	defer upstreamSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	reqBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"Hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(reqBody)).WithContext(ctx)
	req.Header.Set("X-Workspace-Id", "ws-1")
	req.Header.Set("X-Provider", "test-openai")

	// Cancel context immediately
	cancel()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	if len(publisher.enqueued) != 0 {
		t.Fatalf("expected 0 events enqueued on client disconnect, got %d", len(publisher.enqueued))
	}
}

func TestProxyFallbackToWALOnQueueFailure(t *testing.T) {
	upstreamSrv, handler, publisher, wal := setupTestProxy(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"OK\"}}]}\n\n"))
		flusher.Flush()
		w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	})
	defer upstreamSrv.Close()

	// Simulate redis failure
	publisher.failTimes = 10

	reqBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"Hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(reqBody))
	req.Header.Set("X-Workspace-Id", "ws-1")
	req.Header.Set("X-Provider", "test-openai")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	wal.mu.Lock()
	defer wal.mu.Unlock()
	if len(wal.records) != 1 {
		t.Fatalf("expected 1 record persisted to WAL on queue failure, got %d", len(wal.records))
	}
}

func TestProxySplitFinishMarkerAcrossChunks(t *testing.T) {
	upstreamSrv, handler, publisher, _ := setupTestProxy(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"Chunked\"}}]}\n\n"))
		flusher.Flush()
		time.Sleep(5 * time.Millisecond)

		// Split "data: [DONE]" across two separate flushes/reads
		w.Write([]byte("data: [DO"))
		flusher.Flush()
		time.Sleep(5 * time.Millisecond)

		w.Write([]byte("NE]\n\n"))
		flusher.Flush()
	})
	defer upstreamSrv.Close()

	reqBody := `{"model":"gpt-4o","messages":[{"role":"user","content":"Hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(reqBody))
	req.Header.Set("X-Workspace-Id", "ws-1")
	req.Header.Set("X-Provider", "test-openai")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	if len(publisher.enqueued) != 1 {
		t.Fatalf("expected 1 event enqueued when finish token splits across reads, got %d", len(publisher.enqueued))
	}
}

func TestProxyParsesGeminiAndAnthropicPayloads(t *testing.T) {
	upstreamSrv, handler, publisher, _ := setupTestProxy(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	})
	defer upstreamSrv.Close()

	// Gemini contents[] format
	geminiReq := httptest.NewRequest(http.MethodPost, "/v1/models/gemini-2.0-flash:streamGenerateContent",
		bytes.NewBufferString(`{"contents":[{"role":"user","parts":[{"text":"Use Redis Streams"}]}]}`))
	geminiReq.Header.Set("X-Workspace-Id", "ws-1")
	geminiReq.Header.Set("X-Provider", "test-openai")
	handler.ServeHTTP(httptest.NewRecorder(), geminiReq)

	// Anthropic content-block array format
	anthropicReq := httptest.NewRequest(http.MethodPost, "/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4","messages":[{"role":"user","content":[{"type":"text","text":"Use Ed25519 JWTs"}]}]}`))
	anthropicReq.Header.Set("X-Workspace-Id", "ws-1")
	anthropicReq.Header.Set("X-Provider", "test-openai")
	handler.ServeHTTP(httptest.NewRecorder(), anthropicReq)

	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	if len(publisher.enqueued) != 2 {
		t.Fatalf("expected 2 events enqueued, got %d", len(publisher.enqueued))
	}
	if publisher.enqueued[0].Turns[0].Content != "Use Redis Streams" {
		t.Fatalf("unexpected Gemini turn: %+v", publisher.enqueued[0].Turns)
	}
	if publisher.enqueued[1].Turns[0].Content != "Use Ed25519 JWTs" {
		t.Fatalf("unexpected Anthropic turn: %+v", publisher.enqueued[1].Turns)
	}
	if publisher.enqueued[0].ActorID != "00000000-0000-0000-0000-000000000000" {
		t.Fatalf("expected zero UUID default actor_id, got %q", publisher.enqueued[0].ActorID)
	}
}

func TestLocalWALReplay(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "gateway.wal")
	wal, err := proxy.NewLocalWAL(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()

	ev1 := `{"idempotency_key":"k1","workspace_id":"ws-1","branch_id":"main","transcript_id":"t1","actor_id":"00000000-0000-0000-0000-000000000000","provider":"openai","model":"gpt-4o","turns":[],"usage":{},"completed_at_ms":1}`
	ev2 := `{"idempotency_key":"k2","workspace_id":"ws-1","branch_id":"main","transcript_id":"t2","actor_id":"00000000-0000-0000-0000-000000000000","provider":"openai","model":"gpt-4o","turns":[],"usage":{},"completed_at_ms":2}`
	if err := wal.Write("k1", []byte(ev1)); err != nil {
		t.Fatal(err)
	}
	if err := wal.Write("k2", []byte(ev2)); err != nil {
		t.Fatal(err)
	}

	// First record fails, second succeeds -> 1 replayed, 1 retained
	pub := &MockPublisher{failTimes: 1}
	replayed, replayErr := wal.Replay(context.Background(), pub)
	if replayErr == nil {
		t.Fatal("expected partial replay error")
	}
	if replayed != 1 || len(pub.enqueued) != 1 || pub.enqueued[0].IdempotencyKey != "k2" {
		t.Fatalf("unexpected first replay state: replayed=%d enqueued=%+v", replayed, pub.enqueued)
	}

	// Retry remaining record -> succeeds cleanly and empties WAL
	replayed2, replayErr2 := wal.Replay(context.Background(), pub)
	if replayErr2 != nil {
		t.Fatalf("unexpected second replay error: %v", replayErr2)
	}
	if replayed2 != 1 || len(pub.enqueued) != 2 {
		t.Fatalf("expected remaining record replayed, got replayed2=%d total=%d", replayed2, len(pub.enqueued))
	}

	replayed3, replayErr3 := wal.Replay(context.Background(), pub)
	if replayErr3 != nil || replayed3 != 0 {
		t.Fatalf("expected empty WAL on third replay, got replayed3=%d err=%v", replayed3, replayErr3)
	}
}
