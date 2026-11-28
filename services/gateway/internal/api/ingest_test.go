package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/sync-tool/gateway/internal/api"
	"github.com/sync-tool/gateway/internal/auth"
	"github.com/sync-tool/gateway/internal/queue"
)

type fakeBranchResolver struct {
	branches map[string]string
}

func (f *fakeBranchResolver) ResolveBranchID(_ context.Context, wsID, branch string) (string, error) {
	if id, ok := f.branches[wsID+":"+branch]; ok {
		return id, nil
	}
	return "", auth.ErrBranchNotFound
}

type fakePublisher struct {
	events []*queue.StreamEvent
	err    error
}

func (f *fakePublisher) PublishEvent(_ context.Context, event *queue.StreamEvent) error {
	if f.err != nil {
		return f.err
	}
	f.events = append(f.events, event)
	return nil
}

func (f *fakePublisher) EnqueueWithRetry(ctx context.Context, event *queue.StreamEvent, _ int) error {
	return f.PublishEvent(ctx, event)
}

func TestIngestHandler_ValidationChunkingAndStreamEvent(t *testing.T) {
	wsID := "11111111-1111-1111-1111-111111111111"
	branchID := "22222222-2222-2222-2222-222222222222"
	actorID := "33333333-3333-3333-3333-333333333333"

	resolver := &fakeBranchResolver{
		branches: map[string]string{wsID + ":main": branchID},
	}
	pub := &fakePublisher{}
	h := api.NewIngestHandler(resolver, pub)

	r := chi.NewRouter()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			ctx := auth.WithClaims(req.Context(), &auth.Claims{Sub: actorID, Typ: "session", JTI: "j1", EXP: time.Now().Add(time.Hour).Unix()})
			next.ServeHTTP(w, req.WithContext(ctx))
		})
	})
	r.Post("/api/workspaces/{ws}/ingest", h.Ingest)

	// 1. Unknown branch -> 404
	req := httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/ingest", strings.NewReader(`{"branch":"nope","content":"hello"}`))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown branch: want 404, got %d", rec.Code)
	}

	// 2. Invalid source_type -> 400
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/ingest", strings.NewReader(`{"source_type":"binary","content":"hello"}`))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid source_type: want 400, got %d", rec.Code)
	}

	// 3. Large content (>8000 chars) chunks across turns, omits timestamp, uses provider=manual
	largeDoc := strings.Repeat("Architecture decision: use PostgreSQL + Apache AGE.\n\n", 300) // ~15.9k chars -> >=2 chunks
	payload := map[string]any{
		"title":       "Storage RFC",
		"source_type": "rfc",
		"content":     largeDoc,
	}
	rawPayload, _ := json.Marshal(payload)
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/ingest", strings.NewReader(string(rawPayload)))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest large doc: want 202, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Accepted       bool   `json:"accepted"`
		TranscriptID   string `json:"transcript_id"`
		BranchID       string `json:"branch_id"`
		IdempotencyKey string `json:"idempotency_key"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.Accepted || resp.BranchID != branchID || resp.TranscriptID == "" || resp.IdempotencyKey == "" {
		t.Fatalf("unexpected ingest response: %+v", resp)
	}
	if len(pub.events) != 1 {
		t.Fatalf("expected 1 published event, got %d", len(pub.events))
	}
	ev := pub.events[0]
	if ev.Provider != "manual" || ev.Model != "manual-import" || ev.WorkspaceID != wsID || ev.BranchID != branchID || ev.ActorID != actorID {
		t.Fatalf("unexpected StreamEvent metadata: %+v", ev)
	}
	if len(ev.Turns) < 2 {
		t.Fatalf("expected >8000 char document to chunk into >=2 turns, got %d", len(ev.Turns))
	}
	for i, turn := range ev.Turns {
		if turn.Role != "user" {
			t.Fatalf("turn %d role = %q, want user", i, turn.Role)
		}
		if turn.Timestamp != 0 {
			t.Fatalf("turn %d timestamp = %d, want 0 (omitted for minimizer)", i, turn.Timestamp)
		}
		if len([]rune(turn.Content)) > 8000 {
			t.Fatalf("turn %d exceeded 8000 chars: %d", i, len([]rune(turn.Content)))
		}
	}

	// Verify JSON marshaling omits "timestamp"
	evJSON, _ := json.Marshal(ev)
	if strings.Contains(string(evJSON), `"timestamp"`) {
		t.Fatalf("expected timestamp field to be omitted in JSON, got %s", string(evJSON))
	}

	// 4. Turns input with role="system" is coerced to role="user" (never "system")
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/ingest", strings.NewReader(`{"source_type":"transcript","turns":[{"role":"system","content":"System constraint: use Ed25519."}]}`))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("turns ingest: want 202, got %d", rec.Code)
	}
	if pub.events[1].Turns[0].Role != "user" {
		t.Fatalf("expected system role to be coerced to user, got %q", pub.events[1].Turns[0].Role)
	}

	// 5. Queue failure -> 503
	pub.err = errors.New("redis down")
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/ingest", strings.NewReader(`{"content":"Postgres schema"}`))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("queue failure: want 503, got %d", rec.Code)
	}
}

func TestIngestHandler_LargeDocBatchingAndTrivialPrefixRetention(t *testing.T) {
	wsID := "11111111-1111-1111-1111-111111111111"
	branchID := "22222222-2222-2222-2222-222222222222"
	actorID := "33333333-3333-3333-3333-333333333333"

	resolver := &fakeBranchResolver{
		branches: map[string]string{wsID + ":main": branchID},
	}
	pub := &fakePublisher{}
	h := api.NewIngestHandler(resolver, pub)

	r := chi.NewRouter()
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			ctx := auth.WithClaims(req.Context(), &auth.Claims{Sub: actorID, Typ: "session", JTI: "j1", EXP: time.Now().Add(time.Hour).Unix()})
			next.ServeHTTP(w, req.WithContext(ctx))
		})
	})
	r.Post("/api/workspaces/{ws}/ingest", h.Ingest)

	// 1. >32KB design_doc splits into multiple StreamEvents, each <= 20,000 chars, every chunk prefixed
	largeDoc := strings.Repeat("Component AuthService uses Ed25519 JWT and PostgreSQL storage.\n\n", 520) // ~33.8k chars
	rawPayload, _ := json.Marshal(map[string]any{
		"title":       "Large System Architecture RFC",
		"source_type": "design_doc",
		"content":     largeDoc,
	})
	req := httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/ingest", strings.NewReader(string(rawPayload)))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest >32KB design_doc: want 202, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Accepted       bool     `json:"accepted"`
		TranscriptID   string   `json:"transcript_id"`
		BranchID       string   `json:"branch_id"`
		IdempotencyKey string   `json:"idempotency_key"`
		Batches        int      `json:"batches"`
		TranscriptIDs  []string `json:"transcript_ids"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if !resp.Accepted || resp.TranscriptID == "" || resp.IdempotencyKey == "" || resp.BranchID != branchID {
		t.Fatalf("unexpected response fields: %+v", resp)
	}
	if len(pub.events) < 2 {
		t.Fatalf("expected >32KB document to batch into >=2 StreamEvents, got %d", len(pub.events))
	}
	if resp.Batches != len(pub.events) || len(resp.TranscriptIDs) != len(pub.events) {
		t.Fatalf("response batch metadata mismatch: batches=%d ids=%d events=%d", resp.Batches, len(resp.TranscriptIDs), len(pub.events))
	}

	seenIDs := make(map[string]bool)
	seenKeys := make(map[string]bool)
	for i, ev := range pub.events {
		if seenIDs[ev.TranscriptID] || seenKeys[ev.IdempotencyKey] {
			t.Fatalf("duplicate transcript_id or idempotency_key on batch %d: %+v", i, ev)
		}
		seenIDs[ev.TranscriptID] = true
		seenKeys[ev.IdempotencyKey] = true

		batchChars := 0
		for j, turn := range ev.Turns {
			runes := []rune(turn.Content)
			if len(runes) > 8000 {
				t.Fatalf("batch %d turn %d exceeded 8000 runes: %d", i, j, len(runes))
			}
			if !strings.HasPrefix(turn.Content, "[design_doc] Large System Architecture RFC") {
				t.Fatalf("batch %d turn %d missing non-trivial prefix: %q", i, j, turn.Content[:min(80, len(turn.Content))])
			}
			batchChars += len(runes)
		}
		if batchChars > 20000 {
			t.Fatalf("batch %d exceeded 20,000 chars budget: %d", i, batchChars)
		}
	}

	// 2. Chunk starting with TRIVIAL_PATTERNS ("Here is the rollout schedule...") without title gets non-trivial prefix
	pub.events = nil
	chunk1 := strings.Repeat("A", 7960)
	chunk2 := "Here is the rollout schedule for Team Alpha across staging and prod."
	rawTrivial, _ := json.Marshal(map[string]any{
		"source_type": "design_doc",
		"content":     chunk1 + "\n\n" + chunk2,
	})
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/ingest", strings.NewReader(string(rawTrivial)))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest trivial-chunk doc: want 202, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(pub.events) != 1 || len(pub.events[0].Turns) < 2 {
		t.Fatalf("expected 1 event with >=2 turns, got events=%d", len(pub.events))
	}
	for i, turn := range pub.events[0].Turns {
		if !strings.HasPrefix(turn.Content, "[design_doc] Manual import (part ") {
			t.Fatalf("turn %d missing default non-trivial prefix (vulnerable to TRIVIAL_PATTERNS): %q", i, turn.Content[:min(80, len(turn.Content))])
		}
	}

	// 3. Long single line containing trailing whitespace slice does not emit empty turns
	pub.events = nil
	lineWithSpaces := strings.Repeat("x", 7990) + strings.Repeat(" ", 100)
	rawSpaces, _ := json.Marshal(map[string]any{
		"source_type": "rfc",
		"content":     lineWithSpaces,
	})
	req = httptest.NewRequest(http.MethodPost, "/api/workspaces/"+wsID+"/ingest", strings.NewReader(string(rawSpaces)))
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest whitespace slice: want 202, got %d", rec.Code)
	}
	for i, turn := range pub.events[0].Turns {
		if strings.TrimSpace(turn.Content) == "" {
			t.Fatalf("turn %d emitted empty content", i)
		}
	}
}
