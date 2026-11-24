package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/sync-tool/gateway/internal/queue"
)

func TestStreamEventJSONRoundTrip(t *testing.T) {
	ev := queue.StreamEvent{
		IdempotencyKey: "ws-1:main:123",
		WorkspaceID:    "ws-1",
		BranchID:       "main",
		TranscriptID:   "tx-1",
		ActorID:        "00000000-0000-0000-0000-000000000000",
		Provider:       "openai",
		Model:          "gpt-4o",
		Turns: []queue.Turn{
			{Role: "user", Content: "Use pgx", Timestamp: 100},
			{Role: "assistant", Content: "Done", Timestamp: 200},
		},
		Usage:         queue.Usage{PromptTokens: 2, CompletionTokens: 1},
		CompletedAtMs: 200,
	}

	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}

	var decoded queue.StreamEvent
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if decoded.IdempotencyKey != ev.IdempotencyKey || len(decoded.Turns) != 2 || decoded.Usage.PromptTokens != 2 {
		t.Fatalf("round-trip mismatch: %+v", decoded)
	}
}

func TestRedisPublisher_EnqueueWithRetryCanceledContext(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:0",
	})
	defer rdb.Close()

	pub := queue.NewRedisPublisher(rdb, "")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := pub.EnqueueWithRetry(ctx, &queue.StreamEvent{IdempotencyKey: "k1"}, 3)
	if err == nil {
		t.Fatal("expected error when context is canceled")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

