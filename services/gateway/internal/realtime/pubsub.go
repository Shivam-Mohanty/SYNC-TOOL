package realtime

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	defaultPubSubInitialBackoff = 100 * time.Millisecond
	defaultPubSubMaxBackoff     = 5 * time.Second
)

// RedisPubSubBackend implements PubSubBackend using go-redis/v9.
type RedisPubSubBackend struct {
	rdb *redis.Client
}

// NewRedisPubSubBackend wraps a *redis.Client for Pub/Sub subscribe and publish.
func NewRedisPubSubBackend(rdb *redis.Client) *RedisPubSubBackend {
	return &RedisPubSubBackend{rdb: rdb}
}

type redisSubWrapper struct {
	ps   *redis.PubSub
	ch   chan PubSubMessage
	done chan struct{}
	once sync.Once
}

func (r *redisSubWrapper) Channel() <-chan PubSubMessage {
	return r.ch
}

func (r *redisSubWrapper) Close() error {
	var err error
	r.once.Do(func() {
		close(r.done)
		err = r.ps.Close()
	})
	return err
}

func (b *RedisPubSubBackend) Subscribe(ctx context.Context, channels ...string) (PubSubSubscription, error) {
	if b == nil || b.rdb == nil {
		return nil, context.Canceled
	}
	ps := b.rdb.Subscribe(ctx, channels...)
	if _, err := ps.Receive(ctx); err != nil {
		_ = ps.Close()
		return nil, err
	}

	wrapper := &redisSubWrapper{
		ps:   ps,
		ch:   make(chan PubSubMessage, 64),
		done: make(chan struct{}),
	}

	rawCh := ps.Channel()
	go func() {
		defer close(wrapper.ch)
		for {
			select {
			case <-wrapper.done:
				return
			case msg, ok := <-rawCh:
				if !ok {
					return
				}
				select {
				case wrapper.ch <- PubSubMessage{Channel: msg.Channel, Payload: msg.Payload}:
				case <-wrapper.done:
					return
				}
			}
		}
	}()

	return wrapper, nil
}

func (b *RedisPubSubBackend) Publish(ctx context.Context, channel string, payload []byte) error {
	if b == nil || b.rdb == nil {
		return nil
	}
	return b.rdb.Publish(ctx, channel, payload).Err()
}

// PubSubBridge subscribes to Redis Pub/Sub channels and relays events into the Hub,
// and implements PresencePublisher for cross-gateway ws:presence events.
type PubSubBridge struct {
	backend        PubSubBackend
	hub            *Hub
	logger         *slog.Logger
	initialBackoff time.Duration
	maxBackoff     time.Duration
}

// NewPubSubBridge creates a PubSubBridge with a custom PubSubBackend.
func NewPubSubBridge(backend PubSubBackend, hub *Hub, logger *slog.Logger) *PubSubBridge {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &PubSubBridge{
		backend:        backend,
		hub:            hub,
		logger:         logger,
		initialBackoff: defaultPubSubInitialBackoff,
		maxBackoff:     defaultPubSubMaxBackoff,
	}
}

// NewRedisPubSubBridge creates a PubSubBridge backed by *redis.Client.
func NewRedisPubSubBridge(rdb *redis.Client, hub *Hub, logger *slog.Logger) *PubSubBridge {
	return NewPubSubBridge(NewRedisPubSubBackend(rdb), hub, logger)
}

// SetBackoffForTest adjusts reconnect backoff bounds for deterministic unit testing.
func (b *PubSubBridge) SetBackoffForTest(initial, max time.Duration) {
	if initial > 0 {
		b.initialBackoff = initial
	}
	if max >= initial && max > 0 {
		b.maxBackoff = max
	}
}

// PublishPresence publishes a ws:presence event to Redis Pub/Sub.
func (b *PubSubBridge) PublishPresence(ctx context.Context, payload []byte) error {
	if b == nil || b.backend == nil {
		return nil
	}
	return b.backend.Publish(ctx, ChannelPresence, payload)
}

// Run subscribes to liveblocks:mutations, branch:invalidated, and ws:presence,
// reconnecting with exponential backoff until ctx is canceled.
func (b *PubSubBridge) Run(ctx context.Context) {
	if b == nil || b.backend == nil || b.hub == nil {
		return
	}

	backoff := b.initialBackoff
	for {
		if ctx.Err() != nil {
			return
		}

		sub, err := b.backend.Subscribe(ctx, ChannelMutations, ChannelBranchInvalidated, ChannelPresence)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			b.logger.Warn("redis pubsub subscribe failed; retrying", "err", err, "backoff", backoff)
			if !sleepWithContext(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff, b.maxBackoff)
			continue
		}

		msgCh := sub.Channel()
		dropped := false
		for !dropped {
			select {
			case <-ctx.Done():
				_ = sub.Close()
				return
			case msg, ok := <-msgCh:
				if !ok {
					_ = sub.Close()
					b.logger.Warn("redis pubsub subscription dropped; reconnecting", "backoff", backoff)
					if !sleepWithContext(ctx, backoff) {
						return
					}
					backoff = nextBackoff(backoff, b.maxBackoff)
					dropped = true
					continue
				}
				backoff = b.initialBackoff
				b.HandleMessage(msg.Channel, []byte(msg.Payload))
			}
		}
	}
}

// HandleMessage decodes, normalizes, and routes a single Pub/Sub message into the Hub.
func (b *PubSubBridge) HandleMessage(channel string, payload []byte) {
	switch channel {
	case ChannelMutations:
		var ev MutationCommittedEvent
		if err := json.Unmarshal(payload, &ev); err != nil {
			b.logger.Warn("ignoring malformed liveblocks:mutations JSON", "err", err)
			return
		}
		if ev.WorkspaceID == "" || ev.BranchID == "" {
			b.logger.Warn("ignoring incomplete liveblocks:mutations payload")
			return
		}
		if ev.Type == "" {
			ev.Type = EventMutationCommitted
		}
		normalized, err := json.Marshal(ev)
		if err != nil {
			return
		}
		b.hub.BroadcastRoom(ev.WorkspaceID, ev.BranchID, normalized, nil)

	case ChannelBranchInvalidated:
		var raw struct {
			Type            string  `json:"type"`
			Event           string  `json:"event"`
			WorkspaceID     string  `json:"workspace_id"`
			BranchID        string  `json:"branch_id"`
			MutationVersion int64   `json:"mutation_version"`
			Timestamp       float64 `json:"timestamp"`
			TimestampMs     int64   `json:"timestamp_ms"`
		}
		if err := json.Unmarshal(payload, &raw); err != nil {
			b.logger.Warn("ignoring malformed branch:invalidated JSON", "err", err)
			return
		}
		if raw.WorkspaceID == "" || raw.BranchID == "" {
			b.logger.Warn("ignoring incomplete branch:invalidated payload")
			return
		}
		evName := raw.Event
		if evName == "" {
			evName = raw.Type
		}
		if evName == "" {
			evName = EventBranchCacheInvalidated
		}
		tsMs := raw.TimestampMs
		if tsMs == 0 && raw.Timestamp > 0 {
			tsMs = int64(math.Round(raw.Timestamp * 1000))
		}
		ev := BranchCacheInvalidatedEvent{
			Type:            evName,
			Event:           evName,
			WorkspaceID:     raw.WorkspaceID,
			BranchID:        raw.BranchID,
			MutationVersion: raw.MutationVersion,
			TimestampMs:     tsMs,
		}
		normalized, err := json.Marshal(ev)
		if err != nil {
			return
		}
		b.hub.BroadcastRoom(ev.WorkspaceID, ev.BranchID, normalized, nil)

	case ChannelPresence:
		b.hub.HandleRemotePresence(payload)

	default:
		b.logger.Warn("ignoring message on unexpected pubsub channel", "channel", channel)
	}
}

func nextBackoff(cur, max time.Duration) time.Duration {
	next := cur * 2
	if next > max {
		return max
	}
	return next
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
