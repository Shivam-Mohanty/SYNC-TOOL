package realtime

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakePubSub struct {
	mu           sync.RWMutex
	subs         map[*fakeSub]struct{}
	failSubCount atomic.Int32
	subAttempts  atomic.Int32
}

func newFakePubSub() *fakePubSub {
	return &fakePubSub{
		subs: make(map[*fakeSub]struct{}),
	}
}

type fakeSub struct {
	parent   *fakePubSub
	channels map[string]struct{}
	ch       chan PubSubMessage
	done     chan struct{}
	once     sync.Once
}

func (s *fakeSub) Channel() <-chan PubSubMessage { return s.ch }
func (s *fakeSub) Close() error {
	s.once.Do(func() {
		close(s.done)
		s.parent.mu.Lock()
		delete(s.parent.subs, s)
		s.parent.mu.Unlock()
		close(s.ch)
	})
	return nil
}

func (f *fakePubSub) Subscribe(_ context.Context, channels ...string) (PubSubSubscription, error) {
	f.subAttempts.Add(1)
	if f.failSubCount.Load() > 0 {
		if f.failSubCount.Add(-1) >= 0 {
			return nil, errors.New("simulated redis dial failure")
		}
	}
	chMap := make(map[string]struct{}, len(channels))
	for _, ch := range channels {
		chMap[ch] = struct{}{}
	}
	sub := &fakeSub{
		parent:   f,
		channels: chMap,
		ch:       make(chan PubSubMessage, 128),
		done:     make(chan struct{}),
	}
	f.mu.Lock()
	f.subs[sub] = struct{}{}
	f.mu.Unlock()
	return sub, nil
}

func (f *fakePubSub) Publish(_ context.Context, channel string, payload []byte) error {
	f.mu.RLock()
	subs := make([]*fakeSub, 0, len(f.subs))
	for s := range f.subs {
		if _, ok := s.channels[channel]; ok {
			subs = append(subs, s)
		}
	}
	f.mu.RUnlock()

	msg := PubSubMessage{Channel: channel, Payload: string(payload)}
	for _, s := range subs {
		select {
		case <-s.done:
		case s.ch <- msg:
		}
	}
	return nil
}

func (f *fakePubSub) dropAllSubscriptions() {
	f.mu.RLock()
	subs := make([]*fakeSub, 0, len(f.subs))
	for s := range f.subs {
		subs = append(subs, s)
	}
	f.mu.RUnlock()
	for _, s := range subs {
		_ = s.Close()
	}
}

func TestPubSubBridge_MutationsBranchInvalidatedAndCrossInstanceDedup(t *testing.T) {
	backend := newFakePubSub()

	hubA := NewHub(nil)
	defer hubA.Close()
	bridgeA := NewPubSubBridge(backend, hubA, nil)
	hubA.SetPresencePublisher(bridgeA)

	hubB := NewHub(nil)
	defer hubB.Close()
	bridgeB := NewPubSubBridge(backend, hubB, nil)
	hubB.SetPresencePublisher(bridgeB)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go bridgeA.Run(ctx)
	go bridgeB.Run(ctx)

	// Wait until both bridges have subscribed
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		backend.mu.RLock()
		n := len(backend.subs)
		backend.mu.RUnlock()
		if n == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	alice := NewClient("ws-1", "br-1", testUser("u-alice", "alice"), 32)
	bob := NewClient("ws-1", "br-1", testUser("u-bob", "bob"), 32)
	otherRoom := NewClient("ws-1", "br-2", testUser("u-carol", "carol"), 32)

	hubA.Register(alice)
	hubB.Register(bob)
	hubB.Register(otherRoom)

	_ = readOneMessage(t, alice, time.Second)     // PRESENCE_STATE
	_ = readOneMessage(t, bob, time.Second)       // PRESENCE_STATE
	_ = readOneMessage(t, otherRoom, time.Second) // PRESENCE_STATE

	// Drain initial cross-instance join notifications
	_ = drainMessages(alice, 40*time.Millisecond)
	_ = drainMessages(bob, 40*time.Millisecond)

	// 1. liveblocks:mutations with nodes_written==0 && edges_written==0 MUST NOT be dropped
	mutPayload := []byte(`{"type":"MUTATION_COMMITTED","workspace_id":"ws-1","branch_id":"br-1","mutation_version":12,"nodes_written":0,"edges_written":0,"timestamp_ms":1700000000123}`)
	if err := backend.Publish(ctx, ChannelMutations, mutPayload); err != nil {
		t.Fatal(err)
	}
	rawA := readOneMessage(t, alice, time.Second)
	rawB := readOneMessage(t, bob, time.Second)
	var mutA, mutB MutationCommittedEvent
	if err := json.Unmarshal(rawA, &mutA); err != nil || mutA.Type != EventMutationCommitted || mutA.MutationVersion != 12 {
		t.Fatalf("alice unexpected mutation: %s (err=%v)", rawA, err)
	}
	if err := json.Unmarshal(rawB, &mutB); err != nil || mutB.Type != EventMutationCommitted || mutB.MutationVersion != 12 {
		t.Fatalf("bob unexpected mutation: %s (err=%v)", rawB, err)
	}

	// 2. branch:invalidated with cache.py schema ("event" + float64 "timestamp" seconds)
	invPayload := []byte(`{"event":"BRANCH_CACHE_INVALIDATED","workspace_id":"ws-1","branch_id":"br-1","mutation_version":12,"timestamp":1700000000.5}`)
	if err := backend.Publish(ctx, ChannelBranchInvalidated, invPayload); err != nil {
		t.Fatal(err)
	}
	rawInvA := readOneMessage(t, alice, time.Second)
	var invEv BranchCacheInvalidatedEvent
	if err := json.Unmarshal(rawInvA, &invEv); err != nil {
		t.Fatal(err)
	}
	if invEv.Type != EventBranchCacheInvalidated || invEv.Event != EventBranchCacheInvalidated || invEv.TimestampMs != 1700000000500 {
		t.Fatalf("unexpected normalized branch:invalidated: %+v", invEv)
	}
	_ = readOneMessage(t, bob, time.Second)

	// 3. Cross-instance cursor move: Alice on hubA -> Bob on hubB receives; Alice does NOT get echo loop
	hubA.HandleCursorMove(alice, 42.5, 84.5, "node-1")
	rawCursorB := readOneMessage(t, bob, time.Second)
	var curB PresenceEvent
	if err := json.Unmarshal(rawCursorB, &curB); err != nil {
		t.Fatal(err)
	}
	if curB.Type != EventCursorMove || curB.UserID != "u-alice" || curB.X != 42.5 || curB.InstanceID != "" {
		t.Fatalf("unexpected cross-instance cursor on hubB: %+v", curB)
	}
	if echoed := drainMessages(alice, 40*time.Millisecond); len(echoed) != 0 {
		t.Fatalf("echo loop detected on hubA: %s", echoed[0])
	}

	// 4. Malformed JSON does not crash bridge; room isolation holds
	_ = backend.Publish(ctx, ChannelMutations, []byte(`{not-json`))
	_ = backend.Publish(ctx, ChannelBranchInvalidated, []byte(`{not-json`))
	_ = backend.Publish(ctx, ChannelPresence, []byte(`{not-json`))
	if msgs := drainMessages(otherRoom, 40*time.Millisecond); len(msgs) != 0 {
		t.Fatalf("other room should not receive anything, got %v", msgs)
	}
}

func TestPubSubBridge_ReconnectBackoff(t *testing.T) {
	backend := newFakePubSub()
	backend.failSubCount.Store(2) // fail first 2 attempts

	hub := NewHub(nil)
	defer hub.Close()
	bridge := NewPubSubBridge(backend, hub, nil)
	bridge.SetBackoffForTest(5*time.Millisecond, 20*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go bridge.Run(ctx)

	// Wait for 3rd attempt to succeed
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		backend.mu.RLock()
		n := len(backend.subs)
		backend.mu.RUnlock()
		if n == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Simulate subscription drop and ensure bridge resubscribes
	before := backend.subAttempts.Load()
	backend.dropAllSubscriptions()

	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if backend.subAttempts.Load() > before {
			backend.mu.RLock()
			n := len(backend.subs)
			backend.mu.RUnlock()
			if n == 1 {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("expected PubSubBridge to reconnect after simulated subscription drop")
}

func TestPubSubBridge_FloatTimestampRounding(t *testing.T) {
	hub := NewHub(nil)
	defer hub.Close()
	bridge := NewPubSubBridge(nil, hub, nil)

	c := NewClient("ws-1", "br-1", testUser("u-1", "alice"), 16)
	hub.Register(c)
	_ = readOneMessage(t, c, time.Second) // PRESENCE_STATE

	cases := []struct {
		payload string
		wantMs  int64
	}{
		{
			// 1700000000.29 * 1000 == 1700000000289.9998 in IEEE-754 float64; must round to 1700000000290.
			payload: `{"event":"BRANCH_CACHE_INVALIDATED","workspace_id":"ws-1","branch_id":"br-1","mutation_version":13,"timestamp":1700000000.29}`,
			wantMs:  1700000000290,
		},
		{
			payload: `{"event":"BRANCH_CACHE_INVALIDATED","workspace_id":"ws-1","branch_id":"br-1","mutation_version":14,"timestamp":1700000000.456}`,
			wantMs:  1700000000456,
		},
	}

	for _, tc := range cases {
		bridge.HandleMessage(ChannelBranchInvalidated, []byte(tc.payload))
		raw := readOneMessage(t, c, time.Second)
		var ev BranchCacheInvalidatedEvent
		if err := json.Unmarshal(raw, &ev); err != nil {
			t.Fatal(err)
		}
		if ev.TimestampMs != tc.wantMs {
			t.Fatalf("expected timestamp_ms %d, got %d (payload=%s)", tc.wantMs, ev.TimestampMs, tc.payload)
		}
	}
}
