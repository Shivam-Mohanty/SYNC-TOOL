package realtime

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/sync-tool/gateway/internal/auth"
)

func testUser(id, login string) auth.UserProfile {
	return auth.UserProfile{
		ID:        id,
		GitHubID:  100,
		Login:     login,
		Name:      login + " Name",
		AvatarURL: "https://example.com/" + login + ".png",
	}
}

func drainMessages(c *Client, timeout time.Duration) [][]byte {
	var out [][]byte
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case msg := <-c.SendChan():
			out = append(out, msg)
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(15 * time.Millisecond)
		case <-timer.C:
			return out
		}
	}
}

func readOneMessage(t *testing.T, c *Client, timeout time.Duration) []byte {
	t.Helper()
	select {
	case msg := <-c.SendChan():
		return msg
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for message on client %s", c.ID)
		return nil
	}
}

func TestHub_RoomIsolationAndMultiTabRefcounting(t *testing.T) {
	hub := NewHub(nil)
	defer hub.Close()

	alice1 := NewClient("ws-1", "br-1", testUser("u-alice", "alice"), 32)
	alice2 := NewClient("ws-1", "br-1", testUser("u-alice", "alice"), 32)
	bob := NewClient("ws-1", "br-1", testUser("u-bob", "bob"), 32)
	otherBranch := NewClient("ws-1", "br-2", testUser("u-carol", "carol"), 32)
	otherWS := NewClient("ws-2", "br-1", testUser("u-dave", "dave"), 32)

	hub.Register(bob)
	hub.Register(otherBranch)
	hub.Register(otherWS)

	// Drain Bob's initial PRESENCE_STATE
	rawBobState := readOneMessage(t, bob, time.Second)
	var bobState PresenceStateEvent
	if err := json.Unmarshal(rawBobState, &bobState); err != nil {
		t.Fatal(err)
	}
	if bobState.Type != EventPresenceState || len(bobState.Users) != 1 || bobState.Users[0].UserID != "u-bob" {
		t.Fatalf("unexpected initial bob state: %+v", bobState)
	}

	// Alice tab 1 joins -> Alice gets PRESENCE_STATE (alice + bob); Bob gets PRESENCE_JOIN; other rooms get nothing.
	hub.Register(alice1)
	rawAlice1State := readOneMessage(t, alice1, time.Second)
	var a1State PresenceStateEvent
	if err := json.Unmarshal(rawAlice1State, &a1State); err != nil {
		t.Fatal(err)
	}
	if len(a1State.Users) != 2 {
		t.Fatalf("expected 2 users in alice1 PRESENCE_STATE, got %d", len(a1State.Users))
	}

	rawJoin := readOneMessage(t, bob, time.Second)
	var joinEv PresenceEvent
	if err := json.Unmarshal(rawJoin, &joinEv); err != nil {
		t.Fatal(err)
	}
	if joinEv.Type != EventPresenceJoin || joinEv.UserID != "u-alice" {
		t.Fatalf("expected PRESENCE_JOIN for u-alice, got %+v", joinEv)
	}

	// Alice tab 2 joins -> Alice2 gets PRESENCE_STATE, Bob MUST NOT get duplicate PRESENCE_JOIN.
	hub.Register(alice2)
	_ = readOneMessage(t, alice2, time.Second)
	if msgs := drainMessages(bob, 30*time.Millisecond); len(msgs) != 0 {
		t.Fatalf("expected no duplicate PRESENCE_JOIN on 2nd tab, got %d messages: %s", len(msgs), string(msgs[0]))
	}

	// Closing Alice tab 1 MUST NOT emit PRESENCE_LEAVE to Bob.
	hub.Unregister(alice1)
	if msgs := drainMessages(bob, 30*time.Millisecond); len(msgs) != 0 {
		t.Fatalf("expected no PRESENCE_LEAVE while 2nd tab remains open, got %d messages", len(msgs))
	}

	// Closing Alice tab 2 (last tab) MUST emit PRESENCE_LEAVE to Bob.
	hub.Unregister(alice2)
	rawLeave := readOneMessage(t, bob, time.Second)
	var leaveEv PresenceEvent
	if err := json.Unmarshal(rawLeave, &leaveEv); err != nil {
		t.Fatal(err)
	}
	if leaveEv.Type != EventPresenceLeave || leaveEv.UserID != "u-alice" {
		t.Fatalf("expected PRESENCE_LEAVE for u-alice, got %+v", leaveEv)
	}

	// Verify other rooms never received anything from ws-1/br-1.
	_ = readOneMessage(t, otherBranch, time.Second) // initial PRESENCE_STATE
	_ = readOneMessage(t, otherWS, time.Second)     // initial PRESENCE_STATE
	hub.BroadcastRoom("ws-1", "br-1", []byte(`{"type":"MUTATION_COMMITTED"}`), nil)
	_ = readOneMessage(t, bob, time.Second)
	if msgs := drainMessages(otherBranch, 30*time.Millisecond); len(msgs) != 0 {
		t.Fatalf("room leak to br-2: %v", msgs)
	}
	if msgs := drainMessages(otherWS, 30*time.Millisecond); len(msgs) != 0 {
		t.Fatalf("room leak to ws-2: %v", msgs)
	}
}

func TestHub_SlowClientEvictionAndNonBlocking(t *testing.T) {
	hub := NewHub(nil)
	defer hub.Close()

	healthy := NewClient("ws-1", "br-1", testUser("u-healthy", "healthy"), 64)
	// Small queue size=2 for slow client; never drained.
	slow := NewClient("ws-1", "br-1", testUser("u-slow", "slow"), 2)

	hub.Register(healthy)
	hub.Register(slow)
	_ = drainMessages(healthy, 30*time.Millisecond)

	// Fill slow's remaining queue slot and trigger critical broadcast eviction.
	hub.BroadcastRoom("ws-1", "br-1", []byte(`{"type":"MUTATION_COMMITTED","mutation_version":1}`), nil)
	hub.BroadcastRoom("ws-1", "br-1", []byte(`{"type":"MUTATION_COMMITTED","mutation_version":2}`), nil)

	select {
	case <-slow.Done():
	case <-time.After(time.Second):
		t.Fatal("expected slow client to be evicted when critical broadcast saturated queue")
	}

	// Healthy client received both mutations without blocking (plus PRESENCE_LEAVE when slow was evicted).
	msgs := drainMessages(healthy, 50*time.Millisecond)
	mutCount := 0
	sawLeave := false
	for _, raw := range msgs {
		var env struct {
			Type   string `json:"type"`
			UserID string `json:"user_id"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatal(err)
		}
		switch env.Type {
		case EventMutationCommitted:
			mutCount++
		case EventPresenceLeave:
			if env.UserID == "u-slow" {
				sawLeave = true
			}
		}
	}
	if mutCount != 2 || !sawLeave {
		t.Fatalf("expected 2 mutations and slow PRESENCE_LEAVE, got mutCount=%d sawLeave=%v (total=%d)", mutCount, sawLeave, len(msgs))
	}
}

func TestHub_SlowClientCursorDropThresholdEviction(t *testing.T) {
	hub := NewHub(nil)
	defer hub.Close()

	sender := NewClient("ws-1", "br-1", testUser("u-sender", "sender"), 64)
	slow := NewClient("ws-1", "br-1", testUser("u-slow", "slow"), 1)

	hub.Register(slow)
	hub.Register(sender)
	_ = drainMessages(sender, 30*time.Millisecond)

	// Send > maxConsecutiveCursorDrops cursor moves while slow never reads.
	for i := 0; i < maxConsecutiveCursorDrops+5; i++ {
		hub.HandleCursorMove(sender, float64(i), float64(i*2), "")
	}

	select {
	case <-slow.Done():
	case <-time.After(time.Second):
		t.Fatal("expected slow client exceeding cursor drop threshold to be evicted")
	}
}

func TestHub_ConcurrentBroadcastAndCloseNoPanic(t *testing.T) {
	hub := NewHub(nil)
	defer hub.Close()

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		c := NewClient("ws-1", "br-1", testUser("u-"+string(rune('a'+i)), "user"), 8)
		hub.Register(c)
		wg.Add(2)
		go func(cl *Client) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				hub.HandleCursorMove(cl, float64(j), float64(j), "n1")
			}
		}(c)
		go func(cl *Client) {
			defer wg.Done()
			time.Sleep(time.Millisecond)
			hub.Unregister(cl)
		}(c)
	}
	wg.Wait()
}

func TestHub_SweepExpiredRemoteAndShutdown(t *testing.T) {
	hub := NewHub(nil)
	hub.SetRemoteUserTTL(50 * time.Millisecond)

	remotePayload, _ := json.Marshal(PresenceEvent{
		Type:        EventPresenceJoin,
		InstanceID:  "remote-inst-1",
		WorkspaceID: "ws-1",
		BranchID:    "br-1",
		UserID:      "u-remote",
		Login:       "remote",
		TimestampMs: time.Now().UnixMilli(),
	})
	hub.HandleRemotePresence(remotePayload)

	// Join a local client; should see u-remote in PRESENCE_STATE
	local := NewClient("ws-1", "br-1", testUser("u-local", "local"), 16)
	hub.Register(local)
	rawState := readOneMessage(t, local, time.Second)
	var state PresenceStateEvent
	if err := json.Unmarshal(rawState, &state); err != nil {
		t.Fatal(err)
	}
	if len(state.Users) != 2 {
		t.Fatalf("expected 2 users (local + remote) in PRESENCE_STATE, got %d", len(state.Users))
	}

	// Sweep after TTL expires
	swept := hub.SweepExpiredRemote(time.Now().Add(200 * time.Millisecond))
	if swept != 1 {
		t.Fatalf("expected 1 swept remote user, got %d", swept)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := hub.Shutdown(ctx); err != nil {
		t.Fatalf("hub.Shutdown failed: %v", err)
	}
	select {
	case <-local.Done():
	default:
		t.Fatal("expected local client done channel closed on hub shutdown")
	}
}

func TestHub_ConcurrentSingleClientRoomChurnNoOrphanedClients(t *testing.T) {
	hub := NewHub(nil)

	const (
		wsID       = "ws-churn"
		brID       = "br-churn"
		workers    = 8
		iterations = 150
		survivorsN = 6
	)
	key := RoomKey{WorkspaceID: wsID, BranchID: brID}

	// Verify deterministic deleted flag on room teardown and fresh room allocation on re-register.
	probe := NewClient(wsID, brID, testUser("u-probe", "probe"), 8)
	hub.Register(probe)
	rm1 := hub.getRoom(key)
	if rm1 == nil {
		t.Fatal("expected room to exist after Register")
	}
	hub.Unregister(probe)
	rm1.mu.RLock()
	rm1Deleted := rm1.deleted
	rm1.mu.RUnlock()
	if !rm1Deleted {
		t.Fatal("expected room to be marked deleted after last client unregistered")
	}
	if got := hub.getRoom(key); got != nil {
		t.Fatal("expected room to be removed from hub.rooms after last client unregistered")
	}

	// Wave 1: concurrent sole-client register/unregister churn + remote presence churn + broadcast.
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				uid := fmt.Sprintf("u-churn-%d-%d", workerID, i)
				c := NewClient(wsID, brID, testUser(uid, uid), 8)
				hub.Register(c)
				runtime.Gosched()
				hub.Unregister(c)
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			joinRaw, _ := json.Marshal(PresenceEvent{
				Type:        EventPresenceJoin,
				InstanceID:  "remote-churn",
				WorkspaceID: wsID,
				BranchID:    brID,
				UserID:      "u-remote-churn",
				Login:       "remote",
				TimestampMs: int64(i + 1),
			})
			hub.HandleRemotePresence(joinRaw)
			runtime.Gosched()
			leaveRaw, _ := json.Marshal(PresenceEvent{
				Type:        EventPresenceLeave,
				InstanceID:  "remote-churn",
				WorkspaceID: wsID,
				BranchID:    brID,
				UserID:      "u-remote-churn",
				TimestampMs: int64(i + 1),
			})
			hub.HandleRemotePresence(leaveRaw)
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			hub.BroadcastRoom(wsID, brID, []byte(`{"type":"MUTATION_COMMITTED","mutation_version":1}`), nil)
			runtime.Gosched()
		}
	}()
	wg.Wait()

	if cnt := hub.RoomClientCount(wsID, brID); cnt != 0 {
		t.Fatalf("expected 0 room clients after Wave 1 churn, got %d", cnt)
	}
	hub.mu.RLock()
	roomMapLen := len(hub.rooms)
	hub.mu.RUnlock()
	if roomMapLen != 0 {
		t.Fatalf("expected 0 rooms remaining in hub after Wave 1 churn, got %d", roomMapLen)
	}

	// Wave 2: register survivor clients concurrently with ongoing 1->0->1 churn.
	// Drain survivors' outbound queues during the storm (matching real WS/SSE pumps)
	// so they are not evicted as slow consumers by the 2400 churn join/leave broadcasts.
	survivors := make([]*Client, survivorsN)
	stopDrain := make(chan struct{})
	var drainWG sync.WaitGroup
	for i := 0; i < survivorsN; i++ {
		s := NewClient(wsID, brID, testUser(fmt.Sprintf("u-surv-%d", i), "surv"), 512)
		survivors[i] = s
		drainWG.Add(1)
		go func(cl *Client) {
			defer drainWG.Done()
			for {
				select {
				case <-stopDrain:
					return
				case <-cl.Done():
					return
				case <-cl.SendChan():
				}
			}
		}(s)
	}

	var wave2 sync.WaitGroup
	for w := 0; w < workers; w++ {
		wave2.Add(1)
		go func(workerID int) {
			defer wave2.Done()
			for i := 0; i < iterations; i++ {
				uid := fmt.Sprintf("u-w2-%d-%d", workerID, i)
				c := NewClient(wsID, brID, testUser(uid, uid), 8)
				hub.Register(c)
				runtime.Gosched()
				hub.Unregister(c)
			}
		}(w)
	}
	for i, s := range survivors {
		wave2.Add(1)
		go func(idx int, cl *Client) {
			defer wave2.Done()
			if idx%2 == 0 {
				runtime.Gosched()
			}
			hub.Register(cl)
		}(i, s)
	}
	wave2.Wait()
	close(stopDrain)
	drainWG.Wait()

	if cnt := hub.RoomClientCount(wsID, brID); cnt != survivorsN {
		t.Fatalf("expected all %d survivors in live room (no orphaned clients), got %d", survivorsN, cnt)
	}

	// Drain earlier presence messages, then verify BroadcastRoom reaches every survivor.
	for _, s := range survivors {
		for len(s.SendChan()) > 0 {
			<-s.SendChan()
		}
	}

	sentinel := []byte(`{"type":"MUTATION_COMMITTED","mutation_version":9001}`)
	hub.BroadcastRoom(wsID, brID, sentinel, nil)
	for i, s := range survivors {
		msg := readOneMessage(t, s, time.Second)
		if string(msg) != string(sentinel) {
			t.Fatalf("survivor %d received unexpected message %s, want %s", i, string(msg), string(sentinel))
		}
	}

	// Verify Shutdown closes every survivor and leaves zero rooms.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := hub.Shutdown(ctx); err != nil {
		t.Fatalf("hub.Shutdown failed: %v", err)
	}
	for i, s := range survivors {
		select {
		case <-s.Done():
		default:
			t.Fatalf("survivor %d was not closed on hub.Shutdown (orphaned)", i)
		}
	}
	hub.mu.RLock()
	finalRooms := len(hub.rooms)
	hub.mu.RUnlock()
	if finalRooms != 0 {
		t.Fatalf("expected 0 rooms after hub.Shutdown, got %d", finalRooms)
	}
}
