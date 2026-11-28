package realtime

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

const (
	defaultPublishQueueSize = 1024
	defaultEvictQueueSize   = 256
	defaultRemoteUserTTL    = 90 * time.Second
	defaultSweepInterval    = 30 * time.Second
)

type localUserState struct {
	connCount int
	presence  PresenceUser
}

type remoteUserState struct {
	presence  PresenceUser
	expiresAt time.Time
}

type room struct {
	mu          sync.RWMutex
	deleted     bool
	clients     map[string]*Client
	localUsers  map[string]*localUserState
	remoteUsers map[string]*remoteUserState
}

func newRoom() *room {
	return &room{
		clients:     make(map[string]*Client),
		localUsers:  make(map[string]*localUserState),
		remoteUsers: make(map[string]*remoteUserState),
	}
}

func (rm *room) isEmptyLocked() bool {
	return len(rm.clients) == 0 && len(rm.remoteUsers) == 0
}

// Hub manages room-scoped (workspace_id, branch_id) real-time presence and broadcasts.
type Hub struct {
	instanceID string
	mu         sync.RWMutex
	rooms      map[RoomKey]*room

	pubMu     sync.RWMutex
	publisher PresencePublisher

	logger    *slog.Logger
	remoteTTL time.Duration

	publishQueue chan []byte
	evictQueue   chan *Client
	stopCh       chan struct{}
	stopOnce     sync.Once
	closed       atomic.Bool
	wg           sync.WaitGroup
}

// NewHub initializes a Hub and starts its async publish, eviction, and TTL sweep workers.
func NewHub(logger *slog.Logger) *Hub {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	h := &Hub{
		instanceID:   uuid.NewString(),
		rooms:        make(map[RoomKey]*room),
		logger:       logger,
		remoteTTL:    defaultRemoteUserTTL,
		publishQueue: make(chan []byte, defaultPublishQueueSize),
		evictQueue:   make(chan *Client, defaultEvictQueueSize),
		stopCh:       make(chan struct{}),
	}
	h.wg.Add(3)
	go h.publishWorker()
	go h.evictWorker()
	go h.sweepWorker()
	return h
}

// InstanceID returns the unique gateway instance identifier used for ws:presence echo deduplication.
func (h *Hub) InstanceID() string {
	return h.instanceID
}

// SetPresencePublisher attaches a PresencePublisher (such as PubSubBridge) for cross-gateway ws:presence fan-out.
func (h *Hub) SetPresencePublisher(p PresencePublisher) {
	h.pubMu.Lock()
	h.publisher = p
	h.pubMu.Unlock()
}

// SetRemoteUserTTL overrides the remote presence TTL (primarily for unit tests).
func (h *Hub) SetRemoteUserTTL(ttl time.Duration) {
	if ttl > 0 {
		h.mu.Lock()
		h.remoteTTL = ttl
		h.mu.Unlock()
	}
}

func (h *Hub) getPublisher() PresencePublisher {
	h.pubMu.RLock()
	p := h.publisher
	h.pubMu.RUnlock()
	return p
}

func (h *Hub) getRoom(key RoomKey) *room {
	h.mu.RLock()
	rm := h.rooms[key]
	h.mu.RUnlock()
	return rm
}

func (h *Hub) getOrCreateRoom(key RoomKey) *room {
	h.mu.RLock()
	rm := h.rooms[key]
	h.mu.RUnlock()
	if rm != nil {
		return rm
	}

	h.mu.Lock()
	if h.closed.Load() {
		h.mu.Unlock()
		return nil
	}
	rm = h.rooms[key]
	if rm == nil {
		rm = newRoom()
		h.rooms[key] = rm
	}
	h.mu.Unlock()
	return rm
}

func (h *Hub) maybeDeleteRoom(key RoomKey, rm *room) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.rooms[key] != rm {
		return
	}
	rm.mu.Lock()
	if rm.isEmptyLocked() {
		rm.deleted = true
		delete(h.rooms, key)
	}
	rm.mu.Unlock()
}

// Register adds a client to its (WorkspaceID, BranchID) room, delivers PRESENCE_STATE to the client,
// and emits PRESENCE_JOIN if this is the user's first active tab/connection in the room.
func (h *Hub) Register(c *Client) {
	if c == nil {
		return
	}

	key := RoomKey{WorkspaceID: c.WorkspaceID, BranchID: c.BranchID}
	var rm *room
	for {
		if h.closed.Load() {
			c.Close()
			return
		}
		rm = h.getOrCreateRoom(key)
		if rm == nil {
			c.Close()
			return
		}
		rm.mu.Lock()
		if h.closed.Load() {
			rm.mu.Unlock()
			c.Close()
			return
		}
		if !rm.deleted {
			break
		}
		rm.mu.Unlock()
	}

	now := time.Now()
	nowMs := now.UnixMilli()

	var (
		isFirstTab    bool
		joinedPres    PresenceUser
		snapshotUsers []PresenceUser
	)

	rm.clients[c.ID] = c
	lu, exists := rm.localUsers[c.User.ID]
	if !exists {
		pres := c.Presence()
		pres.UpdatedAtMs = nowMs
		rm.localUsers[c.User.ID] = &localUserState{
			connCount: 1,
			presence:  pres,
		}
		joinedPres = pres
		isFirstTab = true
	} else {
		lu.connCount++
		lu.presence.Login = c.User.Login
		lu.presence.Name = c.User.Name
		lu.presence.AvatarURL = c.User.AvatarURL
		lu.presence.UpdatedAtMs = nowMs
		joinedPres = lu.presence
		isFirstTab = false
	}

	// Build merged deduplicated presence roster for PRESENCE_STATE.
	merged := make(map[string]PresenceUser, len(rm.localUsers)+len(rm.remoteUsers))
	for uid, state := range rm.localUsers {
		merged[uid] = state.presence
	}
	for k, rstate := range rm.remoteUsers {
		if now.After(rstate.expiresAt) {
			delete(rm.remoteUsers, k)
			continue
		}
		if prev, ok := merged[rstate.presence.UserID]; !ok || rstate.presence.UpdatedAtMs > prev.UpdatedAtMs {
			merged[rstate.presence.UserID] = rstate.presence
		}
	}
	snapshotUsers = make([]PresenceUser, 0, len(merged))
	for _, u := range merged {
		snapshotUsers = append(snapshotUsers, u)
	}
	sort.Slice(snapshotUsers, func(i, j int) bool {
		return snapshotUsers[i].UserID < snapshotUsers[j].UserID
	})

	// Enqueue PRESENCE_STATE before releasing rm.mu so no concurrent broadcastRoom
	// can overtake the client's initial state snapshot.
	stateEvent := PresenceStateEvent{
		Type:        EventPresenceState,
		WorkspaceID: c.WorkspaceID,
		BranchID:    c.BranchID,
		Users:       snapshotUsers,
		TimestampMs: nowMs,
	}
	var stateFull bool
	if stateBytes, err := json.Marshal(stateEvent); err == nil {
		stateFull = c.trySend(stateBytes) == sendFull
	}
	rm.mu.Unlock()

	if stateFull {
		h.scheduleEvict(c)
	}

	if isFirstTab {
		joinEv := PresenceEvent{
			Type:          EventPresenceJoin,
			WorkspaceID:   c.WorkspaceID,
			BranchID:      c.BranchID,
			UserID:        joinedPres.UserID,
			Login:         joinedPres.Login,
			Name:          joinedPres.Name,
			AvatarURL:     joinedPres.AvatarURL,
			X:             joinedPres.X,
			Y:             joinedPres.Y,
			FocusedNodeID: joinedPres.FocusedNodeID,
			TimestampMs:   nowMs,
		}
		if localBytes, err := json.Marshal(joinEv); err == nil {
			h.broadcastRoom(key, localBytes, c, false)
		}
		joinEv.InstanceID = h.instanceID
		if redisBytes, err := json.Marshal(joinEv); err == nil {
			h.enqueuePublish(redisBytes)
		}
	}
}

// Unregister removes a client from its room and emits PRESENCE_LEAVE only when the user's last connection closes.
func (h *Hub) Unregister(c *Client) {
	if c == nil {
		return
	}
	c.Close()

	key := RoomKey{WorkspaceID: c.WorkspaceID, BranchID: c.BranchID}
	rm := h.getRoom(key)
	if rm == nil {
		return
	}

	var (
		removed    bool
		isLastTab  bool
		roomEmpty  bool
		leftPres   PresenceUser
		nowMs      = time.Now().UnixMilli()
	)

	rm.mu.Lock()
	if _, ok := rm.clients[c.ID]; ok {
		removed = true
		delete(rm.clients, c.ID)
		if lu, exists := rm.localUsers[c.User.ID]; exists {
			lu.connCount--
			leftPres = lu.presence
			if lu.connCount <= 0 {
				delete(rm.localUsers, c.User.ID)
				isLastTab = true
			}
		}
	}
	roomEmpty = rm.isEmptyLocked()
	rm.mu.Unlock()

	if !removed {
		return
	}
	if roomEmpty {
		h.maybeDeleteRoom(key, rm)
	}

	if isLastTab {
		leaveEv := PresenceEvent{
			Type:          EventPresenceLeave,
			WorkspaceID:   c.WorkspaceID,
			BranchID:      c.BranchID,
			UserID:        leftPres.UserID,
			Login:         leftPres.Login,
			Name:          leftPres.Name,
			AvatarURL:     leftPres.AvatarURL,
			X:             leftPres.X,
			Y:             leftPres.Y,
			FocusedNodeID: leftPres.FocusedNodeID,
			TimestampMs:   nowMs,
		}
		if localBytes, err := json.Marshal(leaveEv); err == nil {
			h.broadcastRoom(key, localBytes, nil, false)
		}
		leaveEv.InstanceID = h.instanceID
		if redisBytes, err := json.Marshal(leaveEv); err == nil {
			h.enqueuePublish(redisBytes)
		}
	}
}

// HandleCursorMove updates server-tracked cursor coordinates and broadcasts CURSOR_MOVE
// locally in memory before asynchronously publishing to ws:presence.
func (h *Hub) HandleCursorMove(c *Client, x, y float64, focusedNodeID string) {
	if c == nil || h.closed.Load() {
		return
	}
	nowMs := time.Now().UnixMilli()
	pres := c.UpdateCursor(x, y, focusedNodeID, nowMs)

	key := RoomKey{WorkspaceID: c.WorkspaceID, BranchID: c.BranchID}
	if rm := h.getRoom(key); rm != nil {
		rm.mu.Lock()
		if _, ok := rm.clients[c.ID]; ok {
			if lu, exists := rm.localUsers[c.User.ID]; exists {
				lu.presence = pres
			}
		}
		rm.mu.Unlock()
	}

	ev := PresenceEvent{
		Type:          EventCursorMove,
		WorkspaceID:   c.WorkspaceID,
		BranchID:      c.BranchID,
		UserID:        pres.UserID,
		Login:         pres.Login,
		Name:          pres.Name,
		AvatarURL:     pres.AvatarURL,
		X:             pres.X,
		Y:             pres.Y,
		FocusedNodeID: pres.FocusedNodeID,
		TimestampMs:   nowMs,
	}
	if localBytes, err := json.Marshal(ev); err == nil {
		h.broadcastRoom(key, localBytes, c, true)
	}
	ev.InstanceID = h.instanceID
	if redisBytes, err := json.Marshal(ev); err == nil {
		h.enqueuePublish(redisBytes)
	}
}

// BroadcastRoom fans out a pre-marshaled JSON payload to all clients in (workspaceID, branchID).
// Slow consumers whose bounded send buffer is full are evicted asynchronously so healthy clients are never stalled.
func (h *Hub) BroadcastRoom(workspaceID, branchID string, rawJSON []byte, exclude *Client) {
	h.broadcastRoom(RoomKey{WorkspaceID: workspaceID, BranchID: branchID}, rawJSON, exclude, false)
}

func (h *Hub) broadcastRoom(key RoomKey, rawJSON []byte, exclude *Client, ephemeral bool) {
	if h.closed.Load() || len(rawJSON) == 0 {
		return
	}
	rm := h.getRoom(key)
	if rm == nil {
		return
	}

	var toEvict []*Client
	rm.mu.RLock()
	for _, c := range rm.clients {
		if c == exclude {
			continue
		}
		switch c.trySend(rawJSON) {
		case sendOK:
			if ephemeral {
				c.cursorDrops.Store(0)
			}
		case sendFull:
			if ephemeral {
				if c.cursorDrops.Add(1) >= maxConsecutiveCursorDrops {
					toEvict = append(toEvict, c)
				}
			} else {
				toEvict = append(toEvict, c)
			}
		case sendClosed:
			toEvict = append(toEvict, c)
		}
	}
	rm.mu.RUnlock()

	for _, c := range toEvict {
		h.scheduleEvict(c)
	}
}

// HandleRemotePresence applies a ws:presence event received from Redis Pub/Sub.
// Events originating from this hub's own InstanceID are discarded to prevent echo loops.
func (h *Hub) HandleRemotePresence(raw []byte) {
	if h.closed.Load() || len(raw) == 0 {
		return
	}
	var ev PresenceEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		h.logger.Warn("ignoring malformed ws:presence payload", "err", err)
		return
	}
	if ev.InstanceID != "" && ev.InstanceID == h.instanceID {
		return
	}
	if ev.WorkspaceID == "" || ev.BranchID == "" || ev.UserID == "" {
		h.logger.Warn("ignoring incomplete ws:presence payload", "type", ev.Type)
		return
	}
	switch ev.Type {
	case EventPresenceJoin, EventPresenceLeave, EventCursorMove:
	default:
		h.logger.Warn("ignoring unknown ws:presence event type", "type", ev.Type)
		return
	}

	key := RoomKey{WorkspaceID: ev.WorkspaceID, BranchID: ev.BranchID}
	remoteKey := ev.InstanceID + ":" + ev.UserID
	if ev.InstanceID == "" {
		remoteKey = "remote:" + ev.UserID
	}

	h.mu.RLock()
	ttl := h.remoteTTL
	h.mu.RUnlock()

	if ev.Type == EventPresenceLeave {
		if rm := h.getRoom(key); rm != nil {
			rm.mu.Lock()
			delete(rm.remoteUsers, remoteKey)
			empty := rm.isEmptyLocked()
			rm.mu.Unlock()
			if empty {
				h.maybeDeleteRoom(key, rm)
			}
		}
	} else {
		var rm *room
		for {
			if h.closed.Load() {
				return
			}
			rm = h.getOrCreateRoom(key)
			if rm == nil {
				return
			}
			rm.mu.Lock()
			if h.closed.Load() {
				rm.mu.Unlock()
				return
			}
			if !rm.deleted {
				break
			}
			rm.mu.Unlock()
		}
		rm.remoteUsers[remoteKey] = &remoteUserState{
			presence: PresenceUser{
				UserID:        ev.UserID,
				Login:         ev.Login,
				Name:          ev.Name,
				AvatarURL:     ev.AvatarURL,
				X:             ev.X,
				Y:             ev.Y,
				FocusedNodeID: ev.FocusedNodeID,
				UpdatedAtMs:   ev.TimestampMs,
			},
			expiresAt: time.Now().Add(ttl),
		}
		rm.mu.Unlock()
	}

	// Strip instance_id before fanning out locally; never re-publish to Redis.
	ev.InstanceID = ""
	if localBytes, err := json.Marshal(ev); err == nil {
		h.broadcastRoom(key, localBytes, nil, ev.Type == EventCursorMove)
	}
}

// SweepExpiredRemote removes stale remote presence entries whose TTL has elapsed.
func (h *Hub) SweepExpiredRemote(now time.Time) int {
	type roomRef struct {
		key RoomKey
		rm  *room
	}
	h.mu.RLock()
	refs := make([]roomRef, 0, len(h.rooms))
	for k, rm := range h.rooms {
		refs = append(refs, roomRef{key: k, rm: rm})
	}
	h.mu.RUnlock()

	swept := 0
	for _, ref := range refs {
		ref.rm.mu.Lock()
		for k, rstate := range ref.rm.remoteUsers {
			if now.After(rstate.expiresAt) {
				delete(ref.rm.remoteUsers, k)
				swept++
			}
		}
		empty := ref.rm.isEmptyLocked()
		ref.rm.mu.Unlock()
		if empty {
			h.maybeDeleteRoom(ref.key, ref.rm)
		}
	}
	return swept
}

// RoomClientCount returns the number of active local connections in a room (useful for diagnostics/tests).
func (h *Hub) RoomClientCount(workspaceID, branchID string) int {
	rm := h.getRoom(RoomKey{WorkspaceID: workspaceID, BranchID: branchID})
	if rm == nil {
		return 0
	}
	rm.mu.RLock()
	n := len(rm.clients)
	rm.mu.RUnlock()
	return n
}

func (h *Hub) scheduleEvict(c *Client) {
	if c == nil {
		return
	}
	c.evictOnce.Do(func() {
		c.Close()
		select {
		case <-h.stopCh:
			return
		case h.evictQueue <- c:
		default:
			go h.Unregister(c)
		}
	})
}

func (h *Hub) enqueuePublish(payload []byte) {
	if h.closed.Load() || len(payload) == 0 || h.getPublisher() == nil {
		return
	}
	select {
	case <-h.stopCh:
		return
	case h.publishQueue <- payload:
	default:
		h.logger.Warn("dropping ws:presence publish because async queue is full")
	}
}

func (h *Hub) publishWorker() {
	defer h.wg.Done()
	for {
		select {
		case <-h.stopCh:
			return
		case payload := <-h.publishQueue:
			pub := h.getPublisher()
			if pub == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			if err := pub.PublishPresence(ctx, payload); err != nil {
				h.logger.Warn("failed to publish ws:presence event", "err", err)
			}
			cancel()
		}
	}
}

func (h *Hub) evictWorker() {
	defer h.wg.Done()
	for {
		select {
		case <-h.stopCh:
			return
		case c := <-h.evictQueue:
			h.Unregister(c)
		}
	}
}

func (h *Hub) sweepWorker() {
	defer h.wg.Done()
	ticker := time.NewTicker(defaultSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-h.stopCh:
			return
		case now := <-ticker.C:
			h.SweepExpiredRemote(now)
		}
	}
}

// Close immediately closes all clients and stops background workers.
func (h *Hub) Close() {
	_ = h.Shutdown(context.Background())
}

// Shutdown marks the hub closed, disconnects all clients, and waits for workers up to ctx.Done().
func (h *Hub) Shutdown(ctx context.Context) error {
	h.closed.Store(true)

	h.mu.Lock()
	rooms := make([]*room, 0, len(h.rooms))
	for k, rm := range h.rooms {
		rooms = append(rooms, rm)
		delete(h.rooms, k)
	}
	h.mu.Unlock()

	for _, rm := range rooms {
		rm.mu.Lock()
		for _, c := range rm.clients {
			c.Close()
		}
		clear(rm.clients)
		clear(rm.localUsers)
		clear(rm.remoteUsers)
		rm.deleted = true
		rm.mu.Unlock()
	}

	h.stopOnce.Do(func() {
		close(h.stopCh)
	})

	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
