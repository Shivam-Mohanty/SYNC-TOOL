package realtime

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sync-tool/gateway/internal/auth"
)

const (
	defaultSendQueueSize      = 256
	maxConsecutiveCursorDrops = 32
)

type sendStatus int

const (
	sendOK sendStatus = iota
	sendFull
	sendClosed
)

// Client represents a single connected WebSocket or SSE session in a room.
// Its send channel is never closed; lifecycle termination is signaled exclusively
// via the done channel closed once through closeOnce.
type Client struct {
	ID          string
	WorkspaceID string
	BranchID    string
	User        auth.UserProfile

	send         chan []byte
	done         chan struct{}
	closeOnce    sync.Once
	evictOnce    sync.Once
	cursorDrops  atomic.Int32
	lastActiveMs atomic.Int64

	mu       sync.RWMutex
	presence PresenceUser
}

// NewClient constructs a Client bound to verified server-side workspace, branch, and user metadata.
func NewClient(wsID, branchID string, user auth.UserProfile, queueSize int) *Client {
	if queueSize <= 0 {
		queueSize = defaultSendQueueSize
	}
	nowMs := time.Now().UnixMilli()
	c := &Client{
		ID:          uuid.NewString(),
		WorkspaceID: wsID,
		BranchID:    branchID,
		User:        user,
		send:        make(chan []byte, queueSize),
		done:        make(chan struct{}),
		presence: PresenceUser{
			UserID:      user.ID,
			Login:       user.Login,
			Name:        user.Name,
			AvatarURL:   user.AvatarURL,
			UpdatedAtMs: nowMs,
		},
	}
	c.lastActiveMs.Store(nowMs)
	return c
}

// TrySend attempts a non-blocking enqueue onto the client's bounded outbound queue.
func (c *Client) TrySend(msg []byte) bool {
	return c.trySend(msg) == sendOK
}

func (c *Client) trySend(msg []byte) sendStatus {
	select {
	case <-c.done:
		return sendClosed
	default:
	}
	select {
	case <-c.done:
		return sendClosed
	case c.send <- msg:
		return sendOK
	default:
		return sendFull
	}
}

// Close marks the client as closed without closing c.send, preventing concurrent send panics.
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.done)
	})
}

// Done returns a channel that is closed when the client disconnects or is evicted.
func (c *Client) Done() <-chan struct{} {
	return c.done
}

// SendChan returns the read-only outbound message channel for the client pump.
func (c *Client) SendChan() <-chan []byte {
	return c.send
}

// TouchHeartbeat updates the client's last observed activity timestamp.
func (c *Client) TouchHeartbeat(nowMs int64) {
	c.lastActiveMs.Store(nowMs)
	c.mu.Lock()
	c.presence.UpdatedAtMs = nowMs
	c.mu.Unlock()
}

// LastActiveMs returns the last recorded activity timestamp in Unix milliseconds.
func (c *Client) LastActiveMs() int64 {
	return c.lastActiveMs.Load()
}

// Presence returns a copy of the client's current presence snapshot.
func (c *Client) Presence() PresenceUser {
	c.mu.RLock()
	p := c.presence
	c.mu.RUnlock()
	return p
}

// UpdateCursor updates the client's cursor coordinates and focused node using verified identity fields.
func (c *Client) UpdateCursor(x, y float64, focusedNodeID string, nowMs int64) PresenceUser {
	c.lastActiveMs.Store(nowMs)
	c.mu.Lock()
	c.presence.X = x
	c.presence.Y = y
	c.presence.FocusedNodeID = focusedNodeID
	c.presence.UpdatedAtMs = nowMs
	p := c.presence
	c.mu.Unlock()
	return p
}
