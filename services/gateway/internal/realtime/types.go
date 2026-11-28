package realtime

import "context"

// Outbound and inbound WebSocket / SSE / PubSub event types.
const (
	EventPresenceState          = "PRESENCE_STATE"
	EventPresenceJoin           = "PRESENCE_JOIN"
	EventPresenceLeave          = "PRESENCE_LEAVE"
	EventCursorMove             = "CURSOR_MOVE"
	EventMutationCommitted      = "MUTATION_COMMITTED"
	EventBranchCacheInvalidated = "BRANCH_CACHE_INVALIDATED"
	EventPing                   = "PING"
	EventPong                   = "PONG"
)

// Redis Pub/Sub channel names.
const (
	ChannelMutations         = "liveblocks:mutations"
	ChannelBranchInvalidated = "branch:invalidated"
	ChannelPresence          = "ws:presence"
)

// RoomKey scopes real-time presence and broadcasts to a workspace and branch pair.
type RoomKey struct {
	WorkspaceID string
	BranchID    string
}

// PresenceUser represents a user's live presence and cursor state in a room.
type PresenceUser struct {
	UserID        string  `json:"user_id"`
	Login         string  `json:"login"`
	Name          string  `json:"name"`
	AvatarURL     string  `json:"avatar_url"`
	X             float64 `json:"x"`
	Y             float64 `json:"y"`
	FocusedNodeID string  `json:"focused_node_id,omitempty"`
	UpdatedAtMs   int64   `json:"updated_at_ms"`
}

// PresenceStateEvent is sent to a newly joined client with the full room roster.
type PresenceStateEvent struct {
	Type        string         `json:"type"`
	WorkspaceID string         `json:"workspace_id"`
	BranchID    string         `json:"branch_id"`
	Users       []PresenceUser `json:"users"`
	TimestampMs int64          `json:"timestamp_ms"`
}

// PresenceEvent represents PRESENCE_JOIN, PRESENCE_LEAVE, or CURSOR_MOVE.
type PresenceEvent struct {
	Type          string  `json:"type"`
	InstanceID    string  `json:"instance_id,omitempty"`
	WorkspaceID   string  `json:"workspace_id"`
	BranchID      string  `json:"branch_id"`
	UserID        string  `json:"user_id"`
	Login         string  `json:"login"`
	Name          string  `json:"name"`
	AvatarURL     string  `json:"avatar_url"`
	X             float64 `json:"x"`
	Y             float64 `json:"y"`
	FocusedNodeID string  `json:"focused_node_id,omitempty"`
	TimestampMs   int64   `json:"timestamp_ms"`
}

// MutationCommittedEvent is relayed from Redis channel liveblocks:mutations.
type MutationCommittedEvent struct {
	Type            string `json:"type"`
	WorkspaceID     string `json:"workspace_id"`
	BranchID        string `json:"branch_id"`
	MutationVersion int64  `json:"mutation_version"`
	NodesWritten    int    `json:"nodes_written"`
	EdgesWritten    int    `json:"edges_written"`
	TimestampMs     int64  `json:"timestamp_ms"`
}

// BranchCacheInvalidatedEvent is relayed from Redis channel branch:invalidated.
type BranchCacheInvalidatedEvent struct {
	Type            string `json:"type"`
	Event           string `json:"event"`
	WorkspaceID     string `json:"workspace_id"`
	BranchID        string `json:"branch_id"`
	MutationVersion int64  `json:"mutation_version"`
	TimestampMs     int64  `json:"timestamp_ms"`
}

// InboundWSFrame represents the strictly allowlisted fields accepted from client WS frames.
type InboundWSFrame struct {
	Type          string  `json:"type"`
	X             float64 `json:"x"`
	Y             float64 `json:"y"`
	FocusedNodeID string  `json:"focused_node_id,omitempty"`
}

// PongEvent is sent directly to the sender of an inbound JSON PING frame.
type PongEvent struct {
	Type        string `json:"type"`
	TimestampMs int64  `json:"timestamp_ms"`
}

// PresencePublisher publishes local presence events to peer gateways (e.g. via Redis Pub/Sub).
type PresencePublisher interface {
	PublishPresence(ctx context.Context, payload []byte) error
}

// PubSubMessage represents a message received from a Pub/Sub channel.
type PubSubMessage struct {
	Channel string
	Payload string
}

// PubSubSubscription represents an active Pub/Sub subscription stream.
type PubSubSubscription interface {
	Channel() <-chan PubSubMessage
	Close() error
}

// PubSubBackend abstracts Redis Pub/Sub for production and unit testing.
type PubSubBackend interface {
	Subscribe(ctx context.Context, channels ...string) (PubSubSubscription, error)
	Publish(ctx context.Context, channel string, payload []byte) error
}
