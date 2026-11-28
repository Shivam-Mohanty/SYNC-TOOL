package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/sync-tool/gateway/internal/auth"
	"github.com/sync-tool/gateway/internal/queue"
)

const (
	maxIngestChunkChars = 8000
	maxIngestBatchChars = 18000
)

type BranchResolver interface {
	ResolveBranchID(ctx context.Context, workspaceID, branch string) (string, error)
}

type IngestTurn struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type IngestRequest struct {
	Branch     string       `json:"branch"`
	Title      string       `json:"title"`
	SourceType string       `json:"source_type"`
	Content    string       `json:"content"`
	Turns      []IngestTurn `json:"turns"`
}

type IngestHandler struct {
	branchResolver BranchResolver
	publisher      queue.QueuePublisher
}

func NewIngestHandler(branchResolver BranchResolver, publisher queue.QueuePublisher) *IngestHandler {
	return &IngestHandler{
		branchResolver: branchResolver,
		publisher:      publisher,
	}
}

func normalizeSourceType(raw string) (string, bool) {
	st := strings.ToLower(strings.TrimSpace(raw))
	if st == "" {
		return "transcript", true
	}
	switch st {
	case "transcript", "design_doc", "rfc":
		return st, true
	default:
		return "", false
	}
}

func normalizeIngestRole(raw string) string {
	r := strings.ToLower(strings.TrimSpace(raw))
	// NEVER allow "system" turns; minimizer.py drops role=="system".
	if r == "assistant" {
		return "assistant"
	}
	return "user"
}

func chunkText(text string, maxChars int) []string {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	if maxChars <= 0 {
		maxChars = maxIngestChunkChars
	}
	if utf8.RuneCountInString(text) <= maxChars {
		return []string{text}
	}

	paragraphs := strings.Split(text, "\n\n")
	var chunks []string
	var cur strings.Builder

	flush := func() {
		if cur.Len() > 0 {
			s := strings.TrimSpace(cur.String())
			if s != "" {
				chunks = append(chunks, s)
			}
			cur.Reset()
		}
	}

	appendPiece := func(piece string, sep string) {
		piece = strings.TrimSpace(piece)
		if piece == "" {
			return
		}
		if utf8.RuneCountInString(piece) > maxChars {
			flush()
			runes := []rune(piece)
			for i := 0; i < len(runes); i += maxChars {
				end := i + maxChars
				if end > len(runes) {
					end = len(runes)
				}
				if s := strings.TrimSpace(string(runes[i:end])); s != "" {
					chunks = append(chunks, s)
				}
			}
			return
		}
		sepRunes := 0
		if cur.Len() > 0 {
			sepRunes = utf8.RuneCountInString(sep)
		}
		if utf8.RuneCountInString(cur.String())+sepRunes+utf8.RuneCountInString(piece) > maxChars {
			flush()
		}
		if cur.Len() > 0 {
			cur.WriteString(sep)
		}
		cur.WriteString(piece)
	}

	for _, p := range paragraphs {
		if utf8.RuneCountInString(p) > maxChars {
			lines := strings.Split(p, "\n")
			for _, ln := range lines {
				appendPiece(ln, "\n")
			}
			continue
		}
		appendPiece(p, "\n\n")
	}
	flush()
	return chunks
}

func (h *IngestHandler) Ingest(w http.ResponseWriter, r *http.Request) {
	wsID, ok := auth.WorkspaceIDFromContext(r.Context())
	if !ok {
		wsID = strings.TrimSpace(chi.URLParam(r, "ws"))
	}
	actorID, ok := auth.UserIDFromContext(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "missing authenticated user")
		return
	}
	if h.branchResolver == nil || h.publisher == nil {
		writeError(w, http.StatusServiceUnavailable, "ingestion pipeline not configured")
		return
	}

	var req IngestRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 2*1024*1024)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	sourceType, validType := normalizeSourceType(req.SourceType)
	if !validType {
		writeError(w, http.StatusBadRequest, "invalid source_type: must be transcript, design_doc, or rfc")
		return
	}

	branch := strings.TrimSpace(req.Branch)
	if branch == "" {
		branch = "main"
	}

	branchID, err := h.branchResolver.ResolveBranchID(r.Context(), wsID, branch)
	if err != nil {
		if errors.Is(err, auth.ErrBranchNotFound) {
			writeError(w, http.StatusNotFound, "branch not found")
			return
		}
		if errors.Is(err, auth.ErrDBNotConfigured) {
			writeError(w, http.StatusServiceUnavailable, "database not configured")
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to resolve branch")
		return
	}

	title := strings.TrimSpace(req.Title)
	displayTitle := title
	if displayTitle == "" {
		displayTitle = "Manual import"
	}
	if titleRunes := []rune(displayTitle); len(titleRunes) > 200 {
		displayTitle = string(titleRunes[:200])
	}
	samplePrefix := fmt.Sprintf("[%s] %s (part 9999/9999)\n\n", sourceType, displayTitle)
	maxChunkBodyChars := maxIngestChunkChars - utf8.RuneCountInString(samplePrefix)
	if maxChunkBodyChars < 1000 {
		maxChunkBodyChars = 1000
	}

	type rawIngestChunk struct {
		role    string
		content string
	}
	var rawChunks []rawIngestChunk
	if len(req.Turns) > 0 {
		for _, t := range req.Turns {
			text := strings.TrimSpace(t.Content)
			if text == "" {
				continue
			}
			role := normalizeIngestRole(t.Role)
			for _, chunk := range chunkText(text, maxChunkBodyChars) {
				rawChunks = append(rawChunks, rawIngestChunk{
					role:    role,
					content: chunk,
				})
			}
		}
	} else {
		body := strings.TrimSpace(req.Content)
		if body != "" {
			for _, chunk := range chunkText(body, maxChunkBodyChars) {
				rawChunks = append(rawChunks, rawIngestChunk{
					role:    "user",
					content: chunk,
				})
			}
		}
	}

	if len(rawChunks) == 0 {
		writeError(w, http.StatusBadRequest, "content or non-empty turns required")
		return
	}

	totalChunks := len(rawChunks)
	turns := make([]queue.Turn, 0, totalChunks)
	for i, item := range rawChunks {
		var prefix string
		if totalChunks > 1 {
			prefix = fmt.Sprintf("[%s] %s (part %d/%d)\n\n", sourceType, displayTitle, i+1, totalChunks)
		} else {
			prefix = fmt.Sprintf("[%s] %s\n\n", sourceType, displayTitle)
		}
		turns = append(turns, queue.Turn{
			Role:      item.role,
			Content:   prefix + item.content,
			Timestamp: 0, // Omitted in JSON so minimizer.py treats as float("inf")
		})
	}

	type ingestBatch struct {
		turns []queue.Turn
		chars int
	}
	var batches []ingestBatch
	var curBatch []queue.Turn
	curChars := 0
	for _, t := range turns {
		tChars := utf8.RuneCountInString(t.Content)
		if len(curBatch) > 0 && curChars+tChars > maxIngestBatchChars {
			batches = append(batches, ingestBatch{turns: curBatch, chars: curChars})
			curBatch = nil
			curChars = 0
		}
		curBatch = append(curBatch, t)
		curChars += tChars
	}
	if len(curBatch) > 0 {
		batches = append(batches, ingestBatch{turns: curBatch, chars: curChars})
	}

	transcriptIDs := make([]string, 0, len(batches))
	var firstTranscriptID, firstIdemKey string
	for i, batch := range batches {
		transcriptID := uuid.NewString()
		idemKey := fmt.Sprintf("manual:%s:%s:%s", wsID, branchID, transcriptID)
		if i == 0 {
			firstTranscriptID = transcriptID
			firstIdemKey = idemKey
		}
		transcriptIDs = append(transcriptIDs, transcriptID)

		event := &queue.StreamEvent{
			IdempotencyKey: idemKey,
			WorkspaceID:    wsID,
			BranchID:       branchID,
			TranscriptID:   transcriptID,
			ActorID:        actorID,
			Provider:       "manual",
			Model:          "manual-import",
			Turns:          batch.turns,
			Usage: queue.Usage{
				PromptTokens:     batch.chars / 4,
				CompletionTokens: 0,
			},
			CompletedAtMs: time.Now().UnixMilli(),
		}

		if err := h.publisher.EnqueueWithRetry(r.Context(), event, 3); err != nil {
			writeError(w, http.StatusServiceUnavailable, "failed to enqueue ingestion event")
			return
		}
	}

	writeJSON(w, http.StatusAccepted, map[string]any{
		"accepted":        true,
		"transcript_id":   firstTranscriptID,
		"branch_id":       branchID,
		"idempotency_key": firstIdemKey,
		"batches":         len(batches),
		"transcript_ids":  transcriptIDs,
	})
}
