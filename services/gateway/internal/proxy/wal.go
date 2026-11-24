package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/sync-tool/gateway/internal/queue"
)

// WALRecord represents an event stored locally when queue dispatch fails.
type WALRecord struct {
	Timestamp      time.Time `json:"timestamp"`
	IdempotencyKey string    `json:"idempotency_key"`
	Payload        string    `json:"payload"`
}

// WAL provides durable disk persistence for failed queue deliveries.
type WAL interface {
	Write(idempotencyKey string, payload []byte) error
	Close() error
}

// LocalWAL implements WAL by appending records to an on-disk log file.
type LocalWAL struct {
	filePath string
	mu       sync.Mutex
	file     *os.File
}

// NewLocalWAL creates or opens a local WAL log file.
func NewLocalWAL(filePath string) (*LocalWAL, error) {
	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create WAL directory: %w", err)
	}

	f, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL file: %w", err)
	}

	return &LocalWAL{
		filePath: filePath,
		file:     f,
	}, nil
}

// Write appends an entry to the WAL file and fsyncs to disk.
func (w *LocalWAL) Write(idempotencyKey string, payload []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	rec := WALRecord{
		Timestamp:      time.Now().UTC(),
		IdempotencyKey: idempotencyKey,
		Payload:        string(payload),
	}

	line, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("failed to marshal WAL record: %w", err)
	}

	if _, err := w.file.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("failed to write to WAL: %w", err)
	}

	return w.file.Sync()
}

// Close flushes and closes the WAL file handle.
func (w *LocalWAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file != nil {
		return w.file.Close()
	}
	return nil
}

// Replay publishes previously persisted WAL records to pub and retains only records
// that still fail to publish, reopening the append handle afterward.
func (w *LocalWAL) Replay(ctx context.Context, pub queue.QueuePublisher) (int, error) {
	if pub == nil {
		return 0, fmt.Errorf("queue publisher is nil")
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file != nil {
		_ = w.file.Sync()
		_ = w.file.Close()
		w.file = nil
	}

	reopen := func() error {
		f, err := os.OpenFile(w.filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		if err != nil {
			return fmt.Errorf("failed to reopen WAL file: %w", err)
		}
		w.file = f
		return nil
	}

	rf, err := os.Open(w.filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, reopen()
		}
		_ = reopen()
		return 0, fmt.Errorf("failed to open WAL for replay: %w", err)
	}

	var remaining [][]byte
	replayed := 0
	var lastErr error

	scanner := bufio.NewScanner(rf)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		rawCopy := append([]byte(nil), line...)

		var rec WALRecord
		if err := json.Unmarshal(rawCopy, &rec); err != nil {
			remaining = append(remaining, rawCopy)
			lastErr = fmt.Errorf("invalid WAL record: %w", err)
			continue
		}

		var ev queue.StreamEvent
		if err := json.Unmarshal([]byte(rec.Payload), &ev); err != nil {
			remaining = append(remaining, rawCopy)
			lastErr = fmt.Errorf("invalid WAL event payload: %w", err)
			continue
		}

		if err := pub.PublishEvent(ctx, &ev); err != nil {
			remaining = append(remaining, rawCopy)
			lastErr = err
			continue
		}
		replayed++
	}
	if scanErr := scanner.Err(); scanErr != nil {
		lastErr = fmt.Errorf("WAL scan error: %w", scanErr)
	}
	_ = rf.Close()

	// Rewrite WAL with only un-replayed records via temp file + atomic rename.
	tmpPath := w.filePath + ".tmp"
	tf, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		_ = reopen()
		return replayed, fmt.Errorf("failed to rewrite WAL temp file: %w", err)
	}
	for _, line := range remaining {
		if _, err := tf.Write(append(line, '\n')); err != nil {
			_ = tf.Close()
			_ = reopen()
			return replayed, fmt.Errorf("failed to write WAL temp file: %w", err)
		}
	}
	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		_ = reopen()
		return replayed, fmt.Errorf("failed to sync WAL temp file: %w", err)
	}
	if err := tf.Close(); err != nil {
		_ = reopen()
		return replayed, fmt.Errorf("failed to close WAL temp file: %w", err)
	}
	if err := os.Rename(tmpPath, w.filePath); err != nil {
		_ = reopen()
		return replayed, fmt.Errorf("failed to replace WAL file: %w", err)
	}

	if err := reopen(); err != nil {
		return replayed, err
	}
	return replayed, lastErr
}
