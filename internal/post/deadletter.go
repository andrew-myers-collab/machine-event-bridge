package post

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Dead-letter reasons.
const (
	ReasonNotRetryable = "not_retryable"
	ReasonMaxAttempts  = "max_attempts"
	ReasonQueueFull    = "queue_full"
	ReasonShutdown     = "shutdown"
)

// Line is one dead-letter JSONL line.
type Line struct {
	Event     json.RawMessage `json:"event"`
	Attempts  int             `json:"attempts"`
	LastError string          `json:"last_error"`
	Reason    string          `json:"reason"`
	DeadAt    string          `json:"dead_at"`
}

// DeadLetter appends lines to a JSONL file.
type DeadLetter struct {
	Path string
	mu   sync.Mutex
}

// Write appends one line and syncs the file.
func (d *DeadLetter) Write(event []byte, attempts int, lastErr, reason string) error {
	line, err := json.Marshal(Line{Event: event, Attempts: attempts, LastError: lastErr,
		Reason: reason, DeadAt: time.Now().UTC().Format(time.RFC3339)})
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(d.Path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(d.Path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, err = f.Write(append(line, '\n'))
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// Replay posts each dead-letter line once more. Delivered lines are removed;
// the rest stay unchanged. The file is rewritten with a temp file, sync and rename.
// Do not run Replay while a bridge writes to the same file.
func Replay(ctx context.Context, path, url string, c *http.Client) (replayed, still int, err error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	var keep bytes.Buffer
	for _, line := range bytes.Split(data, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var dl Line
		var ev struct {
			EventID string `json:"event_id"`
		}
		if json.Unmarshal(line, &dl) == nil && json.Unmarshal(dl.Event, &ev) == nil && ev.EventID != "" {
			status, perr := Post(ctx, c, url, ev.EventID, dl.Event)
			if classify(status, perr) == delivered {
				replayed++
				continue
			}
		}
		still++
		keep.Write(line)
		keep.WriteByte('\n')
	}
	return replayed, still, rewrite(path, keep.Bytes())
}

func rewrite(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".dead-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(name, path)
	}
	if err != nil {
		os.Remove(name)
	}
	return err
}
