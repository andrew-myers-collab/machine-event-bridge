// Package post sends events to the HTTP intake with retry and a dead-letter file.
package post

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

// Event is the JSON body sent to the intake.
type Event struct {
	EventID   string   `json:"event_id"`
	EventType string   `json:"event_type"`
	Device    string   `json:"device"`
	Point     string   `json:"point,omitempty"`
	Old       any      `json:"old,omitempty"` // float64, or nil for none, NaN or Inf
	New       any      `json:"new,omitempty"`
	Raw       []uint16 `json:"raw,omitempty"`
	TS        string   `json:"ts"`
	Seq       int64    `json:"seq"`
}

// Outcome reports one delivery attempt, or the end of an event.
type Outcome struct {
	Event     Event
	Attempt   int
	Status    int   // HTTP status, 0 if no answer
	Err       error // network error, or dead-letter write error
	RetryIn   time.Duration
	Delivered bool
	Dead      string // dead-letter reason, "" if not dead
	LastError string // set when Dead != ""
}

// String gives one log line.
func (o Outcome) String() string {
	switch {
	case o.Delivered:
		return fmt.Sprintf("delivered %s HTTP %d attempt %d", o.Event.EventID, o.Status, o.Attempt)
	case o.Dead != "":
		s := fmt.Sprintf("DEAD %s reason %s attempts %d last_error %q", o.Event.EventID, o.Dead, o.Attempt, o.LastError)
		if o.Err != nil {
			s += fmt.Sprintf(" DEAD-LETTER WRITE FAILED: %v", o.Err)
		}
		return s
	default:
		return fmt.Sprintf("retry %s attempt %d failed (%s), retry in %s", o.Event.EventID, o.Attempt, describe(o.Status, o.Err), o.RetryIn)
	}
}

// Options configure a Sender.
type Options struct {
	URL         string
	Client      *http.Client
	MaxAttempts int
	RetryBase   time.Duration
	RetryMax    time.Duration
	MaxQueue    int
	DeadLetter  *DeadLetter
	Rand        func() float64 // random in [0,1); nil uses math/rand/v2
	OnOutcome   func(Outcome)  // called from the sender goroutine
}

// Stats counts what the sender did.
type Stats struct {
	Events, Delivered, Retries, Dead int
}

// Sender is one FIFO sender with a bounded in-memory queue.
type Sender struct {
	opt   Options
	wake  chan struct{}
	mu    sync.Mutex
	queue []Event
	busy  bool
	stats Stats
}

// NewSender makes a Sender. Call Run in one goroutine.
func NewSender(opt Options) *Sender {
	if opt.Client == nil {
		opt.Client = &http.Client{Timeout: 5 * time.Second}
	}
	if opt.MaxAttempts < 1 {
		opt.MaxAttempts = 1
	}
	if opt.MaxQueue < 1 {
		opt.MaxQueue = 1
	}
	if opt.Rand == nil {
		opt.Rand = rand.Float64
	}
	return &Sender{opt: opt, wake: make(chan struct{}, 1)}
}

// Enqueue adds an event. A full queue sends the event to the dead-letter file.
func (s *Sender) Enqueue(ev Event) {
	s.mu.Lock()
	s.stats.Events++
	if len(s.queue) >= s.opt.MaxQueue {
		s.mu.Unlock()
		s.dead(Outcome{Event: ev}, ReasonQueueFull, "queue full")
		return
	}
	s.queue = append(s.queue, ev)
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Pending counts queued events plus the one in delivery.
func (s *Sender) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.queue)
	if s.busy {
		n++
	}
	return n
}

// Stats returns a copy of the counters.
func (s *Sender) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// Run delivers events until ctx ends. Then it writes all queued events to the dead-letter file.
func (s *Sender) Run(ctx context.Context) {
	for {
		s.mu.Lock()
		if ctx.Err() != nil {
			rest := s.queue
			s.queue = nil
			s.mu.Unlock()
			for _, ev := range rest {
				s.dead(Outcome{Event: ev}, ReasonShutdown, "shutdown before delivery")
			}
			return
		}
		if len(s.queue) == 0 {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-s.wake:
			}
			continue
		}
		ev := s.queue[0]
		s.queue = s.queue[1:]
		if len(s.queue) == 0 {
			s.queue = nil
		}
		s.busy = true
		s.mu.Unlock()

		s.deliver(ctx, ev)

		s.mu.Lock()
		s.busy = false
		s.mu.Unlock()
	}
}

const (
	delivered = iota
	retry
	permanent
)

// classify follows RFC 9110 status classes: 2xx delivered; 408, 429, 5xx and network errors retry.
func classify(status int, err error) int {
	switch {
	case err != nil:
		return retry
	case status >= 200 && status < 300:
		return delivered
	case status == 408 || status == 429 || status >= 500:
		return retry
	default:
		return permanent
	}
}

func describe(status int, err error) string {
	if err != nil {
		return err.Error()
	}
	return fmt.Sprintf("HTTP %d", status)
}

func (s *Sender) deliver(ctx context.Context, ev Event) {
	body, err := json.Marshal(ev)
	if err != nil {
		s.dead(Outcome{Event: ev}, ReasonNotRetryable, err.Error())
		return
	}
	for attempt := 1; ; attempt++ {
		status, err := Post(ctx, s.opt.Client, s.opt.URL, ev.EventID, body)
		out := Outcome{Event: ev, Attempt: attempt, Status: status, Err: err}
		switch classify(status, err) {
		case delivered:
			out.Delivered = true
			s.mu.Lock()
			s.stats.Delivered++
			s.mu.Unlock()
			s.report(out)
			return
		case permanent:
			s.dead(out, ReasonNotRetryable, describe(status, err))
			return
		}
		last := describe(status, err)
		if ctx.Err() != nil {
			s.dead(out, ReasonShutdown, last)
			return
		}
		if attempt >= s.opt.MaxAttempts {
			s.dead(out, ReasonMaxAttempts, last)
			return
		}
		out.RetryIn = Backoff(attempt, s.opt.RetryBase, s.opt.RetryMax, s.opt.Rand())
		s.mu.Lock()
		s.stats.Retries++
		s.mu.Unlock()
		s.report(out)
		select {
		case <-ctx.Done():
			s.dead(out, ReasonShutdown, last)
			return
		case <-time.After(out.RetryIn):
		}
	}
}

// dead writes the dead-letter line and reports the outcome.
func (s *Sender) dead(out Outcome, reason, lastErr string) {
	out.Dead, out.LastError, out.RetryIn = reason, lastErr, 0
	body, _ := json.Marshal(out.Event)
	if s.opt.DeadLetter == nil {
		out.Err = fmt.Errorf("no dead-letter file configured")
	} else if err := s.opt.DeadLetter.Write(body, out.Attempt, lastErr, reason); err != nil {
		out.Err = err
	}
	s.mu.Lock()
	s.stats.Dead++
	s.mu.Unlock()
	s.report(out)
}

func (s *Sender) report(out Outcome) {
	if s.opt.OnOutcome != nil {
		s.opt.OnOutcome(out)
	}
}

// Backoff returns min(limit, base x 2^(attempt-1)) with equal jitter:
// half of the delay is fixed and half is r x (the other half), r in [0,1).
func Backoff(attempt int, base, limit time.Duration, r float64) time.Duration {
	d := base
	for i := 1; i < attempt && d < limit; i++ {
		d *= 2
	}
	if d > limit {
		d = limit
	}
	half := d / 2
	return half + time.Duration(r*float64(d-half))
}

// Post sends one event body with the Idempotency-Key header and returns the status.
func Post(ctx context.Context, c *http.Client, url, key string, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	resp.Body.Close()
	return resp.StatusCode, nil
}
