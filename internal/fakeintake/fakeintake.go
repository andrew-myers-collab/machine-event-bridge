// Package fakeintake is a test HTTP intake that follows the event-relay-go contract:
// POST /events with a JSON object body and an Idempotency-Key header.
// It answers 202 new, 200 duplicate, 400 bad body, 413 too large.
package fakeintake

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
)

const maxBody = 1 << 20

// Intake is the fake intake server on 127.0.0.1.
type Intake struct {
	srv *httptest.Server

	mu       sync.Mutex
	script   []int
	rule     func(ev map[string]any, n int) int
	seen     map[string]bool
	accepted []map[string]any
	requests int
}

// New starts the intake. script is a list of answers used in order, for example 202, 503, 422.
// An answer of 200 or 202 means "accept" (200 if the key is a duplicate).
func New(script ...int) *Intake {
	f := &Intake{script: script, seen: map[string]bool{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	return f
}

// URL is the event endpoint.
func (f *Intake) URL() string { return f.srv.URL + "/events" }

// Close stops the server.
func (f *Intake) Close() { f.srv.Close() }

// SetScript replaces the scripted answers.
func (f *Intake) SetScript(codes ...int) {
	f.mu.Lock()
	f.script = codes
	f.mu.Unlock()
}

// SetRule sets a function that picks the answer when the script is empty.
// n counts valid requests from 1. Return 0 to accept. nil removes the rule.
func (f *Intake) SetRule(rule func(ev map[string]any, n int) int) {
	f.mu.Lock()
	f.rule = rule
	f.mu.Unlock()
}

// Accepted returns the unique events that got 202.
func (f *Intake) Accepted() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.accepted...)
}

// Requests counts valid POST requests.
func (f *Intake) Requests() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

func (f *Intake) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/events" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if len(body) > maxBody {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	var ev map[string]any
	key := r.Header.Get("Idempotency-Key")
	if json.Unmarshal(body, &ev) != nil || key == "" || ev["event_id"] == nil || ev["event_type"] == nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests++
	code := 0
	if len(f.script) > 0 {
		code = f.script[0]
		f.script = f.script[1:]
	} else if f.rule != nil {
		code = f.rule(ev, f.requests)
	}
	if code != 0 && code != http.StatusOK && code != http.StatusAccepted {
		w.WriteHeader(code)
		return
	}
	if f.seen[key] {
		w.WriteHeader(http.StatusOK)
		return
	}
	f.seen[key] = true
	f.accepted = append(f.accepted, ev)
	w.WriteHeader(http.StatusAccepted)
}
