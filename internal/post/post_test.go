package post_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"machinebridge/internal/fakeintake"
	"machinebridge/internal/post"
)

type harness struct {
	s        *post.Sender
	in       *fakeintake.Intake
	dead     string
	mu       sync.Mutex
	outcomes []post.Outcome
}

func (h *harness) got() []post.Outcome {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]post.Outcome(nil), h.outcomes...)
}

// setup starts a fake intake with a script and a sender. run=false leaves the sender stopped.
func setup(t *testing.T, maxAttempts, maxQueue int, run bool, script ...int) *harness {
	t.Helper()
	h := &harness{in: fakeintake.New(script...), dead: filepath.Join(t.TempDir(), "dead.jsonl")}
	t.Cleanup(h.in.Close)
	h.s = post.NewSender(post.Options{
		URL: h.in.URL(), MaxAttempts: maxAttempts, MaxQueue: maxQueue,
		RetryBase: 10 * time.Millisecond, RetryMax: time.Second,
		DeadLetter: &post.DeadLetter{Path: h.dead},
		Rand:       func() float64 { return 0.5 },
		OnOutcome: func(o post.Outcome) {
			h.mu.Lock()
			h.outcomes = append(h.outcomes, o)
			h.mu.Unlock()
		},
	})
	if run {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { h.s.Run(ctx); close(done) }()
		t.Cleanup(func() { cancel(); <-done })
	}
	return h
}

func (h *harness) wait(t *testing.T) {
	t.Helper()
	end := time.Now().Add(5 * time.Second)
	for h.s.Pending() > 0 {
		if time.Now().After(end) {
			t.Fatal("sender did not finish")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func (h *harness) deadLines(t *testing.T) []post.Line {
	t.Helper()
	b, err := os.ReadFile(h.dead)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []post.Line
	for _, s := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var l post.Line
		if err := json.Unmarshal([]byte(s), &l); err != nil {
			t.Fatal(err)
		}
		out = append(out, l)
	}
	return out
}

func event(id string) post.Event {
	return post.Event{EventID: "DEMO-PRESS-01/count/" + id, EventType: "machine.point.changed",
		Device: "DEMO-PRESS-01", Point: "count", Old: 1.0, New: 2.0, Raw: []uint16{2}, TS: "2026-11-30T08:00:00.000Z", Seq: 1}
}

func TestDelivered202(t *testing.T) {
	h := setup(t, 3, 10, true, 202)
	h.s.Enqueue(event("1"))
	h.wait(t)
	o := h.got()
	if len(o) != 1 || !o[0].Delivered || o[0].Status != 202 {
		t.Fatalf("got %+v", o)
	}
	acc := h.in.Accepted()
	if len(acc) != 1 || acc[0]["event_id"] != "DEMO-PRESS-01/count/1" {
		t.Fatalf("intake got %v", acc)
	}
}

func TestDuplicate200IsDelivered(t *testing.T) {
	h := setup(t, 3, 10, true)
	h.s.Enqueue(event("1"))
	h.s.Enqueue(event("1"))
	h.wait(t)
	o := h.got()
	if len(o) != 2 || o[0].Status != 202 || o[1].Status != 200 || !o[1].Delivered {
		t.Fatalf("got %+v", o)
	}
	if st := h.s.Stats(); st.Delivered != 2 || st.Dead != 0 || len(h.in.Accepted()) != 1 {
		t.Fatalf("stats %+v, accepted %d", st, len(h.in.Accepted()))
	}
}

func TestRetry503Then202(t *testing.T) {
	h := setup(t, 3, 10, true, 503, 202)
	h.s.Enqueue(event("1"))
	h.wait(t)
	o := h.got()
	if len(o) != 2 || o[0].Status != 503 || o[0].RetryIn != 7500*time.Microsecond || !o[1].Delivered {
		t.Fatalf("got %+v", o)
	}
	if st := h.s.Stats(); st.Retries != 1 || st.Delivered != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestNotRetryable422IsDeadAtOnce(t *testing.T) {
	h := setup(t, 5, 10, true, 422)
	h.s.Enqueue(event("1"))
	h.wait(t)
	lines := h.deadLines(t)
	if len(lines) != 1 || lines[0].Reason != post.ReasonNotRetryable || lines[0].Attempts != 1 || lines[0].LastError != "HTTP 422" {
		t.Fatalf("dead lines %+v", lines)
	}
	if h.in.Requests() != 1 {
		t.Fatalf("intake requests %d, want 1", h.in.Requests())
	}
}

func TestMaxAttemptsIsDead(t *testing.T) {
	h := setup(t, 3, 10, true, 503, 503, 503, 202)
	h.s.Enqueue(event("1"))
	h.wait(t)
	lines := h.deadLines(t)
	if len(lines) != 1 || lines[0].Reason != post.ReasonMaxAttempts || lines[0].Attempts != 3 || lines[0].LastError != "HTTP 503" {
		t.Fatalf("dead lines %+v", lines)
	}
	var ev post.Event
	if err := json.Unmarshal(lines[0].Event, &ev); err != nil || ev.EventID != "DEMO-PRESS-01/count/1" {
		t.Fatalf("dead event %s (%v)", lines[0].Event, err)
	}
}

func TestBackoffWithFixedRandom(t *testing.T) {
	ms := time.Millisecond
	cases := []struct {
		attempt int
		r       float64
		want    time.Duration
	}{
		{1, 0, 100 * ms},    // 200ms: 100 fixed + 0
		{1, 0.5, 150 * ms},  // 100 fixed + 50
		{2, 0.25, 250 * ms}, // 400ms: 200 + 50
		{3, 0.5, 600 * ms},  // 800ms: 400 + 200
		{10, 0, 5 * time.Second},
		{60, 0.5, 7500 * ms}, // capped at 10s
	}
	for _, c := range cases {
		if got := post.Backoff(c.attempt, 200*ms, 10*time.Second, c.r); got != c.want {
			t.Errorf("Backoff(%d, r=%v) = %v, want %v", c.attempt, c.r, got, c.want)
		}
	}
}

func TestQueueFullGoesToDeadLetter(t *testing.T) {
	h := setup(t, 3, 1, false)
	h.s.Enqueue(event("1"))
	h.s.Enqueue(event("2"))
	lines := h.deadLines(t)
	if len(lines) != 1 || lines[0].Reason != post.ReasonQueueFull || !strings.Contains(string(lines[0].Event), "count/2") {
		t.Fatalf("dead lines %+v", lines)
	}
	if h.s.Pending() != 1 {
		t.Fatalf("pending %d, want 1", h.s.Pending())
	}
}

func TestReplayRemovesDeliveredLinesOnly(t *testing.T) {
	h := setup(t, 3, 10, false)
	dl := &post.DeadLetter{Path: h.dead}
	for _, id := range []string{"1", "2", "3"} {
		body, _ := json.Marshal(event(id))
		if err := dl.Write(body, 1, "HTTP 503", post.ReasonMaxAttempts); err != nil {
			t.Fatal(err)
		}
	}
	h.in.SetRule(func(ev map[string]any, n int) int {
		if ev["event_id"] == "DEMO-PRESS-01/count/2" {
			return http.StatusUnprocessableEntity
		}
		return 0
	})
	n, m, err := post.Replay(context.Background(), h.dead, h.in.URL(), &http.Client{Timeout: 5 * time.Second})
	if err != nil || n != 2 || m != 1 {
		t.Fatalf("replayed %d, still %d, err %v; want 2, 1", n, m, err)
	}
	lines := h.deadLines(t)
	if len(lines) != 1 || !strings.Contains(string(lines[0].Event), "count/2") {
		t.Fatalf("left lines %+v", lines)
	}
}
