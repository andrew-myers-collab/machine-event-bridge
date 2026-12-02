package points_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"machinebridge/internal/config"
	"machinebridge/internal/fakeintake"
	"machinebridge/internal/points"
	"machinebridge/internal/post"
	"machinebridge/internal/sim"
)

func startSim(t *testing.T) *sim.Device {
	t.Helper()
	d, err := sim.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// noWrites checks after the test that the device saw no write request.
func noWrites(t *testing.T, d *sim.Device) {
	t.Cleanup(func() {
		if n := d.WriteAttempts(); n != 0 {
			t.Errorf("sim.WriteAttempts = %d, want 0", n)
		}
	})
}

func device(addr string, pts ...config.Point) config.Device {
	return config.Device{Name: "DEMO-PRESS-01", Address: addr, UnitID: 1,
		Timeout: config.Duration(time.Second), Points: pts}
}

func count() config.Point {
	return config.Point{Name: "count", Table: "holding", Address: 3, Type: "uint16", WordOrder: "big", Scale: 1}
}

func newSender(t *testing.T, url string) *post.Sender {
	return post.NewSender(post.Options{URL: url, MaxAttempts: 3, RetryBase: time.Millisecond,
		RetryMax: 10 * time.Millisecond, MaxQueue: 100,
		DeadLetter: &post.DeadLetter{Path: filepath.Join(t.TempDir(), "dead.jsonl")}})
}

func runSender(t *testing.T, s *post.Sender) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

func waitIdle(t *testing.T, s *post.Sender) {
	t.Helper()
	end := time.Now().Add(5 * time.Second)
	for s.Pending() > 0 {
		if time.Now().After(end) {
			t.Fatal("sender did not finish")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestE2EChangeProducesOneEvent(t *testing.T) {
	d := startSim(t)
	noWrites(t, d)
	in := fakeintake.New()
	defer in.Close()
	s := newSender(t, in.URL())
	runSender(t, s)
	var seq atomic.Int64
	p := points.NewPoller(device(d.Addr(), count()), 3, false, &seq, s.Enqueue)
	defer p.Close()

	if err := p.Poll(); err != nil {
		t.Fatal(err)
	}
	d.SetHolding(3, 7)
	for i := 0; i < 2; i++ {
		if err := p.Poll(); err != nil {
			t.Fatal(err)
		}
	}
	waitIdle(t, s)
	got := in.Accepted()
	if len(got) != 1 {
		t.Fatalf("got %d events, want 1: %v", len(got), got)
	}
	ev := got[0]
	if ev["event_type"] != points.TypeChanged || ev["old"] != 0.0 || ev["new"] != 7.0 || ev["point"] != "count" {
		t.Fatalf("unexpected event %v", ev)
	}
}

func TestE2EOfflineAfterThreeDropsThenOnline(t *testing.T) {
	d := startSim(t)
	noWrites(t, d)
	in := fakeintake.New()
	defer in.Close()
	s := newSender(t, in.URL())
	runSender(t, s)
	var seq atomic.Int64
	p := points.NewPoller(device(d.Addr(), count()), 3, false, &seq, s.Enqueue)
	defer p.Close()

	if err := p.Poll(); err != nil {
		t.Fatal(err)
	}
	d.DropNext(3)
	for i := 0; i < 3; i++ {
		if err := p.Poll(); err == nil {
			t.Fatalf("poll %d should fail", i+1)
		}
	}
	d.SetHolding(3, 9)
	if err := p.Poll(); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, s)
	var types []any
	for _, ev := range in.Accepted() {
		types = append(types, ev["event_type"])
	}
	want := []any{points.TypeOffline, points.TypeOnline, points.TypeChanged}
	if len(types) != len(want) || types[0] != want[0] || types[1] != want[1] || types[2] != want[2] {
		t.Fatalf("got %v, want %v", types, want)
	}
}

func TestE2EShutdownWritesQueuedEventsToDeadLetter(t *testing.T) {
	d := startSim(t)
	noWrites(t, d)
	in := fakeintake.New()
	defer in.Close()
	path := filepath.Join(t.TempDir(), "dead.jsonl")
	s := post.NewSender(post.Options{URL: in.URL(), MaxAttempts: 3, MaxQueue: 100,
		DeadLetter: &post.DeadLetter{Path: path}})
	var seq atomic.Int64
	running := config.Point{Name: "running", Table: "coil", Address: 0, Type: "bool", WordOrder: "big", Scale: 1}
	p := points.NewPoller(device(d.Addr(), count(), running), 3, true, &seq, s.Enqueue)
	defer p.Close()
	if err := p.Poll(); err != nil {
		t.Fatal(err)
	}
	if s.Pending() != 2 {
		t.Fatalf("pending %d, want 2", s.Pending())
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s.Run(ctx) // already stopped: the queue goes to the dead-letter file

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	n := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var l post.Line
		if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
			t.Fatal(err)
		}
		if l.Reason != post.ReasonShutdown {
			t.Fatalf("reason %q, want shutdown", l.Reason)
		}
		n++
	}
	if n != 2 || in.Requests() != 0 {
		t.Fatalf("dead lines %d (want 2), intake requests %d (want 0)", n, in.Requests())
	}
}

func TestE2ENegativeControlRawFC06IsCounted(t *testing.T) {
	d := startSim(t)
	conn, err := net.Dial("tcp", d.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	// Raw bytes of a write single register request. This test does not use the client.
	if _, err := conn.Write([]byte{0x00, 0x01, 0x00, 0x00, 0x00, 0x06, 0x01, 0x06, 0x00, 0x00, 0x00, 0x01}); err != nil {
		t.Fatal(err)
	}
	resp := make([]byte, 9)
	if _, err := io.ReadFull(conn, resp); err != nil {
		t.Fatal(err)
	}
	if resp[7] != 0x86 || resp[8] != 0x01 {
		t.Fatalf("want exception 0x86 0x01, got % X", resp)
	}
	if n := d.WriteAttempts(); n != 1 {
		t.Fatalf("sim.WriteAttempts = %d, want 1", n)
	}
}
