// Command demo runs the bridge against two simulated devices and a fake intake.
// Everything runs on 127.0.0.1. It needs no config and no network.
package main

import (
	"context"
	_ "embed"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"machinebridge/internal/config"
	"machinebridge/internal/fakeintake"
	"machinebridge/internal/points"
	"machinebridge/internal/post"
	"machinebridge/internal/sim"
)

//go:embed demo_config.json
var demoConfig []byte

const polls = 12

func main() { os.Exit(run(os.Stdout)) }

func run(out io.Writer) int {
	cfg, err := config.Parse(demoConfig)
	if err != nil {
		fmt.Fprintln(out, err)
		return 1
	}

	// One simulated device per configured device. The config addresses are replaced.
	sims := map[string]*sim.Device{}
	for i := range cfg.Devices {
		d, err := sim.Start()
		if err != nil {
			fmt.Fprintln(out, err)
			return 1
		}
		defer d.Close()
		cfg.Devices[i].Address = d.Addr()
		sims[cfg.Devices[i].Name] = d
	}
	p1, p2 := sims["DEMO-PRESS-01"], sims["DEMO-PRESS-02"]

	// The intake answers 503 to every third request and 422 for a bad_point change.
	// The bad_point initial event is accepted, so the replay has one line to send.
	intake := fakeintake.New()
	defer intake.Close()
	intake.SetRule(func(ev map[string]any, n int) int {
		if ev["point"] == "bad_point" && ev["event_type"] == points.TypeChanged {
			return http.StatusUnprocessableEntity
		}
		if n%3 == 0 {
			return http.StatusServiceUnavailable
		}
		return 0
	})

	dir, err := os.MkdirTemp("", "machine-event-bridge-demo-")
	if err != nil {
		fmt.Fprintln(out, err)
		return 1
	}
	defer os.RemoveAll(dir)
	deadFile := filepath.Join(dir, "dead.jsonl")

	for _, d := range cfg.Devices {
		fmt.Fprintf(out, "== sim device %s at %s, intake %s\n", d.Name, d.Address, intake.URL())
	}

	// Collect one line per finished event; retries add to the line.
	var mu sync.Mutex
	var lines []string
	trail := map[string]string{}
	client := &http.Client{Timeout: time.Duration(cfg.RequestTimeout)}
	sender := post.NewSender(post.Options{
		URL:         intake.URL(),
		Client:      client,
		MaxAttempts: cfg.MaxAttempts,
		RetryBase:   time.Duration(cfg.RetryBase),
		RetryMax:    time.Duration(cfg.RetryMax),
		MaxQueue:    cfg.MaxQueue,
		DeadLetter:  &post.DeadLetter{Path: deadFile},
		OnOutcome: func(o post.Outcome) {
			mu.Lock()
			defer mu.Unlock()
			id := o.Event.EventID
			switch {
			case o.Delivered:
				lines = append(lines, row(o.Event, trail[id]+fmt.Sprintf(" -> %d", o.Status)))
				delete(trail, id)
			case o.Dead != "":
				lines = append(lines, row(o.Event, trail[id]+fmt.Sprintf(" -> DEAD %s (%s)",
					o.LastError, strings.ReplaceAll(o.Dead, "_", " "))))
				delete(trail, id)
			default:
				trail[id] += fmt.Sprintf(" -> %s retry in %s", status(o), o.RetryIn.Round(time.Millisecond))
			}
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	senderDone := make(chan struct{})
	go func() {
		sender.Run(ctx)
		close(senderDone)
	}()

	var seq atomic.Int64
	var pollers []*points.Poller
	for _, d := range cfg.Devices {
		p := points.NewPoller(d, cfg.OfflineAfter, cfg.EmitInitial, &seq, sender.Enqueue)
		defer p.Close()
		pollers = append(pollers, p)
	}

	for cycle := 1; cycle <= polls; cycle++ {
		script(cycle, p1, p2)
		for _, p := range pollers {
			_ = p.Poll() // a failed poll counts toward the offline event
		}
		if !waitIdle(sender, 30*time.Second) {
			fmt.Fprintln(out, "== sender did not finish in 30s")
			cancel()
			return 1
		}
		mu.Lock()
		for _, l := range lines {
			fmt.Fprintf(out, "poll %-2d %s\n", cycle, l)
		}
		lines = nil
		mu.Unlock()
	}
	cancel()
	<-senderDone

	// The intake is "fixed": it now accepts every event. Replay the dead letters.
	intake.SetRule(nil)
	replayed, still, err := post.Replay(context.Background(), deadFile, intake.URL(), client)
	if err != nil {
		fmt.Fprintln(out, "== replay error:", err)
		return 1
	}
	fmt.Fprintf(out, "== replay: replayed %d, still dead %d\n", replayed, still)

	st := sender.Stats()
	fmt.Fprintf(out, "== polls %d, events %d, delivered %d, retries %d, dead letters %d\n",
		polls, st.Events, st.Delivered+replayed, st.Retries, st.Dead)
	writes := p1.WriteAttempts() + p2.WriteAttempts()
	fmt.Fprintf(out, "== write requests seen by device: %d\n", writes)
	if writes != 0 || still != 0 {
		return 1
	}
	return 0
}

// script sets the device values before each poll.
func script(cycle int, p1, p2 *sim.Device) {
	switch cycle {
	case 1:
		setUint32(p1, 0, 1200)
		p1.SetCoil(0, true)
		p1.SetInput(10, 215) // 21.5 C
		setUint32(p2, 0, 50)
		setFloat32Little(p2, 0, 6.0)
	case 2:
		p1.SetInput(10, 221) // 22.1 C
	case 3:
		setUint32(p1, 0, 1201)
		p2.SetCoil(0, true)
	case 4:
		p1.SetHolding(4, 1) // bad_point, the intake rejects it
	case 5:
		p1.SetInput(10, 223) // 22.3 C, inside the deadband: no event
		setFloat32Little(p2, 0, 6.5)
	case 6:
		p1.DropNext(3) // polls 6, 7 and 8 fail
		setUint32(p2, 0, 51)
	case 9:
		setUint32(p1, 0, 1210) // counted while offline
	case 10:
		p1.SetCoil(0, false)
	case 11:
		p1.SetInput(10, 227) // 22.7 C, 0.6 from the last event: slow drift fires
	case 12:
		setUint32(p2, 0, 52)
	}
}

func setUint32(d *sim.Device, addr int, v uint32) {
	d.SetHolding(addr, uint16(v>>16))
	d.SetHolding(addr+1, uint16(v))
}

func setFloat32Little(d *sim.Device, addr int, v float32) {
	b := math.Float32bits(v)
	d.SetInput(addr, uint16(b))
	d.SetInput(addr+1, uint16(b>>16))
}

func waitIdle(s *post.Sender, limit time.Duration) bool {
	end := time.Now().Add(limit)
	for s.Pending() > 0 {
		if time.Now().After(end) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}

func status(o post.Outcome) string {
	if o.Err != nil {
		return "network error"
	}
	return fmt.Sprint(o.Status)
}

func row(ev post.Event, tail string) string {
	var what string
	switch ev.EventType {
	case points.TypeInitial:
		what = fmt.Sprintf("%s initial %s", ev.Point, value(ev.New))
	case points.TypeChanged:
		what = fmt.Sprintf("%s %s -> %s", ev.Point, value(ev.Old), value(ev.New))
	case points.TypeOffline:
		what = "device offline"
	case points.TypeOnline:
		what = "device online"
	}
	return fmt.Sprintf("%s %-30s%s", ev.Device, what, tail)
}

func value(v any) string {
	if f, ok := v.(float64); ok {
		return points.Format(f)
	}
	return "null"
}
