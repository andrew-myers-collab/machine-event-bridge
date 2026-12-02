package points

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"machinebridge/internal/config"
	"machinebridge/internal/modbus"
	"machinebridge/internal/post"
)

// Event types.
const (
	TypeInitial = "machine.point.initial"
	TypeChanged = "machine.point.changed"
	TypeOffline = "machine.device.offline"
	TypeOnline  = "machine.device.online"
)

// Poller reads one device and turns value changes into events.
type Poller struct {
	dev          config.Device
	reqs         []Request
	offlineAfter int
	emitInitial  bool
	seq          *atomic.Int64
	emit         func(post.Event)
	now          func() time.Time

	mu      sync.Mutex
	client  *modbus.Client
	fails   int
	offline bool
	lastMs  int64
	last    map[string]float64 // last value that produced an event, or the first read
}

// NewPoller makes a poller. seq is shared by all pollers of one bridge process.
func NewPoller(dev config.Device, offlineAfter int, emitInitial bool, seq *atomic.Int64, emit func(post.Event)) *Poller {
	if offlineAfter < 1 {
		offlineAfter = 1
	}
	return &Poller{dev: dev, reqs: Plan(dev.Points), offlineAfter: offlineAfter, emitInitial: emitInitial,
		seq: seq, emit: emit, now: time.Now, last: map[string]float64{}}
}

// Name is the device name.
func (p *Poller) Name() string { return p.dev.Name }

// Poll reads the device once and emits events. It returns the read error, if any.
func (p *Poller) Poll() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	// The poll time in ms is part of event_id, so keep it strictly increasing per device.
	ms := p.now().UnixMilli()
	if ms <= p.lastMs {
		ms = p.lastMs + 1
	}
	p.lastMs = ms
	now := time.UnixMilli(ms)
	raws, err := p.read()
	if err != nil {
		p.fails++
		if p.fails >= p.offlineAfter && !p.offline {
			p.offline = true
			p.send(now, TypeOffline, "", nil, nil, nil)
		}
		return err
	}
	p.fails = 0
	if p.offline {
		p.offline = false
		p.send(now, TypeOnline, "", nil, nil, nil)
	}
	for _, pt := range p.dev.Points {
		raw := raws[pt.Name]
		v := Decode(pt, raw)
		last, seen := p.last[pt.Name]
		switch {
		case !seen:
			p.last[pt.Name] = v
			if p.emitInitial {
				p.send(now, TypeInitial, pt.Name, nil, num(v), raw)
			}
		case Changed(pt, last, v):
			p.last[pt.Name] = v
			p.send(now, TypeChanged, pt.Name, num(last), num(v), raw)
		}
	}
	return nil
}

// Run polls every interval until ctx ends.
func (p *Poller) Run(ctx context.Context, every time.Duration, logf func(string, ...any)) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := p.Poll(); err != nil && logf != nil {
			logf("poll %s failed: %v", p.dev.Name, err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Close closes the Modbus connection.
func (p *Poller) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.client != nil {
		p.client.Close()
		p.client = nil
	}
}

// read dials when needed. Any error closes the connection; the next poll dials again.
func (p *Poller) read() (map[string][]uint16, error) {
	if p.client == nil {
		c, err := modbus.Dial(p.dev.Address, byte(p.dev.UnitID), time.Duration(p.dev.Timeout))
		if err != nil {
			return nil, err
		}
		p.client = c
	}
	raws, err := Read(p.client, p.reqs)
	if err != nil {
		p.client.Close()
		p.client = nil
	}
	return raws, err
}

func (p *Poller) send(now time.Time, typ, point string, old, nv any, raw []uint16) {
	key := point
	if key == "" {
		key = "device"
	}
	p.emit(post.Event{
		EventID:   fmt.Sprintf("%s/%s/%d", p.dev.Name, key, now.UnixMilli()),
		EventType: typ,
		Device:    p.dev.Name,
		Point:     point,
		Old:       old,
		New:       nv,
		Raw:       raw,
		TS:        now.UTC().Format("2006-01-02T15:04:05.000Z07:00"),
		Seq:       p.seq.Add(1),
	})
}

// num maps NaN and Inf to nil, because JSON has no value for them.
func num(v float64) any {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return v
}
