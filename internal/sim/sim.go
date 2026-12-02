// Package sim is a simulated Modbus TCP device for tests and the demo.
// It answers function codes 01 to 04 and counts any write request it receives.
package sim

import (
	"encoding/binary"
	"io"
	"net"
	"sync"
	"time"
)

// Size is the number of entries in each table.
const Size = 1000

// Device is a simulated Modbus TCP server on 127.0.0.1.
type Device struct {
	ln net.Listener
	wg sync.WaitGroup

	mu            sync.Mutex
	coils         [Size]bool
	discrete      [Size]bool
	holding       [Size]uint16
	input         [Size]uint16
	writeAttempts int
	dropNext      int
	delay         time.Duration
	exceptionNext byte
	garble        int
	conns         map[net.Conn]bool
	closed        bool
}

// Start listens on 127.0.0.1 with a free port.
func Start() (*Device, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	d := &Device{ln: ln, conns: map[net.Conn]bool{}}
	d.wg.Add(1)
	go d.accept()
	return d, nil
}

// Addr returns "127.0.0.1:port".
func (d *Device) Addr() string { return d.ln.Addr().String() }

// Close stops the listener and all connections.
func (d *Device) Close() error {
	d.mu.Lock()
	d.closed = true
	for c := range d.conns {
		c.Close()
	}
	d.mu.Unlock()
	err := d.ln.Close()
	d.wg.Wait()
	return err
}

// Test hooks.

func (d *Device) SetHolding(addr int, v uint16) { d.mu.Lock(); d.holding[addr] = v; d.mu.Unlock() }
func (d *Device) SetInput(addr int, v uint16)   { d.mu.Lock(); d.input[addr] = v; d.mu.Unlock() }
func (d *Device) SetCoil(addr int, v bool)      { d.mu.Lock(); d.coils[addr] = v; d.mu.Unlock() }
func (d *Device) SetDiscrete(addr int, v bool)  { d.mu.Lock(); d.discrete[addr] = v; d.mu.Unlock() }

// DropNext closes the connection on the next n requests, with no answer.
func (d *Device) DropNext(n int) { d.mu.Lock(); d.dropNext = n; d.mu.Unlock() }

// Delay waits d before each answer. Delay(0) turns it off.
func (d *Device) Delay(v time.Duration) { d.mu.Lock(); d.delay = v; d.mu.Unlock() }

// ExceptionNext answers the next request with this exception code.
func (d *Device) ExceptionNext(code byte) { d.mu.Lock(); d.exceptionNext = code; d.mu.Unlock() }

// Garble sends a wrong transaction ID on the next n answers.
func (d *Device) Garble(n int) { d.mu.Lock(); d.garble = n; d.mu.Unlock() }

// WriteAttempts counts requests with function code 05, 06, 15, 16, 22 or 23.
func (d *Device) WriteAttempts() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.writeAttempts
}

func (d *Device) accept() {
	defer d.wg.Done()
	for {
		conn, err := d.ln.Accept()
		if err != nil {
			return
		}
		d.mu.Lock()
		if d.closed {
			d.mu.Unlock()
			conn.Close()
			return
		}
		d.conns[conn] = true
		d.wg.Add(1)
		d.mu.Unlock()
		go d.serve(conn)
	}
}

func (d *Device) serve(conn net.Conn) {
	defer d.wg.Done()
	defer func() {
		d.mu.Lock()
		delete(d.conns, conn)
		d.mu.Unlock()
		conn.Close()
	}()
	for {
		var hdr [7]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		length := int(binary.BigEndian.Uint16(hdr[4:]))
		if length < 2 || length > 254 {
			return
		}
		req := make([]byte, length-1)
		if _, err := io.ReadFull(conn, req); err != nil {
			return
		}
		pdu, drop, delay, garble := d.handle(req)
		if drop {
			return
		}
		if delay > 0 {
			time.Sleep(delay)
		}
		tid := binary.BigEndian.Uint16(hdr[0:])
		if garble {
			tid++
		}
		out := make([]byte, 7+len(pdu))
		binary.BigEndian.PutUint16(out[0:], tid)
		binary.BigEndian.PutUint16(out[4:], uint16(1+len(pdu)))
		out[6] = hdr[6]
		copy(out[7:], pdu)
		if _, err := conn.Write(out); err != nil {
			return
		}
	}
}

func (d *Device) handle(req []byte) (pdu []byte, drop bool, delay time.Duration, garble bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	fc := req[0]
	switch fc {
	case 5, 6, 15, 16, 22, 23:
		d.writeAttempts++
	}
	if d.dropNext > 0 {
		d.dropNext--
		return nil, true, 0, false
	}
	delay = d.delay
	if d.garble > 0 {
		d.garble--
		garble = true
	}
	if d.exceptionNext != 0 {
		code := d.exceptionNext
		d.exceptionNext = 0
		return exception(fc, code), false, delay, garble
	}
	return d.read(req), false, delay, garble
}

func exception(fc, code byte) []byte { return []byte{fc | 0x80, code} }

// read answers FC01 to FC04. Any other code gets exception 0x01.
func (d *Device) read(req []byte) []byte {
	fc := req[0]
	if fc < 1 || fc > 4 {
		return exception(fc, 0x01)
	}
	if len(req) != 5 {
		return exception(fc, 0x03)
	}
	addr := int(binary.BigEndian.Uint16(req[1:]))
	qty := int(binary.BigEndian.Uint16(req[3:]))
	limit := 125
	if fc <= 2 {
		limit = 2000
	}
	if qty < 1 || qty > limit {
		return exception(fc, 0x03)
	}
	if addr+qty > Size {
		return exception(fc, 0x02)
	}
	if fc <= 2 {
		bits := d.coils[:]
		if fc == 2 {
			bits = d.discrete[:]
		}
		n := (qty + 7) / 8
		out := make([]byte, 2+n)
		out[0], out[1] = fc, byte(n)
		for i := 0; i < qty; i++ {
			if bits[addr+i] {
				out[2+i/8] |= 1 << (i % 8)
			}
		}
		return out
	}
	regs := d.holding[:]
	if fc == 4 {
		regs = d.input[:]
	}
	out := make([]byte, 2+2*qty)
	out[0], out[1] = fc, byte(2*qty)
	for i := 0; i < qty; i++ {
		binary.BigEndian.PutUint16(out[2+2*i:], regs[addr+i])
	}
	return out
}
