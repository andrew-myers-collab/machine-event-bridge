// Package modbus is a read-only Modbus TCP client.
// It sends function codes 01, 02, 03 and 04 only. It has no write function.
package modbus

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

const (
	fcReadCoils            = 0x01
	fcReadDiscreteInputs   = 0x02
	fcReadHoldingRegisters = 0x03
	fcReadInputRegisters   = 0x04

	mbapLen = 7   // MBAP header bytes
	maxADU  = 260 // max Modbus TCP frame
	maxBits = 2000
	maxRegs = 125
)

// ErrForbiddenFunction is returned for any function code other than 01 to 04.
var ErrForbiddenFunction = errors.New("modbus: function code not allowed, this client is read-only")

// Error is a Modbus client error with a stable code:
//
//	MB001 connect or I/O timeout
//	MB002 exception response (Exception holds the code)
//	MB003 malformed or mismatched response
//	MB004 quantity or address out of range
type Error struct {
	Code      string
	Exception byte
	Msg       string
}

func (e *Error) Error() string { return e.Code + " " + e.Msg }

func newErr(code, format string, args ...any) *Error {
	return &Error{Code: code, Msg: fmt.Sprintf(format, args...)}
}

var exceptionNames = map[byte]string{
	0x01: "illegal function",
	0x02: "illegal data address",
	0x03: "illegal data value",
	0x04: "server device failure",
	0x05: "acknowledge",
	0x06: "server device busy",
	0x0A: "gateway path unavailable",
	0x0B: "gateway target failed to respond",
}

func exceptionName(code byte) string {
	if n, ok := exceptionNames[code]; ok {
		return n
	}
	return "unknown"
}

// Client is one Modbus TCP connection. It is safe for concurrent use.
// After a malformed response or an I/O error the connection is closed.
type Client struct {
	mu      sync.Mutex
	conn    net.Conn
	unit    byte
	timeout time.Duration
	tid     uint16
}

// Dial connects to addr ("host:port"). The timeout applies to the connect and to each request.
func Dial(addr string, unitID byte, timeout time.Duration) (*Client, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, newErr("MB001", "connect %s: %v", addr, err)
	}
	return &Client{conn: conn, unit: unitID, timeout: timeout}, nil
}

// Close closes the connection. It is safe to call more than once.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeLocked()
}

func (c *Client) closeLocked() error {
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	return err
}

// ReadCoils reads qty coils (FC01) from the zero-based address addr.
func (c *Client) ReadCoils(addr, qty int) ([]bool, error) {
	data, err := c.request(fcReadCoils, addr, qty)
	if err != nil {
		return nil, err
	}
	return unpackBits(data, qty), nil
}

// ReadDiscreteInputs reads qty discrete inputs (FC02).
func (c *Client) ReadDiscreteInputs(addr, qty int) ([]bool, error) {
	data, err := c.request(fcReadDiscreteInputs, addr, qty)
	if err != nil {
		return nil, err
	}
	return unpackBits(data, qty), nil
}

// ReadHoldingRegisters reads qty holding registers (FC03).
func (c *Client) ReadHoldingRegisters(addr, qty int) ([]uint16, error) {
	data, err := c.request(fcReadHoldingRegisters, addr, qty)
	if err != nil {
		return nil, err
	}
	return unpackRegisters(data), nil
}

// ReadInputRegisters reads qty input registers (FC04).
func (c *Client) ReadInputRegisters(addr, qty int) ([]uint16, error) {
	data, err := c.request(fcReadInputRegisters, addr, qty)
	if err != nil {
		return nil, err
	}
	return unpackRegisters(data), nil
}

func allowed(fc byte) bool { return fc >= fcReadCoils && fc <= fcReadInputRegisters }

func isBitFunction(fc byte) bool { return fc == fcReadCoils || fc == fcReadDiscreteInputs }

// checkRange applies the quantity and address limits before a request is sent.
func checkRange(fc byte, addr, qty int) error {
	limit := maxRegs
	if isBitFunction(fc) {
		limit = maxBits
	}
	if qty < 1 || qty > limit {
		return newErr("MB004", "quantity %d out of range 1..%d", qty, limit)
	}
	if addr < 0 || addr > 0xFFFF || addr+qty > 0x10000 {
		return newErr("MB004", "address %d + quantity %d is past 65535", addr, qty)
	}
	return nil
}

// encodeRequest builds the MBAP header and the request PDU.
func encodeRequest(tid uint16, unit, fc byte, addr, qty uint16) []byte {
	b := make([]byte, 12)
	binary.BigEndian.PutUint16(b[0:], tid)
	binary.BigEndian.PutUint16(b[2:], 0) // protocol ID
	binary.BigEndian.PutUint16(b[4:], 6) // unit ID + 5 PDU bytes
	b[6] = unit
	b[7] = fc
	binary.BigEndian.PutUint16(b[8:], addr)
	binary.BigEndian.PutUint16(b[10:], qty)
	return b
}

func expectedBytes(fc byte, qty int) int {
	if isBitFunction(fc) {
		return (qty + 7) / 8
	}
	return 2 * qty
}

// request sends one read request and returns the data bytes of the response.
func (c *Client) request(fc byte, addr, qty int) ([]byte, error) {
	if !allowed(fc) {
		return nil, ErrForbiddenFunction
	}
	if err := checkRange(fc, addr, qty); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil, newErr("MB001", "connection is closed")
	}
	c.tid++
	tid := c.tid
	if c.timeout > 0 {
		_ = c.conn.SetDeadline(time.Now().Add(c.timeout))
	}
	if _, err := c.conn.Write(encodeRequest(tid, c.unit, fc, uint16(addr), uint16(qty))); err != nil {
		c.closeLocked()
		return nil, ioErr("write", err)
	}
	data, err := c.readResponse(tid, fc, expectedBytes(fc, qty))
	if err != nil {
		var me *Error
		if !errors.As(err, &me) || me.Code != "MB002" {
			c.closeLocked()
		}
		return nil, err
	}
	return data, nil
}

// ioErr maps a read or write error: a frame cut short is MB003, all others MB001.
func ioErr(op string, err error) *Error {
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return newErr("MB003", "short read: %v", err)
	}
	return newErr("MB001", "%s: %v", op, err)
}

func (c *Client) readResponse(tid uint16, fc byte, want int) ([]byte, error) {
	var hdr [mbapLen]byte
	if _, err := io.ReadFull(c.conn, hdr[:]); err != nil {
		return nil, ioErr("read header", err)
	}
	length := int(binary.BigEndian.Uint16(hdr[4:]))
	if length < 3 || length > maxADU-6 {
		return nil, newErr("MB003", "length field %d out of range", length)
	}
	pdu := make([]byte, length-1)
	if _, err := io.ReadFull(c.conn, pdu); err != nil {
		return nil, ioErr("read PDU", err)
	}
	if got := binary.BigEndian.Uint16(hdr[0:]); got != tid {
		return nil, newErr("MB003", "transaction ID %d, want %d", got, tid)
	}
	if p := binary.BigEndian.Uint16(hdr[2:]); p != 0 {
		return nil, newErr("MB003", "protocol ID %d, want 0", p)
	}
	if hdr[6] != c.unit {
		return nil, newErr("MB003", "unit ID %d, want %d", hdr[6], c.unit)
	}
	if pdu[0] == fc|0x80 {
		if len(pdu) != 2 {
			return nil, newErr("MB003", "exception response has %d bytes, want 2", len(pdu))
		}
		code := pdu[1]
		return nil, &Error{Code: "MB002", Exception: code,
			Msg: fmt.Sprintf("exception 0x%02X %s", code, exceptionName(code))}
	}
	if pdu[0] != fc {
		return nil, newErr("MB003", "function code 0x%02X, want 0x%02X", pdu[0], fc)
	}
	if len(pdu) < 2 || int(pdu[1]) != want || len(pdu) != 2+want {
		return nil, newErr("MB003", "byte count does not match, want %d data bytes", want)
	}
	return pdu[2:], nil
}

// unpackBits reads qty bits, least significant bit first in each byte.
func unpackBits(data []byte, qty int) []bool {
	out := make([]bool, qty)
	for i := range out {
		out[i] = data[i/8]>>(i%8)&1 == 1
	}
	return out
}

// unpackRegisters reads big-endian 16-bit registers.
func unpackRegisters(data []byte) []uint16 {
	out := make([]uint16, len(data)/2)
	for i := range out {
		out[i] = binary.BigEndian.Uint16(data[2*i:])
	}
	return out
}
