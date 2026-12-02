package modbus

import (
	"bytes"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"machinebridge/internal/sim"
)

func wantCode(t *testing.T, err error, code string) *Error {
	t.Helper()
	var me *Error
	if !errors.As(err, &me) || me.Code != code {
		t.Fatalf("got error %v, want %s", err, code)
	}
	return me
}

func startSim(t *testing.T) *sim.Device {
	t.Helper()
	d, err := sim.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	t.Cleanup(func() {
		if n := d.WriteAttempts(); n != 0 {
			t.Errorf("sim saw %d write requests", n)
		}
	})
	return d
}

func dial(t *testing.T, addr string, timeout time.Duration) *Client {
	t.Helper()
	c, err := Dial(addr, 1, timeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// scriptServer accepts one connection, reads one 12-byte request and writes reply(req).
func scriptServer(t *testing.T, reply func(req []byte) []byte) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		req := make([]byte, 12)
		if _, err := io.ReadFull(conn, req); err != nil {
			return
		}
		conn.Write(reply(req))
	}()
	return ln.Addr().String()
}

func TestEncodeRequestFC03(t *testing.T) {
	got := encodeRequest(0x0102, 1, fcReadHoldingRegisters, 0x0010, 3)
	want := []byte{0x01, 0x02, 0, 0, 0, 6, 1, 0x03, 0x00, 0x10, 0x00, 0x03}
	if !bytes.Equal(got, want) {
		t.Fatalf("got % X, want % X", got, want)
	}
}

func TestUnpackBitsFC01Q10(t *testing.T) {
	// 0xCD = 1100 1101: bits LSB first are 1,0,1,1,0,0,1,1; 0x01 gives 1,0.
	got := unpackBits([]byte{0xCD, 0x01}, 10)
	want := []bool{true, false, true, true, false, false, true, true, true, false}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("bit %d = %v, want %v (all %v)", i, got[i], want[i], got)
		}
	}
	if expectedBytes(fcReadCoils, 10) != 2 {
		t.Fatal("byte count for 10 coils must be 2")
	}
}

func TestUnpackRegistersFC03Q3(t *testing.T) {
	got := unpackRegisters([]byte{0x00, 0x0A, 0xFF, 0xFF, 0x12, 0x34})
	want := []uint16{10, 65535, 0x1234}
	if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestQuantityLimits(t *testing.T) {
	for _, fc := range []byte{fcReadCoils, fcReadDiscreteInputs} {
		if err := checkRange(fc, 0, 2000); err != nil {
			t.Fatalf("fc %d q=2000: %v", fc, err)
		}
		wantCode(t, checkRange(fc, 0, 2001), "MB004")
		wantCode(t, checkRange(fc, 0, 0), "MB004")
	}
	for _, fc := range []byte{fcReadHoldingRegisters, fcReadInputRegisters} {
		if err := checkRange(fc, 0, 125); err != nil {
			t.Fatalf("fc %d q=125: %v", fc, err)
		}
		wantCode(t, checkRange(fc, 0, 126), "MB004")
	}
	// The check runs before send, so a client with no connection still gives MB004.
	_, err := (&Client{}).ReadHoldingRegisters(0, 126)
	wantCode(t, err, "MB004")
}

func TestAddressOverflow(t *testing.T) {
	if err := checkRange(fcReadHoldingRegisters, 65535, 1); err != nil {
		t.Fatal(err)
	}
	wantCode(t, checkRange(fcReadHoldingRegisters, 65535, 2), "MB004")
	wantCode(t, checkRange(fcReadCoils, 64000, 1537), "MB004")
	wantCode(t, checkRange(fcReadHoldingRegisters, -1, 1), "MB004")
	wantCode(t, checkRange(fcReadHoldingRegisters, 65536, 1), "MB004")
}

func TestException02IsMB002(t *testing.T) {
	d := startSim(t)
	c := dial(t, d.Addr(), time.Second)
	d.ExceptionNext(0x02)
	_, err := c.ReadHoldingRegisters(0, 1)
	me := wantCode(t, err, "MB002")
	if me.Exception != 0x02 || !strings.Contains(me.Msg, "illegal data address") {
		t.Fatalf("got %+v", me)
	}
	// An exception keeps the connection open.
	if _, err := c.ReadHoldingRegisters(0, 1); err != nil {
		t.Fatalf("read after exception: %v", err)
	}
}

func TestTransactionIDMismatchIsMB003(t *testing.T) {
	d := startSim(t)
	c := dial(t, d.Addr(), time.Second)
	d.Garble(1)
	_, err := c.ReadInputRegisters(0, 2)
	wantCode(t, err, "MB003")
	// MB003 closes the connection.
	_, err = c.ReadInputRegisters(0, 2)
	wantCode(t, err, "MB001")
}

func TestProtocolIDNotZeroIsMB003(t *testing.T) {
	addr := scriptServer(t, func(req []byte) []byte {
		return []byte{req[0], req[1], 0x00, 0x01, 0x00, 0x05, 0x01, 0x03, 0x02, 0x00, 0x07}
	})
	c := dial(t, addr, time.Second)
	_, err := c.ReadHoldingRegisters(0, 1)
	wantCode(t, err, "MB003")
}

func TestShortReadIsMB003(t *testing.T) {
	addr := scriptServer(t, func(req []byte) []byte {
		// The length field says 9 bytes follow the length field, but only 3 do.
		return []byte{req[0], req[1], 0x00, 0x00, 0x00, 0x09, 0x01, 0x03, 0x06, 0x00}
	})
	c := dial(t, addr, time.Second)
	_, err := c.ReadHoldingRegisters(0, 3)
	wantCode(t, err, "MB003")
}

func TestTimeoutIsMB001(t *testing.T) {
	d := startSim(t)
	d.Delay(500 * time.Millisecond)
	c := dial(t, d.Addr(), 100*time.Millisecond)
	_, err := c.ReadHoldingRegisters(0, 1)
	wantCode(t, err, "MB001")
}

func TestRequestRejectsWriteFunctionCodes(t *testing.T) {
	c := &Client{}
	if _, err := c.request(0x06, 0, 1); !errors.Is(err, ErrForbiddenFunction) {
		t.Fatalf("request(0x06) = %v, want ErrForbiddenFunction", err)
	}
	for fc := 0; fc < 256; fc++ {
		if fc >= 1 && fc <= 4 {
			continue
		}
		if _, err := c.request(byte(fc), 0, 1); !errors.Is(err, ErrForbiddenFunction) {
			t.Fatalf("request(%d) = %v, want ErrForbiddenFunction", fc, err)
		}
	}
}

func TestExportedIdentifiers(t *testing.T) {
	allowed := map[string]bool{
		"Dial": true, "Client": true, "Close": true,
		"ReadCoils": true, "ReadDiscreteInputs": true, "ReadHoldingRegisters": true, "ReadInputRegisters": true,
		"Error": true, "ErrForbiddenFunction": true,
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	got := map[string]bool{}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Name.IsExported() {
					got[d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() {
							got[s.Name.Name] = true
						}
					case *ast.ValueSpec:
						for _, n := range s.Names {
							if n.IsExported() {
								got[n.Name] = true
							}
						}
					}
				}
			}
		}
	}
	for n := range got {
		if !allowed[n] {
			t.Errorf("exported identifier %s is not allowed", n)
		}
	}
	for n := range allowed {
		if !got[n] {
			t.Errorf("allowed identifier %s is missing", n)
		}
	}
}
