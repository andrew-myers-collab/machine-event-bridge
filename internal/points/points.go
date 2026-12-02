// Package points decodes register values, detects changes and plans merged read requests.
package points

import (
	"math"
	"slices"
	"strconv"

	"machinebridge/internal/config"
	"machinebridge/internal/modbus"
)

// MaxGap is the largest gap (registers or bits) that still merges two points into one request.
const MaxGap = 8

// Decode turns raw words into a value. For bit tables raw is [0] or [1].
// Value = raw x scale; a scaled value is rounded to 12 significant digits to hide float noise.
func Decode(p config.Point, raw []uint16) float64 {
	var v float64
	switch p.Type {
	case "bool":
		if raw[0] != 0 {
			v = 1
		}
	case "uint16":
		v = float64(raw[0])
	case "int16":
		v = float64(int16(raw[0]))
	case "uint32":
		v = float64(join(p, raw))
	case "int32":
		v = float64(int32(join(p, raw)))
	case "float32":
		v = float64(math.Float32frombits(join(p, raw)))
	}
	if p.Scale != 0 && p.Scale != 1 {
		v, _ = strconv.ParseFloat(strconv.FormatFloat(v*p.Scale, 'g', 12, 64), 64)
	}
	return v
}

// join makes one 32-bit value from two registers in the point word order.
func join(p config.Point, raw []uint16) uint32 {
	hi, lo := raw[0], raw[1]
	if p.WordOrder == "little" {
		hi, lo = lo, hi
	}
	return uint32(hi)<<16 | uint32(lo)
}

// Changed reports whether v must produce an event, given the last sent value.
// NaN equals NaN; NaN to number or number to NaN is a change.
func Changed(p config.Point, last, v float64) bool {
	ln, vn := math.IsNaN(last), math.IsNaN(v)
	if ln || vn {
		return ln != vn
	}
	if p.Deadband > 0 {
		return math.Abs(v-last) >= p.Deadband
	}
	return v != last
}

// Format prints a value in the shortest exact form.
func Format(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

// Request is one merged read.
type Request struct {
	Table  string
	Start  int
	Qty    int
	Points []config.Point
}

var tableOrder = []string{"coil", "discrete", "holding", "input"}

// Plan groups points by table, sorts them by address and merges neighbors into one request
// when the gap is MaxGap or less and the merged span stays within the quantity limit.
func Plan(pts []config.Point) []Request {
	var out []Request
	for _, table := range tableOrder {
		var group []config.Point
		for _, p := range pts {
			if p.Table == table {
				group = append(group, p)
			}
		}
		slices.SortStableFunc(group, func(a, b config.Point) int { return a.Address - b.Address })
		limit := 125
		if table == "coil" || table == "discrete" {
			limit = 2000
		}
		cur := -1
		for _, p := range group {
			end := p.Address + p.Width()
			if cur >= 0 {
				r := &out[cur]
				span := max(end, r.Start+r.Qty) - r.Start
				if p.Address-(r.Start+r.Qty) <= MaxGap && span <= limit {
					r.Qty = span
					r.Points = append(r.Points, p)
					continue
				}
			}
			out = append(out, Request{Table: table, Start: p.Address, Qty: p.Width(), Points: []config.Point{p}})
			cur = len(out) - 1
		}
	}
	return out
}

// Read runs all requests and returns the raw words of each point by name.
// One failed request fails the whole read.
func Read(c *modbus.Client, reqs []Request) (map[string][]uint16, error) {
	raws := map[string][]uint16{}
	for _, r := range reqs {
		switch r.Table {
		case "coil", "discrete":
			read := c.ReadCoils
			if r.Table == "discrete" {
				read = c.ReadDiscreteInputs
			}
			bits, err := read(r.Start, r.Qty)
			if err != nil {
				return nil, err
			}
			for _, p := range r.Points {
				var v uint16
				if bits[p.Address-r.Start] {
					v = 1
				}
				raws[p.Name] = []uint16{v}
			}
		default:
			read := c.ReadHoldingRegisters
			if r.Table == "input" {
				read = c.ReadInputRegisters
			}
			regs, err := read(r.Start, r.Qty)
			if err != nil {
				return nil, err
			}
			for _, p := range r.Points {
				off := p.Address - r.Start
				raws[p.Name] = slices.Clone(regs[off : off+p.Width()])
			}
		}
	}
	return raws, nil
}
