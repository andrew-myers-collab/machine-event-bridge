package points

import (
	"math"
	"testing"

	"machinebridge/internal/config"
)

func pt(typ string) config.Point {
	return config.Point{Name: "p", Table: "holding", Type: typ, WordOrder: "big", Scale: 1}
}

func TestDecodeInt16Negative(t *testing.T) {
	if got := Decode(pt("int16"), []uint16{0xFFF6}); got != -10 {
		t.Fatalf("got %v, want -10", got)
	}
	if got := Decode(pt("uint16"), []uint16{0xFFF6}); got != 65526 {
		t.Fatalf("uint16 got %v, want 65526", got)
	}
}

func TestDecodeUint32WordOrder(t *testing.T) {
	raw := []uint16{0x0001, 0x0002}
	big := pt("uint32")
	if got := Decode(big, raw); got != 65538 {
		t.Fatalf("big got %v, want 65538", got)
	}
	little := pt("uint32")
	little.WordOrder = "little"
	if got := Decode(little, raw); got != 131073 {
		t.Fatalf("little got %v, want 131073", got)
	}
	if got := Decode(pt("int32"), []uint16{0xFFFF, 0xFFFE}); got != -2 {
		t.Fatalf("int32 got %v, want -2", got)
	}
}

func TestDecodeFloat32(t *testing.T) {
	// 1.5 is 0x3FC00000.
	if got := Decode(pt("float32"), []uint16{0x3FC0, 0x0000}); got != 1.5 {
		t.Fatalf("got %v, want 1.5", got)
	}
	little := pt("float32")
	little.WordOrder = "little"
	if got := Decode(little, []uint16{0x0000, 0x3FC0}); got != 1.5 {
		t.Fatalf("little got %v, want 1.5", got)
	}
}

func TestDecodeScale(t *testing.T) {
	p := pt("int16")
	p.Scale = 0.1
	if got := Decode(p, []uint16{221}); got != 22.1 {
		t.Fatalf("got %v, want 22.1", got)
	}
	if got := Decode(p, []uint16{0xFFF6}); got != -1 {
		t.Fatalf("got %v, want -1", got)
	}
}

func TestDeadbandSlowDrift(t *testing.T) {
	p := pt("float32")
	p.Deadband = 0.5
	last := 20.0
	fired := 0
	// Each step is 0.25. Compare with the last sent value, so every second step fires.
	for _, v := range []float64{20.25, 20.5, 20.75, 21.0} {
		if Changed(p, last, v) {
			fired++
			last = v
		}
	}
	if fired != 2 || last != 21.0 {
		t.Fatalf("fired %d times, last %v; want 2 and 21", fired, last)
	}
	q := pt("uint16")
	if !Changed(q, 5, 6) || Changed(q, 5, 5) {
		t.Fatal("deadband 0 must fire on any difference only")
	}
}

func TestNaNRules(t *testing.T) {
	p := pt("float32")
	nan := math.NaN()
	if Changed(p, nan, nan) {
		t.Fatal("NaN to NaN must not be a change")
	}
	if !Changed(p, nan, 1) || !Changed(p, 1, nan) {
		t.Fatal("NaN to number and number to NaN must be a change")
	}
	p.Deadband = 0.5
	if !Changed(p, 1, nan) {
		t.Fatal("number to NaN must be a change with a deadband")
	}
	if num(nan) != nil {
		t.Fatal("NaN must encode as null")
	}
}

func TestPlanMergesGap8(t *testing.T) {
	pts := []config.Point{
		{Name: "b", Table: "holding", Address: 9, Type: "uint16"},
		{Name: "a", Table: "holding", Address: 0, Type: "uint16"},
	}
	reqs := Plan(pts)
	if len(reqs) != 1 || reqs[0].Start != 0 || reqs[0].Qty != 10 || len(reqs[0].Points) != 2 {
		t.Fatalf("gap 8 must merge into one request 0..9, got %+v", reqs)
	}
	// A 32-bit point uses 2 registers.
	reqs = Plan([]config.Point{{Name: "c", Table: "input", Address: 4, Type: "float32"}})
	if len(reqs) != 1 || reqs[0].Qty != 2 {
		t.Fatalf("float32 must read 2 registers, got %+v", reqs)
	}
}

func TestPlanSplitsGap9(t *testing.T) {
	pts := []config.Point{
		{Name: "a", Table: "coil", Address: 0, Type: "bool"},
		{Name: "b", Table: "coil", Address: 10, Type: "bool"},
		{Name: "c", Table: "holding", Address: 0, Type: "uint16"},
	}
	reqs := Plan(pts)
	if len(reqs) != 3 {
		t.Fatalf("gap 9 must split, and tables never merge; got %+v", reqs)
	}
	if reqs[0].Table != "coil" || reqs[1].Start != 10 || reqs[2].Table != "holding" {
		t.Fatalf("unexpected order %+v", reqs)
	}
}
