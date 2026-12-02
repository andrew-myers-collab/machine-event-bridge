package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDemoConfig(t *testing.T) {
	c, err := Load("../../cmd/demo/demo_config.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Devices) != 2 || c.Devices[0].Name != "DEMO-PRESS-01" || c.Devices[1].Name != "DEMO-PRESS-02" {
		t.Fatalf("devices %+v", c.Devices)
	}
	if time.Duration(c.RetryBase) != 200*time.Millisecond || c.OfflineAfter != 3 || !c.EmitInitial {
		t.Fatalf("config %+v", c)
	}
	p := c.Devices[0].Points[1] // bad_point has no scale or word_order: defaults apply
	if p.Scale != 1 || p.WordOrder != "big" {
		t.Fatalf("defaults not applied: %+v", p)
	}
}

const base = `{"intake_url": "http://127.0.0.1:8080/events", "dead_letter_file": "dead.jsonl",
 "devices": [{"name": "DEMO-PRESS-01", "address": "127.0.0.1:5020", "unit_id": 1,
   "points": [{"name": "p", "table": "%TABLE%", "address": 0, "type": "uint16"}]}]%EXTRA%}`

func cfg(table, extra string) []byte {
	return []byte(strings.NewReplacer("%TABLE%", table, "%EXTRA%", extra).Replace(base))
}

func TestUnknownFieldIsAnError(t *testing.T) {
	if _, err := Parse(cfg("holding", "")); err != nil {
		t.Fatalf("base config: %v", err)
	}
	_, err := Parse(cfg("holding", `, "poll_intervall": "1s"`))
	if err == nil || !strings.Contains(err.Error(), "poll_intervall") {
		t.Fatalf("got %v, want unknown field error", err)
	}
}

func TestBadTableAndTypeAreErrors(t *testing.T) {
	if _, err := Parse(cfg("register", "")); err == nil || !strings.Contains(err.Error(), "table") {
		t.Fatalf("got %v, want table error", err)
	}
	// A coil can only hold a bool.
	if _, err := Parse(cfg("coil", "")); err == nil || !strings.Contains(err.Error(), "needs type bool") {
		t.Fatalf("got %v, want type error", err)
	}
}
