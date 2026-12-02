// Package config loads and checks the bridge JSON config.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"
)

// Duration is a time.Duration written as a Go duration string ("1s", "200ms").
type Duration time.Duration

// UnmarshalJSON parses a Go duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string such as \"1s\"")
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// Config is the whole bridge config.
type Config struct {
	IntakeURL      string   `json:"intake_url"`
	PollInterval   Duration `json:"poll_interval"`
	RequestTimeout Duration `json:"request_timeout"`
	MaxAttempts    int      `json:"max_attempts"`
	RetryBase      Duration `json:"retry_base"`
	RetryMax       Duration `json:"retry_max"`
	MaxQueue       int      `json:"max_queue"`
	DeadLetterFile string   `json:"dead_letter_file"`
	OfflineAfter   int      `json:"offline_after"`
	EmitInitial    bool     `json:"emit_initial"`
	Devices        []Device `json:"devices"`
}

// Device is one Modbus TCP server.
type Device struct {
	Name    string   `json:"name"`
	Address string   `json:"address"`
	UnitID  int      `json:"unit_id"`
	Timeout Duration `json:"timeout"`
	Points  []Point  `json:"points"`
}

// Point is one value to watch.
type Point struct {
	Name      string  `json:"name"`
	Table     string  `json:"table"`   // coil, discrete, holding, input
	Address   int     `json:"address"` // zero-based PDU address
	Type      string  `json:"type"`    // bool, uint16, int16, uint32, int32, float32
	WordOrder string  `json:"word_order,omitempty"`
	Scale     float64 `json:"scale,omitempty"`
	Deadband  float64 `json:"deadband,omitempty"`
}

// Width is the number of registers (or bits) the point uses.
func (p Point) Width() int {
	switch p.Type {
	case "uint32", "int32", "float32":
		return 2
	}
	return 1
}

var (
	tables = map[string]bool{"coil": true, "discrete": true, "holding": true, "input": true}
	types  = map[string]bool{"bool": true, "uint16": true, "int16": true, "uint32": true, "int32": true, "float32": true}
)

// Load reads and checks a config file.
func Load(path string) (*Config, error) {
	if path == "" {
		return nil, errors.New("config: -config FILE is required")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return Parse(b)
}

// Parse decodes config JSON, applies defaults and checks it. Unknown fields are an error.
func Parse(b []byte) (*Config, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var c Config
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if dec.More() {
		return nil, errors.New("config: extra data after the JSON object")
	}
	c.defaults()
	if err := c.check(); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return &c, nil
}

func (c *Config) defaults() {
	setDur(&c.PollInterval, time.Second)
	setDur(&c.RequestTimeout, 5*time.Second)
	setDur(&c.RetryBase, 200*time.Millisecond)
	setDur(&c.RetryMax, 10*time.Second)
	setInt(&c.MaxAttempts, 5)
	setInt(&c.MaxQueue, 10000)
	setInt(&c.OfflineAfter, 3)
	for i := range c.Devices {
		d := &c.Devices[i]
		setDur(&d.Timeout, 2*time.Second)
		for j := range d.Points {
			p := &d.Points[j]
			if p.Scale == 0 {
				p.Scale = 1
			}
			if p.WordOrder == "" {
				p.WordOrder = "big"
			}
		}
	}
}

func setDur(d *Duration, v time.Duration) {
	if *d == 0 {
		*d = Duration(v)
	}
}

func setInt(n *int, v int) {
	if *n == 0 {
		*n = v
	}
}

func (c *Config) check() error {
	u, err := url.Parse(c.IntakeURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("intake_url %q must be an http or https URL", c.IntakeURL)
	}
	for name, d := range map[string]Duration{"poll_interval": c.PollInterval, "request_timeout": c.RequestTimeout,
		"retry_base": c.RetryBase, "retry_max": c.RetryMax} {
		if d < 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}
	if c.RetryMax < c.RetryBase {
		return errors.New("retry_max must be >= retry_base")
	}
	if c.MaxAttempts < 1 || c.MaxQueue < 1 || c.OfflineAfter < 1 {
		return errors.New("max_attempts, max_queue and offline_after must be >= 1")
	}
	if c.DeadLetterFile == "" {
		return errors.New("dead_letter_file is required")
	}
	if len(c.Devices) == 0 {
		return errors.New("devices: at least one device is required")
	}
	names := map[string]bool{}
	for i, d := range c.Devices {
		at := fmt.Sprintf("devices[%d]", i)
		if err := checkName(d.Name); err != nil {
			return fmt.Errorf("%s.name: %w", at, err)
		}
		if names[d.Name] {
			return fmt.Errorf("%s.name: %q is used twice", at, d.Name)
		}
		names[d.Name] = true
		if _, _, err := net.SplitHostPort(d.Address); err != nil {
			return fmt.Errorf("%s.address: %v", at, err)
		}
		if d.UnitID < 0 || d.UnitID > 255 {
			return fmt.Errorf("%s.unit_id must be 0..255", at)
		}
		if d.Timeout < 0 {
			return fmt.Errorf("%s.timeout must be positive", at)
		}
		if err := checkPoints(at, d.Points); err != nil {
			return err
		}
	}
	return nil
}

func checkPoints(at string, pts []Point) error {
	if len(pts) == 0 {
		return fmt.Errorf("%s.points: at least one point is required", at)
	}
	names := map[string]bool{}
	for j, p := range pts {
		pat := fmt.Sprintf("%s.points[%d]", at, j)
		if err := checkName(p.Name); err != nil {
			return fmt.Errorf("%s.name: %w", pat, err)
		}
		if p.Name == "device" {
			return fmt.Errorf("%s.name: \"device\" is reserved for device events", pat)
		}
		if names[p.Name] {
			return fmt.Errorf("%s.name: %q is used twice", pat, p.Name)
		}
		names[p.Name] = true
		if !tables[p.Table] {
			return fmt.Errorf("%s.table: %q is not coil, discrete, holding or input", pat, p.Table)
		}
		if !types[p.Type] {
			return fmt.Errorf("%s.type: %q is not bool, uint16, int16, uint32, int32 or float32", pat, p.Type)
		}
		if (p.Table == "coil" || p.Table == "discrete") && p.Type != "bool" {
			return fmt.Errorf("%s.type: table %s needs type bool", pat, p.Table)
		}
		if p.Address < 0 || p.Address+p.Width() > 65536 {
			return fmt.Errorf("%s.address: %d is out of range 0..65535", pat, p.Address)
		}
		if p.WordOrder != "big" && p.WordOrder != "little" {
			return fmt.Errorf("%s.word_order: %q is not big or little", pat, p.WordOrder)
		}
		if p.Deadband < 0 {
			return fmt.Errorf("%s.deadband must be >= 0", pat)
		}
	}
	return nil
}

func checkName(s string) error {
	if s == "" {
		return errors.New("is required")
	}
	if strings.ContainsAny(s, "/ \t\r\n") {
		return fmt.Errorf("%q must not contain \"/\" or spaces", s)
	}
	return nil
}
