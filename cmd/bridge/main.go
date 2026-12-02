// Command bridge polls Modbus TCP registers and posts change events to an HTTP intake.
//
//	bridge run    -config FILE.json
//	bridge probe  -config FILE.json -device NAME -point NAME
//	bridge replay -config FILE.json
//	bridge check  -config FILE.json
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"machinebridge/internal/config"
	"machinebridge/internal/modbus"
	"machinebridge/internal/points"
	"machinebridge/internal/post"
)

const usage = `usage:
  bridge run    -config FILE.json
  bridge probe  -config FILE.json -device NAME -point NAME
  bridge replay -config FILE.json
  bridge check  -config FILE.json`

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	cmd := args[0]
	switch cmd {
	case "run", "probe", "replay", "check":
	default:
		fmt.Fprintln(stderr, usage)
		return 2
	}
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "config file (JSON)")
	device := fs.String("device", "", "device name (probe only)")
	point := fs.String("point", "", "point name (probe only)")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	switch cmd {
	case "check":
		fmt.Fprintln(stdout, "config OK")
		return 0
	case "probe":
		return probe(cfg, *device, *point, stdout, stderr)
	case "replay":
		return replay(cfg, stdout, stderr)
	}
	return runBridge(cfg, stderr)
}

func probe(cfg *config.Config, device, point string, stdout, stderr io.Writer) int {
	for _, d := range cfg.Devices {
		if d.Name != device {
			continue
		}
		for _, p := range d.Points {
			if p.Name != point {
				continue
			}
			c, err := modbus.Dial(d.Address, byte(d.UnitID), time.Duration(d.Timeout))
			if err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			defer c.Close()
			raws, err := points.Read(c, points.Plan([]config.Point{p}))
			if err != nil {
				fmt.Fprintln(stderr, err)
				return 1
			}
			raw := raws[p.Name]
			fmt.Fprintf(stdout, "%s raw=%v value=%s\n", p.Name, raw, points.Format(points.Decode(p, raw)))
			return 0
		}
		fmt.Fprintf(stderr, "config: device %q has no point %q\n", device, point)
		return 2
	}
	fmt.Fprintf(stderr, "config: no device %q\n", device)
	return 2
}

func replay(cfg *config.Config, stdout, stderr io.Writer) int {
	client := &http.Client{Timeout: time.Duration(cfg.RequestTimeout)}
	n, m, err := post.Replay(context.Background(), cfg.DeadLetterFile, cfg.IntakeURL, client)
	fmt.Fprintf(stdout, "replayed %d, still dead %d\n", n, m)
	if err != nil {
		fmt.Fprintln(stderr, "replay:", err)
		return 1
	}
	if m > 0 {
		return 1
	}
	return 0
}

func runBridge(cfg *config.Config, stderr io.Writer) int {
	logger := log.New(stderr, "", log.LstdFlags)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	sender := post.NewSender(post.Options{
		URL:         cfg.IntakeURL,
		Client:      &http.Client{Timeout: time.Duration(cfg.RequestTimeout)},
		MaxAttempts: cfg.MaxAttempts,
		RetryBase:   time.Duration(cfg.RetryBase),
		RetryMax:    time.Duration(cfg.RetryMax),
		MaxQueue:    cfg.MaxQueue,
		DeadLetter:  &post.DeadLetter{Path: cfg.DeadLetterFile},
		OnOutcome:   func(o post.Outcome) { logger.Println(o.String()) },
	})
	// The sender gets its own context so it stops after the pollers.
	sendCtx, stopSend := context.WithCancel(context.Background())
	sendDone := make(chan struct{})
	go func() {
		sender.Run(sendCtx)
		close(sendDone)
	}()

	var seq atomic.Int64
	var wg sync.WaitGroup
	for _, d := range cfg.Devices {
		p := points.NewPoller(d, cfg.OfflineAfter, cfg.EmitInitial, &seq, func(ev post.Event) {
			logger.Printf("event %s %s", ev.EventType, ev.EventID)
			sender.Enqueue(ev)
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.Run(ctx, time.Duration(cfg.PollInterval), logger.Printf)
			p.Close()
		}()
	}
	logger.Printf("bridge started: %d devices, intake %s", len(cfg.Devices), cfg.IntakeURL)

	<-ctx.Done()
	wg.Wait()
	stopSend()
	<-sendDone
	st := sender.Stats()
	logger.Printf("bridge stopped: events %d, delivered %d, retries %d, dead letters %d",
		st.Events, st.Delivered, st.Retries, st.Dead)
	return 0
}
