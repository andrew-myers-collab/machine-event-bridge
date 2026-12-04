# machine-event-bridge

[![ci](https://github.com/andrew-myers-collab/machine-event-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/andrew-myers-collab/machine-event-bridge/actions/workflows/ci.yml)

## Problem

Many machines show their state only as Modbus TCP registers. Downstream systems want events such as "count changed" or "machine went offline", not raw polls. This bridge polls Modbus TCP registers with a read-only client written on the Go standard library. It turns value changes into JSON events and posts them to an HTTP intake. The intake contract is the same as the sibling project `event-relay-go`. Failed deliveries retry with backoff and then go to a dead-letter file that you can replay.

## Quick start (Go 1.25)

```sh
go run ./cmd/demo                                              # sim device + fake intake, 12 polls, replay
go run ./cmd/bridge check -config cmd/demo/demo_config.json    # validate a config
go test ./...                                                  # 35 tests
```

Commands of the bridge:

| Command | What it does | Exit codes |
|---|---|---|
| `bridge run -config FILE.json` | Polls until SIGINT or SIGTERM. Logs one line per event and per delivery outcome to stderr. | 0 clean stop, 2 config error |
| `bridge probe -config FILE.json -device NAME -point NAME` | Reads one point once. Prints `NAME raw=[...] value=<v>`. | 0, 1 Modbus error, 2 config error |
| `bridge replay -config FILE.json` | Posts each dead-letter line again. Removes delivered lines. Prints `replayed N, still dead M`. | 0 if M = 0, else 1 |
| `bridge check -config FILE.json` | Validates the config only. | 0 or 2 |

## Config

Unknown fields are an error. Durations are Go duration strings (`"1s"`, `"200ms"`). See `cmd/demo/demo_config.json`.

| Field | Default | Meaning |
|---|---|---|
| `intake_url` | required | HTTP or HTTPS URL of the intake |
| `poll_interval` | `1s` | Time between polls of each device |
| `request_timeout` | `5s` | HTTP timeout per delivery attempt |
| `max_attempts` | 5 | Attempts before an event goes to the dead-letter file |
| `retry_base`, `retry_max` | `200ms`, `10s` | Backoff base and cap |
| `max_queue` | 10000 | In-memory queue size; a full queue sends new events to the dead-letter file |
| `dead_letter_file` | required | JSONL file |
| `offline_after` | 3 | Failed polls in a row before `machine.device.offline` |
| `emit_initial` | false | Send `machine.point.initial` on the first good read of each point |
| `devices[].name`, `address`, `unit_id`, `timeout` | timeout `2s` | Device name, `host:port`, Modbus unit ID 0..255 |
| `points[].name` | required | Point name (no `/`, no spaces, not `device`) |
| `points[].table` | required | `coil` (FC01), `discrete` (FC02), `holding` (FC03), `input` (FC04) |
| `points[].address` | 0 | Zero-based PDU address. Data model register 40001 is holding address 0 |
| `points[].type` | required | `bool`, `uint16`, `int16`, `uint32`, `int32`, `float32`. Coils and discrete inputs need `bool` |
| `points[].word_order` | `big` | `big` (high word first) or `little`, for 32-bit types |
| `points[].scale` | 1 | Value = raw x scale |
| `points[].deadband` | 0 | Minimum change from the last sent value that produces an event |

## Function codes used, and why no write codes exist

The client in `internal/modbus` sends only FC01 Read Coils, FC02 Read Discrete Inputs, FC03 Read Holding Registers and FC04 Read Input Registers. A bridge that only observes a machine must not be able to change it. So the package has no write function, no write constant and no flag to enable one. The private `request` function returns `ErrForbiddenFunction` for every other code. A test parses the package source with `go/parser` and fails if the exported identifiers differ from this set: `Dial`, `Client`, `Close`, `ReadCoils`, `ReadDiscreteInputs`, `ReadHoldingRegisters`, `ReadInputRegisters`, `Error`, `ErrForbiddenFunction`. The simulated device counts any write request (FC05, 06, 15, 16, 22, 23). The tests and the demo check that the count is 0. One negative control test sends raw FC06 bytes and sees the count go to 1.

Client errors:

| Code | Meaning |
|---|---|
| MB001 | Connect or I/O timeout, or the connection closed |
| MB002 | Exception response (code 0x01 to 0x0B, with its name) |
| MB003 | Malformed or mismatched response (transaction ID, protocol ID, unit ID, function code, byte count, short read). The connection closes. |
| MB004 | Quantity or address out of range, checked before send |

## Event types and body

`machine.point.initial`, `machine.point.changed`, `machine.device.offline`, `machine.device.online`.

```json
{"event_id": "DEMO-PRESS-01/temperature_c/1764489600123", "event_type": "machine.point.changed",
 "device": "DEMO-PRESS-01", "point": "temperature_c", "old": 21.5, "new": 22.1, "raw": [221],
 "ts": "2026-11-30T08:00:00.123Z", "seq": 42}
```

`event_id` is `<device>/<point or "device">/<poll time, Unix ms>`. It is built once, so retries and replay send the same ID. The poll time is kept strictly increasing per device, so two polls in the same millisecond do not share an ID. `seq` counts events per bridge process. `old` is absent on initial and device events. A NaN or infinite value is sent as absent, because JSON has no value for it.

## Intake contract

The same contract as `event-relay-go` (`internal/relay/http.go` in that repository): `POST <intake_url>` with a JSON object body and the header `Idempotency-Key` (equal to `event_id`). The body also carries `event_id` and `event_type`; the relay routes on `event_type`. Answers: 202 new, 200 duplicate (both mean delivered), 400 bad body, 413 too large, 503 shutting down. `internal/fakeintake` follows this contract and dedups by `Idempotency-Key`.

## Retry and dead letter

- One sender goroutine, FIFO, with an in-memory queue bounded by `max_queue`.
- 2xx is delivered. 408, 429, 5xx and network errors retry. Other 4xx go to the dead-letter file at once.
- Delay = min(retry_max, retry_base x 2^(attempt-1)), with equal jitter: half fixed, half random. The random source is injectable, so tests are exact.
- Dead-letter reasons: `not_retryable`, `max_attempts`, `queue_full`, `shutdown`. On shutdown, queued events go to the dead-letter file.
- Each dead-letter write appends one line and calls `Sync`:

```json
{"event": {...}, "attempts": 3, "last_error": "HTTP 503", "reason": "max_attempts", "dead_at": "2026-11-30T08:00:05Z"}
```

- `bridge replay` posts each line once. Delivered lines are removed by a write to a temp file, `Sync` and rename. The other lines stay unchanged.

## Sample output

The code runs and is tested only in GitHub Actions; the computer where it was written does not allow new compiled programs. This is the real demo output from the GitHub Actions run on Linux (ports and retry delays change per run). The CI job also uploads it as the artifact `demo-output-<os>`.

```
== sim device DEMO-PRESS-01 at 127.0.0.1:38261, intake http://127.0.0.1:42947/events
== sim device DEMO-PRESS-02 at 127.0.0.1:36429, intake http://127.0.0.1:42947/events
poll 1  DEMO-PRESS-01 cycle_count initial 1200       -> 202
poll 1  DEMO-PRESS-01 bad_point initial 0            -> 202
poll 1  DEMO-PRESS-01 running initial 1              -> 503 retry in 155ms -> 202
poll 1  DEMO-PRESS-01 temperature_c initial 21.5     -> 202
poll 1  DEMO-PRESS-02 cycle_count initial 50         -> 503 retry in 121ms -> 202
poll 1  DEMO-PRESS-02 running initial 0              -> 202
poll 1  DEMO-PRESS-02 pressure_bar initial 6         -> 503 retry in 136ms -> 202
poll 2  DEMO-PRESS-01 temperature_c 21.5 -> 22.1     -> 202
poll 3  DEMO-PRESS-01 cycle_count 1200 -> 1201       -> 503 retry in 134ms -> 202
poll 3  DEMO-PRESS-02 running 0 -> 1                 -> 202
poll 4  DEMO-PRESS-01 bad_point 0 -> 1               -> DEAD HTTP 422 (not retryable)
poll 5  DEMO-PRESS-02 pressure_bar 6 -> 6.5          -> 202
poll 6  DEMO-PRESS-02 cycle_count 50 -> 51           -> 202
poll 8  DEMO-PRESS-01 device offline                 -> 503 retry in 142ms -> 202
poll 9  DEMO-PRESS-01 device online                  -> 202
poll 9  DEMO-PRESS-01 cycle_count 1201 -> 1210       -> 503 retry in 177ms -> 202
poll 10 DEMO-PRESS-01 running 1 -> 0                 -> 202
poll 11 DEMO-PRESS-01 temperature_c 22.1 -> 22.7     -> 503 retry in 119ms -> 202
poll 12 DEMO-PRESS-02 cycle_count 51 -> 52           -> 202
== replay: replayed 1, still dead 0
== polls 12, events 19, delivered 19, retries 7, dead letters 1
== write requests seen by device: 0
```

The demo starts two simulated devices and the fake intake on 127.0.0.1. The intake answers 503 to every third request and 422 to a `bad_point` change. Device 01 drops its connection on polls 6 to 8. After poll 12 the intake is "fixed" and the demo replays the dead-letter file. The demo exits 0 when no write request reached a device and no dead letter is left.

## Design notes

- Standard library only; `go.mod` has no `require` lines. No reflection in project code, no cgo, no generic types of its own.
- Layout: `cmd/bridge`, `cmd/demo`, `internal/modbus` (client), `internal/sim` (simulated device), `internal/points` (decode, change detection, request plan, poller), `internal/post` (sender, retry, dead letter, replay), `internal/config`, `internal/fakeintake`.
- Request plan: per device, points are grouped by table and sorted by address. Neighbors merge into one request when the gap is 8 registers (or bits) or fewer and the span stays within 125 registers or 2000 bits. 32-bit types use 2 registers. One failed request fails the whole device poll.
- Change rule: with deadband 0, any difference fires. With deadband > 0, an event fires when |new - last sent| >= deadband, so slow drift still fires. NaN equals NaN; NaN to number and number to NaN are changes.
- A scaled value is rounded to 12 significant digits, so 221 x 0.1 prints as 22.1.
- Concurrency: one goroutine per device poller, one sender, one mutex per poller. CI runs `go test -race`.
- After any read error the poller closes the connection and dials again on the next poll.

## Limits

- No persistence across restart other than the dead-letter file.
- PDU addresses only; no 1-based data model addresses in the config.
- One sender; one slow intake slows all devices' deliveries.
- No Modbus RTU, serial, TLS, OPC UA, metrics endpoint or config reload.
- Do not run `bridge replay` while `bridge run` writes the same dead-letter file.
- The exported-identifier test checks top-level names and methods, not struct fields (`Error.Code`, `Error.Exception`, `Error.Msg`).

## References

- Modbus Application Protocol Specification V1.1b3 (function codes 01 to 04, quantity limits, exception codes, bit and register encoding).
- Modbus Messaging on TCP/IP Implementation Guide V1.0b (MBAP header, ADU size).
- RFC 9110 HTTP Semantics (status code classes).

All data is synthetic. Device names such as `DEMO-PRESS-01` and all values are made up.

## License

MIT. See [LICENSE](LICENSE).
