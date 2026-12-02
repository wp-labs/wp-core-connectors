# UDP Sink Migration Design

Date: 2026-12-02  
Status: Approved for implementation planning  
Source: `wp-connectors` `src/udp/`  
Target: `wp-core-connectors` `src/sinks/udp.rs` (TCP-style layout)

## Goal

Migrate the plain UDP sink from `wp-connectors` into `wp-core-connectors` with **behavior/config parity**, structured like the existing TCP sink (`SinkFactory` + `SinkDefProvider` + `builtin` catalog). Leave `wp-connectors` unchanged for now.

## Non-goals

- Framing, TLS, codec, LinkRecovery, rate limiting
- OML / `sink_records_with_meta`
- Changing `NetWriter::connect_udp` or syslog UDP transport
- Removing or re-exporting UDP from `wp-connectors`
- Separate integration test crate under `tests/`

## Architecture

| Item | Decision |
|------|----------|
| File | New single module `src/sinks/udp.rs` (mirror `tcp.rs` shape, not complexity) |
| Export | `pub mod udp` in `src/sinks/mod.rs` |
| Spec | `UdpSinkSpec::from_resolved(&ResolvedSinkSpec)` |
| Runtime | `UdpSink` with owned `tokio::net::UdpSocket` (not `NetWriter`) |
| Factory | `UdpFactory`: `kind = "udp"`, build → `SinkHandle` |
| Catalog | Builtin id `udp_sink`; `SinkDefProvider` uses `builtin::sink_def("udp_sink")` |
| Registration | Caller registers `UdpFactory` (same pattern as `TcpFactory`); README example updated |

Transport stays independent of `NetWriter` so configurable `send_buffer_size` matches the source sink without changing syslog’s hardcoded 4MB UDP buffer.

## Components

### `UdpSinkSpec`

- Fields: `addr: String`, `port: u16`, `send_buffer_size: usize`
- Parse rules:
  - `addr`: required string
  - `port`: optional, default `514`, must be `1..=65535` if set
  - `send_buffer_size`: optional, default `65536`
- Helper: `target_addr()` → `"{addr}:{port}"`

### `UdpSink`

- Fields: `socket`, `target`, `sent_cnt`
- `connect`:
  1. Bind ephemeral `0.0.0.0:0`
  2. `socket2::SockRef::set_send_buffer_size(send_buffer_size)`
  3. `connect(target)`
- Traits:
  - `AsyncCtrl`: `stop` / `reconnect` are no-ops
  - `AsyncRecordSink`: `Raw::fmt_record` then `sink_str`; batch loops per record
  - `AsyncRawDataSink`: one datagram per `sink_str` / `sink_bytes`; batches loop per item
- Logging: connect success; first-send preview (string truncated to 64 chars)

### `UdpFactory`

- `validate_spec` / `build` via `UdpSinkSpec::from_resolved` + `UdpSink::connect`
- Ignore `SinkBuildCtx.rate_limit_rps` (source parity)
- `sink_def()` → builtin `udp_sink`

### Builtin `udp_sink`

```text
id: udp_sink
kind: udp
origin: builtin:udp_sink
default_params:
  addr = "127.0.0.1"
  port = 514
  send_buffer_size = 65536
allow_override:
  addr, port, send_buffer_size, protocol
```

`protocol` is listed only to satisfy the existing invariant that every sink def allows overriding `protocol`. UDP does not read or interpret `protocol`.

## Data flow

```text
TOML type=udp
  → UdpFactory::build
  → UdpSinkSpec::from_resolved
  → UdpSink::connect
  → SinkHandle

runtime:
  sink_record  → Raw fmt → sink_str → socket.send (1 datagram)
  sink_str / sink_bytes → socket.send (1 datagram)
  *_batch → one send per item
```

## Error handling

| Case | Handling |
|------|----------|
| Missing/invalid config | `SinkReason::core_conf()` with detail |
| Bind / buffer / connect / send I/O | `.source_err(SinkReason::Sink, "...")` |
| Control plane | `stop` / `reconnect` return `Ok(())` |

No broken-socket marking and no reconnect backoff (connectionless UDP).

## Testing

Inline `#[cfg(test)]` in `udp.rs`, plus a small builtin assertion if useful:

1. Spec defaults and validation (port 514, custom port, missing addr, invalid port, send buffer default/custom)
2. Factory `kind == "udp"`
3. Local UDP echo: str/bytes/batch → one datagram per message
4. Builtin: `udp_sink` exists; `allow_override` includes `addr`, `port`, `send_buffer_size`, `protocol`

## Files to touch

- `src/sinks/udp.rs` (new)
- `src/sinks/mod.rs` (export)
- `src/builtin.rs` (`udp_sink` def + optional test)
- `README.md` (register `UdpFactory` in example)
- `Cargo.toml` — no new deps (`socket2` already present)

## Success criteria

- Config and send semantics match `wp-connectors` UDP sink
- Factory/builtin registration match TCP-style core patterns
- Unit tests above pass
- `wp-connectors` left unchanged
