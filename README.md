<p align="center">
  <img src="assets/emblem.jpg" alt="MCP-SYS-BRIDGE — by LIMITLESS (Barbu Mario-Mihael)" width="100%" />
</p>

# mcp-sys-bridge

**Author:** LIMITLESS (Barbu Mario-Mihael)

A production-grade Rust **Model Context Protocol (MCP)** server bridging AI coding agents to
safe read-only Linux system diagnostics, real-time structured telemetry logs, and a virtual or
hardware serial (UART/PTY) telemetry controller.

Built with `#![forbid(unsafe_code)]`, zero `.unwrap()` / `.expect()` / `panic!()` in production
and test code (enforced via `[lints.clippy]`), and dual JSON-RPC 2.0 transports (`stdio` and
`HTTP/SSE`).

---

## Architecture & Data Flow

```text
+----------------------------------+
|   AI Agent / MCP Client          |
|  (Claude Code, OpenCode, curl)   |
+----------------+-----------------+
                 |
                 |  JSON-RPC 2.0 (MCP 2024-11-05)
                 |  - Newline-delimited stdio (stdout: JSON only, stderr: logs)
                 |  - Axum HTTP/SSE (/sse, /messages, /logs/stream, /health)
                 v
+-------------------------------------------------------------------------+
|                            mcp-sys-bridge                               |
|                                                                         |
|  +-------------------------------------------------------------------+  |
|  |  McpServer (src/server.rs)                                        |  |
|  |  initialize | notifications/initialized | ping                    |  |
|  |  tools/list | tools/call | resources/list | resources/read        |  |
|  |  Strict JSON-RPC 2.0 validation (-32700..-32603) + 1 MiB cap      |  |
|  +---------------+--------------------+--------------------+---------+  |
|                  |                    |                    |            |
|                  v                    v                    v            |
|  +--------------------+  +----------------------+  +-----------------+  |
|  | Safe Diagnostics   |  | Structured Log Ring  |  | Serial Bridge   |  |
|  | (diagnostics.rs)   |  | (logs.rs)            |  | (serial.rs)     |  |
|  |                    |  |                      |  |                 |  |
|  | Strict allowlist   |  | Bounded VecDeque     |  | AsyncMutex +    |  |
|  | Shell-free /proc   |  | tracing Layer ->     |  | spawn_blocking  |  |
|  | read-only probes   |  | ring + broadcast SSE |  | serial2::Port   |  |
|  +---------+----------+  +----------+-----------+  +--------+--------+  |
+------------|------------------------|-----------------------|-----------+
             v                        v                       v
   +-------------------+    +-------------------+   +--------------------+
   | /proc/uptime      |    | stderr tracing    |   | Linux PTY Pair     |
   | /proc/loadavg     |    | logs://recent     |   | (/dev/pts/<N>) or  |
   | /proc/meminfo     |    | GET /logs/stream  |   | /dev/ttyUSB* UART  |
   | /proc/<pid>/comm  |    +-------------------+   |                    |
   | allowlisted env   |                            | In-process sim     |
   +-------------------+                            | firmware thread:   |
                                                    | PING, TEMP?, LED,  |
                                                    | STATUS?, TELEMETRY?|
                                                    +--------------------+
```

---

## Capabilities

### MCP Lifecycle & Protocol
- `initialize` — negotiates MCP protocol version `2024-11-05` and advertises tool/resource capabilities.
- `notifications/initialized` — marks session ready and emits zero response frames (per JSON-RPC 2.0 notification rules).
- `ping` — lightweight liveness probe.
- `tools/list`, `tools/call`, `resources/list`, `resources/read`.
- Canonical JSON-RPC 2.0 error codes: `-32700` (Parse Error), `-32600` (Invalid Request / Oversized Frame), `-32601` (Method or Tool Not Found), `-32602` (Invalid Params / Disallowed Probe), `-32603` (Internal / Serial Timeout Error).

### MCP Tools

| Tool | Arguments | Description |
| --- | --- | --- |
| `sys_diagnostics` | `{"probe": "uptime" \| "loadavg" \| "memory" \| "host" \| "processes" \| "env_summary" \| "summary"}` | Executes a strict allowlist of shell-free, read-only Linux `/proc` & OS probes. Rejects shell metacharacters, traversal, and unlisted probes with `-32602`. |
| `read_logs` | `{"level"?, "component"?, "since_seq"?, "limit"?}` | Queries the bounded thread-safe structured log ring buffer (captures all `tracing` events via `LogRingLayer`). |
| `serial_send` | `{"command": string, "timeout_ms"?: 50..5000}` | Sends a single framed ASCII command over the virtual PTY or hardware UART (`PING`, `TEMP?`, `STATUS?`, `LED ON`, `LED OFF`, `TELEMETRY?`, `RESET`) and waits for a newline-terminated reply. |
| `serial_status` | `{}` | Returns serial operating mode (`virtual_pty` / `hardware`), device path, baud rate, and TX/RX/timeout/error counters. |
| `serial_list` | `{}` | Lists discovered system serial ports alongside the active bridge endpoint. |

### MCP Resources

| Resource URI | MIME Type | Description |
| --- | --- | --- |
| `logs://recent` | `application/json` | Snapshot of recent structured logs plus ring capacity and wrap-around eviction counters. |
| `serial://telemetry` | `application/json` | Live controller telemetry queried via `TELEMETRY?` over the serial link. |

### HTTP / SSE Endpoints (`--transport http`)

| Method & Path | Purpose |
| --- | --- |
| `GET /health` | Liveness probe returning service version, initialization state, and active serial device path. |
| `GET /sse` | Classic MCP SSE stream: emits `event: endpoint` with `/messages?session_id=<uuid>`, then streams session JSON-RPC responses as `event: message`. |
| `POST /messages` | JSON-RPC 2.0 endpoint. Routes response to the SSE stream (`202 Accepted`) when `?session_id=<uuid>` is provided, or returns synchronous `200 OK` JSON when stateless. |
| `GET /logs/stream` | Real-time SSE stream (`event: log`) fanning out live structured telemetry records from `LogRing`. |

---

## Serial Crate Design Note

`mcp-sys-bridge` uses [`serial2`](https://crates.io/crates/serial2) combined with [`nix`](https://crates.io/crates/nix) POSIX PTY primitives (`posix_openpt`, `grantpt`, `unlockpt`, `ptsname_r`, `poll`) instead of `serialport`. `serial2` is pure Rust on Linux with zero `libudev-dev` C system dependency, ensuring reproducible offline builds and clean CI execution while opening genuine `/dev/pts/<N>` PTY slaves and physical `/dev/ttyUSB*` UART devices through the exact same `SerialPort` interface.

---

## Build & Run

### Prerequisites
- Rust stable toolchain (Edition 2021) on Linux

### Build and Test

```bash
# Run full unit + integration test suite with all warnings denied
RUSTFLAGS="-D warnings" cargo test

# Build release binary
cargo build --release
```

### Run over `stdio` (default, virtual PTY mode)

```bash
cargo run -- --transport stdio
```

### Run over `HTTP/SSE`

```bash
cargo run -- --transport http --bind 127.0.0.1:8080
```

### Connect to an External Hardware Serial Device

```bash
cargo run -- --transport stdio --serial-device /dev/ttyUSB0 --baud 115200
```

### CLI Options

| Flag | Environment Variable | Default | Description |
| --- | --- | --- | --- |
| `--transport <stdio\|http>` | `MCP_TRANSPORT` | `stdio` | Transport mode |
| `--bind <ADDR:PORT>` | `MCP_BIND` | `127.0.0.1:8080` | Bind socket for HTTP/SSE mode |
| `--serial-device <PATH>` | `MCP_SERIAL_DEVICE` | *(virtual PTY)* | External serial device path |
| `--baud <RATE>` | `MCP_SERIAL_BAUD` | `115200` | Serial baud rate |
| `--serial-timeout-ms <MS>` | `MCP_SERIAL_TIMEOUT_MS` | `1000` | Default per-command read timeout |
| `--log-capacity <N>` | `MCP_LOG_CAPACITY` | `512` | In-memory log ring capacity |
| `--log-filter <EXPR>` | `RUST_LOG` | `info` | `tracing` filter directive (stderr only) |

---

## Live JSON-RPC 2.0 Transcripts

Captured directly by piping newline-delimited JSON-RPC 2.0 requests into the compiled
`mcp-sys-bridge --transport stdio` binary (`stdout` carries strictly JSON-RPC frames;
all `tracing` logs are emitted to `stderr`).

### 1. Handshake (`initialize` + `notifications/initialized`)

Request:
```json
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"smoke-test","version":"1.0"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
```

Response (`notifications/initialized` emits no response frame):
```json
{
  "jsonrpc": "2.0",
  "id": 1,
  "result": {
    "capabilities": {
      "resources": {
        "listChanged": false,
        "subscribe": false
      },
      "tools": {
        "listChanged": false
      }
    },
    "instructions": "Safe read-only system diagnostics, structured log viewer, and virtual-serial (PTY) telemetry bridge.",
    "protocolVersion": "2024-11-05",
    "serverInfo": {
      "name": "mcp-sys-bridge",
      "version": "0.1.0"
    }
  }
}
```

### 2. Safe Read-Only Diagnostics (`sys_diagnostics`) vs. Shell-Injection Rejection

Allowlisted request:
```json
{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"sys_diagnostics","arguments":{"probe":"uptime"}}}
```

Response:
```json
{
  "jsonrpc": "2.0",
  "id": 4,
  "result": {
    "content": [
      {
        "text": "{\n  \"probe\": \"uptime\",\n  \"data\": {\n    \"uptime_seconds\": 983.02,\n    \"idle_seconds\": 6807.62,\n    \"formatted\": \"0d 0h 16m 23s\"\n  }\n}",
        "type": "text"
      }
    ],
    "isError": false
  }
}
```

Disallowed / shell-injection request:
```json
{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"sys_diagnostics","arguments":{"probe":"uptime; cat /etc/passwd"}}}
```

Response (`-32602 Invalid Params`):
```json
{
  "jsonrpc": "2.0",
  "id": 5,
  "error": {
    "code": -32602,
    "message": "disallowed diagnostic probe 'uptime; cat /etc/passwd': forbidden shell or path metacharacters detected"
  }
}
```

### 3. Virtual Serial Port (PTY) Telemetry Bridge (`serial_send` & `serial://telemetry`)

Requests:
```json
{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"serial_send","arguments":{"command":"PING"}}}
{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"serial_send","arguments":{"command":"LED ON"}}}
{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"serial_send","arguments":{"command":"STATUS?"}}}
{"jsonrpc":"2.0","id":9,"method":"resources/read","params":{"uri":"serial://telemetry"}}
```

Responses:
```json
{
  "jsonrpc": "2.0",
  "id": 6,
  "result": {
    "content": [
      {
        "text": "{\n  \"command\": \"PING\",\n  \"response\": \"PONG\",\n  \"device_ok\": true,\n  \"latency_ms\": 0,\n  \"device_path\": \"/dev/pts/2\"\n}",
        "type": "text"
      }
    ],
    "isError": false
  }
}
```
```json
{
  "jsonrpc": "2.0",
  "id": 7,
  "result": {
    "content": [
      {
        "text": "{\n  \"command\": \"LED ON\",\n  \"response\": \"OK LED=ON\",\n  \"device_ok\": true,\n  \"latency_ms\": 0,\n  \"device_path\": \"/dev/pts/2\"\n}",
        "type": "text"
      }
    ],
    "isError": false
  }
}
```
```json
{
  "jsonrpc": "2.0",
  "id": 8,
  "result": {
    "content": [
      {
        "text": "{\n  \"command\": \"STATUS?\",\n  \"response\": \"STATUS LED=ON TEMP=24.70C UPTIME_MS=1 RX=3 TX=3 ERR=0\",\n  \"device_ok\": true,\n  \"latency_ms\": 0,\n  \"device_path\": \"/dev/pts/2\"\n}",
        "type": "text"
      }
    ],
    "isError": false
  }
}
```
```json
{
  "jsonrpc": "2.0",
  "id": 9,
  "result": {
    "contents": [
      {
        "mimeType": "application/json",
        "text": "{\n  \"device_path\": \"/dev/pts/2\",\n  \"mode\": \"virtual_pty\",\n  \"firmware\": \"sim-ctrl-1.2.0\",\n  \"temp_c\": 24.75,\n  \"voltage_v\": 3.31,\n  \"led_on\": true,\n  \"uptime_ms\": 2,\n  \"rx_frames\": 4,\n  \"tx_frames\": 4,\n  \"errors\": 0\n}",
        "uri": "serial://telemetry"
      }
    ]
  }
}
```

### 4. Structured Log Viewer (`read_logs`)

Request:
```json
{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"read_logs","arguments":{"limit":3}}}
```

Response:
```json
{
  "jsonrpc": "2.0",
  "id": 10,
  "result": {
    "content": [
      {
        "text": "{\n  \"capacity\": 512,\n  \"retained\": 10,\n  \"evicted_total\": 0,\n  \"latest_seq\": 10,\n  \"entries\": [\n    {\n      \"seq\": 8,\n      \"timestamp\": \"2026-12-13T16:53:04.160058875Z\",\n      \"level\": \"info\",\n      \"component\": \"mcp_sys_bridge::serial\",\n      \"message\": \"serial command exchange completed\",\n      \"fields\": {\n        \"command\": \"LED ON\",\n        \"device_ok\": \"true\",\n        \"latency_ms\": \"0\",\n        \"response\": \"OK LED=ON\"\n      }\n    }\n  ]\n}",
        "type": "text"
      }
    ],
    "isError": false
  }
}
```

---

## Agent Integration Examples

### Claude Code (`.mcp.json` / `claude_desktop_config.json`)

```json
{
  "mcpServers": {
    "mcp-sys-bridge": {
      "command": "/path/to/mcp-sys-bridge/target/release/mcp-sys-bridge",
      "args": ["--transport", "stdio", "--log-filter", "info"]
    }
  }
}
```

### OpenCode (`opencode.json`)

```json
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "sys-bridge-stdio": {
      "type": "local",
      "command": [
        "/path/to/mcp-sys-bridge/target/release/mcp-sys-bridge",
        "--transport",
        "stdio"
      ],
      "enabled": true
    },
    "sys-bridge-http": {
      "type": "remote",
      "url": "http://127.0.0.1:8080/sse",
      "enabled": false
    }
  }
}
```

---

## Security & Reliability Model

- **Zero Shell Execution**: `sys_diagnostics` never invokes `/bin/sh` or `std::process::Command`. All host probes read strictly scoped `/proc` files and OS APIs directly in safe Rust, fronted by a strict allowlist and metacharacter filter.
- **Environment Redaction**: `env_summary` exposes only 7 non-sensitive diagnostic keys (`HOSTNAME`, `LANG`, `PWD`, `RUST_LOG`, `SHELL`, `TERM`, `USER`) plus `PATH` entry count; secrets and tokens are never read or serialized.
- **Memory-Safe Framing**: Both `stdio` and `HTTP` enforce a hard single-message size cap (`MAX_MESSAGE_BYTES = 1 MiB`). Oversized stdio lines are drained in O(1) memory without disconnecting valid subsequent requests; HTTP enforces `DefaultBodyLimit` and returns `413 Payload Too Large` with JSON-RPC `-32600`.
- **Serial Wire Isolation**: Outgoing serial commands reject embedded `\r`, `\n`, and `\0` to prevent frame smuggling; external device paths reject `..` and non-device prefixes; concurrent callers serialize via `tokio::sync::Mutex` and execute blocking I/O on Tokio's blocking pool (`spawn_blocking`) with bounded deadlines.
- **No Unchecked Panics or Unsafe Code**: `#![forbid(unsafe_code)]` across the crate, with Clippy denying `unwrap_used`, `expect_used`, `panic`, `todo`, and `unimplemented`.

---

## License

**Proprietary Source-Available License — Strict Security & Evaluation Only (All Rights Reserved).** Copyright (c) 2026 **LIMITLESS (Barbu Mario-Mihael)**. Strictly for authorized technical/security evaluation; modification, redistribution, commercial use, or resale without prior explicit written consent of the author is prohibited. See [LICENSE](LICENSE).