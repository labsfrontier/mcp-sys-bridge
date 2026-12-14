//! CLI entrypoint for `mcp-sys-bridge`.

#![forbid(unsafe_code)]

use std::io;
use std::net::SocketAddr;
use std::process::ExitCode;

use clap::{Parser, ValueEnum};
use tracing_subscriber::fmt;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

use mcp_sys_bridge::error::BridgeError;
use mcp_sys_bridge::logs::{LogRing, LogRingLayer, DEFAULT_LOG_CAPACITY};
use mcp_sys_bridge::serial::{
    SerialBridge, SerialConfig, DEFAULT_BAUD_RATE, DEFAULT_SERIAL_TIMEOUT_MS,
};
use mcp_sys_bridge::server::McpServer;
use mcp_sys_bridge::transport;

/// Supported MCP transport modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum TransportMode {
    /// Newline-delimited JSON-RPC 2.0 over stdin/stdout (logs routed strictly to stderr).
    Stdio,
    /// HTTP/SSE server exposing `/sse`, `/messages`, `/logs/stream`, and `/health`.
    Http,
}

/// Command-line configuration for `mcp-sys-bridge`.
#[derive(Debug, Parser)]
#[command(
    name = "mcp-sys-bridge",
    version,
    about = "MCP server for safe diagnostics, structured logs, and PTY serial telemetry."
)]
struct Cli {
    /// Transport protocol to serve.
    #[arg(long, value_enum, default_value_t = TransportMode::Stdio, env = "MCP_TRANSPORT")]
    transport: TransportMode,

    /// Socket address to bind when `--transport http` is active.
    #[arg(long, default_value = "127.0.0.1:8080", env = "MCP_BIND")]
    bind: SocketAddr,

    /// Optional external serial device path (e.g. `/dev/ttyUSB0`). Omit for virtual PTY mode.
    #[arg(long, env = "MCP_SERIAL_DEVICE")]
    serial_device: Option<String>,

    /// Serial line baud rate.
    #[arg(long, default_value_t = DEFAULT_BAUD_RATE, env = "MCP_SERIAL_BAUD")]
    baud: u32,

    /// Default per-command serial read timeout in milliseconds.
    #[arg(long, default_value_t = DEFAULT_SERIAL_TIMEOUT_MS, env = "MCP_SERIAL_TIMEOUT_MS")]
    serial_timeout_ms: u64,

    /// Maximum number of structured log entries retained in the in-memory ring buffer.
    #[arg(long, default_value_t = DEFAULT_LOG_CAPACITY, env = "MCP_LOG_CAPACITY")]
    log_capacity: usize,

    /// Tracing filter directive (e.g. `info`, `debug`, `mcp_sys_bridge=debug`).
    #[arg(long, default_value = "info", env = "RUST_LOG")]
    log_filter: String,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let log_ring = LogRing::new(cli.log_capacity);
    init_tracing(&cli.log_filter, log_ring.clone());

    match run(cli, log_ring).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(
                target: "mcp_sys_bridge::main",
                error = %err,
                "bridge exited with error"
            );
            eprintln!("mcp-sys-bridge error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn init_tracing(filter_expr: &str, log_ring: LogRing) {
    let env_filter = EnvFilter::try_new(filter_expr).unwrap_or_else(|_| EnvFilter::new("info"));
    let stderr_layer = fmt::layer()
        .with_writer(io::stderr)
        .with_target(true)
        .with_ansi(false);
    let ring_layer = LogRingLayer::new(log_ring);

    let _ = tracing_subscriber::registry()
        .with(env_filter)
        .with(stderr_layer)
        .with(ring_layer)
        .try_init();
}

async fn run(cli: Cli, log_ring: LogRing) -> Result<(), BridgeError> {
    let serial_cfg = SerialConfig {
        device_path: cli.serial_device,
        baud_rate: cli.baud,
        default_timeout_ms: cli.serial_timeout_ms,
    };
    let serial = SerialBridge::from_config(&serial_cfg)?;
    let server = McpServer::new(log_ring, serial);

    match cli.transport {
        TransportMode::Stdio => transport::stdio::run_stdio(server).await,
        TransportMode::Http => transport::http::run_http(server, cli.bind).await,
    }
}
