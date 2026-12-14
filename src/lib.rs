//! `mcp-sys-bridge`: Production-grade Rust Model Context Protocol (MCP) server for
//! safe system diagnostics, structured telemetry logs, and virtual-serial (PTY) control.
//!
//! # Architecture
//!
//! - [`protocol`]: Strict JSON-RPC 2.0 and MCP message types.
//! - [`server::McpServer`]: Protocol lifecycle and tool/resource dispatcher.
//! - [`diagnostics`]: Shell-free, allowlisted Linux `/proc` system probes.
//! - [`logs`]: Bounded thread-safe structured log ring buffer and `tracing` layer.
//! - [`serial`]: Real Linux PTY virtual controller and hardware UART telemetry bridge.
//! - [`transport`]: Newline-delimited `stdio` and Axum `HTTP/SSE` transports.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod diagnostics;
pub mod error;
pub mod logs;
pub mod protocol;
pub mod serial;
pub mod server;
pub mod transport;

pub use error::BridgeError;
pub use logs::{LogEntry, LogLevel, LogQuery, LogRing, LogRingLayer, LogSnapshot};
pub use serial::{SerialBridge, SerialConfig, SerialMode, SerialStatus, SerialTelemetry};
pub use server::McpServer;
