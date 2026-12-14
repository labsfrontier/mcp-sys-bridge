//! Newline-delimited JSON-RPC 2.0 transport over `stdin` / `stdout`.
//!
//! All structured diagnostics and tracing logs are emitted strictly to `stderr` so
//! `stdout` carries exclusively valid JSON-RPC 2.0 frames.

use tokio::io::{self, AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};

use crate::error::BridgeError;
use crate::protocol::JsonRpcResponse;
use crate::server::McpServer;

enum BoundedLine {
    Eof,
    Line(Vec<u8>),
    Oversized,
}

/// Runs the MCP JSON-RPC 2.0 server over process `stdin` and `stdout`.
///
/// # Errors
///
/// Returns [`BridgeError::Io`] or [`BridgeError::Serde`] on unrecoverable stream failure.
pub async fn run_stdio(server: McpServer) -> Result<(), BridgeError> {
    tracing::info!(
        target: "mcp_sys_bridge::transport::stdio",
        "starting MCP stdio JSON-RPC 2.0 transport"
    );
    let reader = BufReader::new(io::stdin());
    let writer = io::stdout();
    serve_stdio(server, reader, writer).await
}

/// Drives the newline-delimited JSON-RPC 2.0 loop over arbitrary async reader/writer streams.
///
/// Exposed for deterministic in-memory integration testing without spawning subprocesses.
///
/// # Errors
///
/// Returns [`BridgeError::Io`] or [`BridgeError::Serde`] if stream I/O or serialization fails.
pub async fn serve_stdio<R, W>(
    server: McpServer,
    mut reader: R,
    mut writer: W,
) -> Result<(), BridgeError>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let max_bytes = server.max_message_bytes();

    loop {
        let response = match read_bounded_line(&mut reader, max_bytes).await? {
            BoundedLine::Eof => break,
            BoundedLine::Oversized => {
                let err = BridgeError::MessageTooLarge { max_bytes };
                tracing::warn!(
                    target: "mcp_sys_bridge::transport::stdio",
                    max_bytes = max_bytes,
                    "discarded oversized stdio JSON-RPC line"
                );
                Some(JsonRpcResponse::from_error(None, &err))
            }
            BoundedLine::Line(bytes) => {
                let trimmed = trim_ascii_whitespace(&bytes);
                if trimmed.is_empty() {
                    continue;
                }
                server.handle_raw_message(trimmed).await
            }
        };

        if let Some(resp) = response {
            let mut serialized = serde_json::to_string(&resp)?;
            serialized.push('\n');
            writer.write_all(serialized.as_bytes()).await?;
            writer.flush().await?;
        }
    }

    tracing::info!(
        target: "mcp_sys_bridge::transport::stdio",
        "stdio transport reached EOF; shutting down cleanly"
    );
    Ok(())
}

async fn read_bounded_line<R>(reader: &mut R, max_bytes: usize) -> Result<BoundedLine, BridgeError>
where
    R: AsyncBufRead + Unpin,
{
    let mut line = Vec::new();
    let mut oversized = false;

    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if oversized {
                return Ok(BoundedLine::Oversized);
            }
            if line.is_empty() {
                return Ok(BoundedLine::Eof);
            }
            return Ok(BoundedLine::Line(line));
        }

        if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
            let slice = &available[..newline_pos];
            if !oversized {
                if line.len().saturating_add(slice.len()) > max_bytes {
                    oversized = true;
                    line.clear();
                } else {
                    line.extend_from_slice(slice);
                }
            }
            let consume_len = newline_pos.saturating_add(1);
            reader.consume(consume_len);
            if oversized {
                return Ok(BoundedLine::Oversized);
            }
            return Ok(BoundedLine::Line(line));
        }

        let chunk_len = available.len();
        if !oversized {
            if line.len().saturating_add(chunk_len) > max_bytes {
                oversized = true;
                line.clear();
            } else {
                line.extend_from_slice(available);
            }
        }
        reader.consume(chunk_len);
    }
}

fn trim_ascii_whitespace(mut bytes: &[u8]) -> &[u8] {
    while let Some((first, rest)) = bytes.split_first() {
        if first.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    while let Some((last, rest)) = bytes.split_last() {
        if last.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}
