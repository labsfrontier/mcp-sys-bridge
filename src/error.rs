//! Error types and JSON-RPC 2.0 error code mappings for `mcp-sys-bridge`.

use thiserror::Error;

/// Standard JSON-RPC 2.0 error code: invalid JSON received by the server.
pub const JSONRPC_PARSE_ERROR: i32 = -32700;

/// Standard JSON-RPC 2.0 error code: JSON is not a valid request object.
pub const JSONRPC_INVALID_REQUEST: i32 = -32600;

/// Standard JSON-RPC 2.0 error code: method, tool, or endpoint does not exist.
pub const JSONRPC_METHOD_NOT_FOUND: i32 = -32601;

/// Standard JSON-RPC 2.0 error code: invalid method parameters or rejected input.
pub const JSONRPC_INVALID_PARAMS: i32 = -32602;

/// Standard JSON-RPC 2.0 error code: internal server or I/O error.
pub const JSONRPC_INTERNAL_ERROR: i32 = -32603;

/// Unified error type for all `mcp-sys-bridge` subsystems.
#[derive(Debug, Error)]
pub enum BridgeError {
    /// Failed to parse incoming JSON payload.
    #[error("parse error: {0}")]
    ParseError(String),

    /// Incoming message violated JSON-RPC 2.0 structural rules.
    #[error("invalid request: {0}")]
    InvalidRequest(String),

    /// Incoming message exceeded the configured byte limit.
    #[error("request exceeds maximum allowed size of {max_bytes} bytes")]
    MessageTooLarge {
        /// Configured byte limit.
        max_bytes: usize,
    },

    /// Requested JSON-RPC method or MCP tool does not exist.
    #[error("method not found: {0}")]
    MethodNotFound(String),

    /// Parameters were missing, malformed, or out of bounds.
    #[error("invalid params: {0}")]
    InvalidParams(String),

    /// Requested diagnostic probe was rejected by the security allowlist.
    #[error("disallowed diagnostic probe '{probe}': {reason}")]
    DisallowedCommand {
        /// The rejected probe or input string.
        probe: String,
        /// Explanation of why the probe was rejected.
        reason: String,
    },

    /// Requested MCP resource URI is unknown.
    #[error("unknown resource URI: {0}")]
    UnknownResource(String),

    /// Serial command did not receive a response before the timeout expired.
    #[error("serial read timed out after {timeout_ms} ms while waiting for '{command}'")]
    SerialTimeout {
        /// Command sent over the serial link.
        command: String,
        /// Timeout in milliseconds.
        timeout_ms: u64,
    },

    /// Serial or PTY subsystem encountered an operational error.
    #[error("serial bridge error: {0}")]
    SerialIo(String),

    /// System diagnostics probe failed to read OS state.
    #[error("diagnostic probe error: {0}")]
    DiagnosticIo(String),

    /// Underlying I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Serialization or deserialization error.
    #[error("JSON serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    /// Internal server error (e.g., poisoned mutex or failed task join).
    #[error("internal error: {0}")]
    Internal(String),
}

impl BridgeError {
    /// Maps this error to its canonical JSON-RPC 2.0 error code.
    #[must_use]
    pub fn jsonrpc_code(&self) -> i32 {
        match self {
            Self::ParseError(_) => JSONRPC_PARSE_ERROR,
            Self::InvalidRequest(_) | Self::MessageTooLarge { .. } => JSONRPC_INVALID_REQUEST,
            Self::MethodNotFound(_) => JSONRPC_METHOD_NOT_FOUND,
            Self::InvalidParams(_)
            | Self::DisallowedCommand { .. }
            | Self::UnknownResource(_) => JSONRPC_INVALID_PARAMS,
            Self::SerialTimeout { .. }
            | Self::SerialIo(_)
            | Self::DiagnosticIo(_)
            | Self::Io(_)
            | Self::Serde(_)
            | Self::Internal(_) => JSONRPC_INTERNAL_ERROR,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_every_error_variant_to_canonical_jsonrpc_code() {
        assert_eq!(
            BridgeError::ParseError("bad".to_owned()).jsonrpc_code(),
            JSONRPC_PARSE_ERROR
        );
        assert_eq!(
            BridgeError::InvalidRequest("missing".to_owned()).jsonrpc_code(),
            JSONRPC_INVALID_REQUEST
        );
        assert_eq!(
            BridgeError::MessageTooLarge { max_bytes: 128 }.jsonrpc_code(),
            JSONRPC_INVALID_REQUEST
        );
        assert_eq!(
            BridgeError::MethodNotFound("foo".to_owned()).jsonrpc_code(),
            JSONRPC_METHOD_NOT_FOUND
        );
        assert_eq!(
            BridgeError::InvalidParams("bad".to_owned()).jsonrpc_code(),
            JSONRPC_INVALID_PARAMS
        );
        assert_eq!(
            BridgeError::DisallowedCommand {
                probe: "rm".to_owned(),
                reason: "blocked".to_owned(),
            }
            .jsonrpc_code(),
            JSONRPC_INVALID_PARAMS
        );
        assert_eq!(
            BridgeError::UnknownResource("bad://uri".to_owned()).jsonrpc_code(),
            JSONRPC_INVALID_PARAMS
        );
        assert_eq!(
            BridgeError::SerialTimeout {
                command: "PING".to_owned(),
                timeout_ms: 500,
            }
            .jsonrpc_code(),
            JSONRPC_INTERNAL_ERROR
        );
        assert_eq!(
            BridgeError::SerialIo("io".to_owned()).jsonrpc_code(),
            JSONRPC_INTERNAL_ERROR
        );
        assert_eq!(
            BridgeError::DiagnosticIo("proc".to_owned()).jsonrpc_code(),
            JSONRPC_INTERNAL_ERROR
        );
        assert_eq!(
            BridgeError::Internal("err".to_owned()).jsonrpc_code(),
            JSONRPC_INTERNAL_ERROR
        );
    }
}
