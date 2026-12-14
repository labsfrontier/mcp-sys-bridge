//! JSON-RPC 2.0 and Model Context Protocol (MCP) message types.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::BridgeError;

/// Required JSON-RPC version field.
pub const JSONRPC_VERSION: &str = "2.0";

/// Supported Model Context Protocol revision.
pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

/// Hard upper bound (1 MiB) on any single JSON-RPC frame to guard against memory exhaustion.
pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;

/// JSON-RPC 2.0 request identifier (string or integer).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RequestId {
    /// Numeric identifier.
    Number(i64),
    /// String identifier.
    String(String),
}

/// Raw JSON-RPC 2.0 incoming request or notification envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    /// Must be `"2.0"`. Optional during deserialization so missing versions yield `-32600`.
    pub jsonrpc: Option<String>,
    /// Present for requests, omitted for notifications.
    #[serde(default)]
    pub id: Option<RequestId>,
    /// Target RPC method name.
    pub method: Option<String>,
    /// Optional structured parameters object or array.
    #[serde(default)]
    pub params: Option<Value>,
}

/// JSON-RPC 2.0 error payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JsonRpcError {
    /// Standard JSON-RPC 2.0 error code.
    pub code: i32,
    /// Human-readable error message.
    pub message: String,
    /// Optional structured diagnostic metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

/// JSON-RPC 2.0 response envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    /// Always `"2.0"`.
    pub jsonrpc: String,
    /// Echoed request identifier, or `null` when the request could not be parsed.
    pub id: Option<RequestId>,
    /// Present on success.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Present on error.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    /// Constructs a successful JSON-RPC 2.0 response.
    #[must_use]
    pub fn success(id: Option<RequestId>, result: Value) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Constructs a JSON-RPC 2.0 error response from a [`BridgeError`].
    #[must_use]
    pub fn from_error(id: Option<RequestId>, err: &BridgeError) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_owned(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code: err.jsonrpc_code(),
                message: err.to_string(),
                data: None,
            }),
        }
    }
}

/// Client identification sent in `initialize`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientInfo {
    /// Client application name.
    pub name: String,
    /// Client version string.
    pub version: String,
}

/// Parameters for the MCP `initialize` request.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeParams {
    /// Protocol version requested by the client.
    #[serde(default)]
    pub protocol_version: Option<String>,
    /// Client capabilities object.
    #[serde(default)]
    pub capabilities: Value,
    /// Optional client metadata.
    #[serde(default)]
    pub client_info: Option<ClientInfo>,
}

/// Server metadata returned by `initialize`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerInfo {
    /// Server package name.
    pub name: String,
    /// Server crate version.
    pub version: String,
}

/// Tool capability declaration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolsCapability {
    /// Whether the server emits dynamic tool list change notifications.
    pub list_changed: bool,
}

/// Resource capability declaration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourcesCapability {
    /// Whether clients may subscribe to individual resources.
    pub subscribe: bool,
    /// Whether the server emits dynamic resource list change notifications.
    pub list_changed: bool,
}

/// Capabilities advertised by `mcp-sys-bridge`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerCapabilities {
    /// Tool capability settings.
    pub tools: ToolsCapability,
    /// Resource capability settings.
    pub resources: ResourcesCapability,
}

/// Result returned by `initialize`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResult {
    /// Negotiated protocol version.
    pub protocol_version: String,
    /// Advertised server capabilities.
    pub capabilities: ServerCapabilities,
    /// Server identity and version.
    pub server_info: ServerInfo,
    /// Short usage instructions for connected AI agents.
    pub instructions: String,
}

/// MCP tool metadata returned by `tools/list`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDefinition {
    /// Unique tool name.
    pub name: String,
    /// Human- and model-readable description of what the tool does.
    pub description: String,
    /// JSON Schema describing accepted `arguments`.
    pub input_schema: Value,
}

/// Result returned by `tools/list`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolsListResult {
    /// Available MCP tools.
    pub tools: Vec<ToolDefinition>,
}

/// Parameters for `tools/call`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallParams {
    /// Name of the tool to invoke.
    pub name: String,
    /// Optional JSON object of tool arguments.
    #[serde(default)]
    pub arguments: Value,
}

/// Content item inside a tool call response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContentBlock {
    /// Content MIME discriminator (`"text"`).
    #[serde(rename = "type")]
    pub content_type: String,
    /// UTF-8 text payload (often structured JSON).
    pub text: String,
}

impl ContentBlock {
    /// Creates a plain-text MCP content block.
    #[must_use]
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            content_type: "text".to_owned(),
            text: text.into(),
        }
    }
}

/// Result returned by `tools/call`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallResult {
    /// Content blocks returned to the caller.
    pub content: Vec<ContentBlock>,
    /// Indicates whether the tool completed with a domain-level error.
    pub is_error: bool,
}

impl ToolCallResult {
    /// Builds a successful JSON-formatted tool response.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::Serde`] if `payload` cannot be serialized to JSON.
    pub fn ok_json<T: Serialize>(payload: &T) -> Result<Self, BridgeError> {
        let text = serde_json::to_string_pretty(payload)?;
        Ok(Self {
            content: vec![ContentBlock::text(text)],
            is_error: false,
        })
    }

    /// Builds a domain-error JSON-formatted tool response (`isError: true`).
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::Serde`] if `payload` cannot be serialized to JSON.
    pub fn error_json<T: Serialize>(payload: &T) -> Result<Self, BridgeError> {
        let text = serde_json::to_string_pretty(payload)?;
        Ok(Self {
            content: vec![ContentBlock::text(text)],
            is_error: true,
        })
    }
}

/// MCP resource descriptor returned by `resources/list`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceDefinition {
    /// Canonical resource URI (e.g., `logs://recent`).
    pub uri: String,
    /// Human-readable resource title.
    pub name: String,
    /// Description of the resource contents.
    pub description: String,
    /// MIME type of the returned text payload.
    pub mime_type: String,
}

/// Result returned by `resources/list`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourcesListResult {
    /// Available resources.
    pub resources: Vec<ResourceDefinition>,
}

/// Parameters for `resources/read`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceReadParams {
    /// Resource URI to read.
    pub uri: String,
}

/// Single content item returned by `resources/read`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceContent {
    /// Resource URI.
    pub uri: String,
    /// MIME type of `text`.
    pub mime_type: String,
    /// Resource contents.
    pub text: String,
}

/// Result returned by `resources/read`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceReadResult {
    /// Resource contents array.
    pub contents: Vec<ResourceContent>,
}
