//! Core MCP JSON-RPC 2.0 request router and capability dispatcher.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::diagnostics::{run_diagnostic, DiagnosticProbe};
use crate::error::BridgeError;
use crate::logs::{LogLevel, LogQuery, LogRing, MAX_LOG_QUERY_LIMIT};
use crate::protocol::{
    InitializeParams, InitializeResult, JsonRpcRequest, JsonRpcResponse, ResourceContent,
    ResourceDefinition, ResourceReadParams, ResourceReadResult, ResourcesCapability,
    ResourcesListResult, ServerCapabilities, ServerInfo, ToolCallParams, ToolCallResult,
    ToolDefinition, ToolsCapability, ToolsListResult, JSONRPC_VERSION, MAX_MESSAGE_BYTES,
    MCP_PROTOCOL_VERSION,
};
use crate::serial::SerialBridge;

/// Shared MCP server state handling JSON-RPC 2.0 requests across stdio and HTTP/SSE transports.
#[derive(Clone, Debug)]
pub struct McpServer {
    logs: LogRing,
    serial: SerialBridge,
    initialized: Arc<AtomicBool>,
    max_message_bytes: usize,
}

impl McpServer {
    /// Constructs a new [`McpServer`] wired to the provided [`LogRing`] and [`SerialBridge`].
    #[must_use]
    pub fn new(logs: LogRing, serial: SerialBridge) -> Self {
        Self {
            logs,
            serial,
            initialized: Arc::new(AtomicBool::new(false)),
            max_message_bytes: MAX_MESSAGE_BYTES,
        }
    }

    /// Overrides the maximum allowed single JSON-RPC frame size in bytes.
    #[must_use]
    pub fn with_max_message_bytes(mut self, max_bytes: usize) -> Self {
        self.max_message_bytes = max_bytes.max(64);
        self
    }

    /// Returns a reference to the shared structured log ring buffer.
    #[must_use]
    pub fn logs(&self) -> &LogRing {
        &self.logs
    }

    /// Returns a reference to the shared serial telemetry bridge.
    #[must_use]
    pub fn serial(&self) -> &SerialBridge {
        &self.serial
    }

    /// Returns the configured maximum JSON-RPC message size in bytes.
    #[must_use]
    pub fn max_message_bytes(&self) -> usize {
        self.max_message_bytes
    }

    /// Returns whether the client has completed MCP initialization.
    #[must_use]
    pub fn is_initialized(&self) -> bool {
        self.initialized.load(Ordering::Acquire)
    }

    /// Parses, validates, and dispatches a raw JSON-RPC 2.0 message payload.
    ///
    /// Returns `Ok(Some(response))` for requests and protocol errors, or `Ok(None)`
    /// for valid JSON-RPC notifications (messages without an `id`).
    pub async fn handle_raw_message(&self, raw: &[u8]) -> Option<JsonRpcResponse> {
        if raw.len() > self.max_message_bytes {
            let err = BridgeError::MessageTooLarge {
                max_bytes: self.max_message_bytes,
            };
            tracing::warn!(
                target: "mcp_sys_bridge::server",
                bytes = raw.len(),
                max_bytes = self.max_message_bytes,
                "rejected oversized JSON-RPC message"
            );
            return Some(JsonRpcResponse::from_error(None, &err));
        }

        let request: JsonRpcRequest = match serde_json::from_slice(raw) {
            Ok(req) => req,
            Err(err) => {
                let parse_err = BridgeError::ParseError(err.to_string());
                tracing::warn!(
                    target: "mcp_sys_bridge::server",
                    error = %parse_err,
                    "failed to parse JSON-RPC frame"
                );
                return Some(JsonRpcResponse::from_error(None, &parse_err));
            }
        };

        self.handle_request(request).await
    }

    /// Validates and dispatches a deserialized [`JsonRpcRequest`].
    pub async fn handle_request(&self, request: JsonRpcRequest) -> Option<JsonRpcResponse> {
        let id = request.id.clone();

        if request.jsonrpc.as_deref() != Some(JSONRPC_VERSION) {
            let err = BridgeError::InvalidRequest(
                "missing or unsupported 'jsonrpc' field (must be \"2.0\")".to_owned(),
            );
            return Some(JsonRpcResponse::from_error(id, &err));
        }

        let Some(method) = request.method.as_deref() else {
            let err = BridgeError::InvalidRequest("missing 'method' field".to_owned());
            return Some(JsonRpcResponse::from_error(id, &err));
        };

        if method.trim().is_empty() {
            let err = BridgeError::InvalidRequest("'method' field must not be empty".to_owned());
            return Some(JsonRpcResponse::from_error(id, &err));
        }

        // JSON-RPC 2.0 notifications omit `id` and must not produce a response payload.
        if id.is_none() {
            self.handle_notification(method, request.params);
            return None;
        }

        let outcome = self.dispatch_method(method, request.params).await;
        Some(match outcome {
            Ok(result) => JsonRpcResponse::success(id, result),
            Err(err) => {
                tracing::warn!(
                    target: "mcp_sys_bridge::server",
                    method = method,
                    code = err.jsonrpc_code(),
                    error = %err,
                    "JSON-RPC request returned error"
                );
                JsonRpcResponse::from_error(id, &err)
            }
        })
    }

    fn handle_notification(&self, method: &str, _params: Option<Value>) {
        match method {
            "notifications/initialized" => {
                self.initialized.store(true, Ordering::Release);
                tracing::info!(
                    target: "mcp_sys_bridge::server",
                    "MCP client completed initialization handshake"
                );
            }
            "notifications/cancelled" => {
                tracing::debug!(
                    target: "mcp_sys_bridge::server",
                    "received client cancellation notification"
                );
            }
            other => {
                tracing::debug!(
                    target: "mcp_sys_bridge::server",
                    method = other,
                    "ignoring unknown notification"
                );
            }
        }
    }

    async fn dispatch_method(
        &self,
        method: &str,
        params: Option<Value>,
    ) -> Result<Value, BridgeError> {
        match method {
            "initialize" => self.handle_initialize(params),
            "ping" => Ok(json!({})),
            "tools/list" => self.handle_tools_list(),
            "tools/call" => self.handle_tools_call(params).await,
            "resources/list" => self.handle_resources_list(),
            "resources/read" => self.handle_resources_read(params).await,
            unknown => Err(BridgeError::MethodNotFound(unknown.to_owned())),
        }
    }

    fn handle_initialize(&self, params: Option<Value>) -> Result<Value, BridgeError> {
        let init_params: InitializeParams = match params {
            Some(val) => serde_json::from_value(val).map_err(|err| {
                BridgeError::InvalidParams(format!("invalid initialize params: {err}"))
            })?,
            None => InitializeParams::default(),
        };

        let client_name = init_params
            .client_info
            .as_ref()
            .map_or("unknown", |info| info.name.as_str());
        let proto = init_params.protocol_version.as_deref();
        let requested_protocol = proto.unwrap_or("unspecified");
        tracing::info!(
            target: "mcp_sys_bridge::server",
            client = client_name,
            requested_protocol = requested_protocol,
            "handling MCP initialize request"
        );

        let result = InitializeResult {
            protocol_version: MCP_PROTOCOL_VERSION.to_owned(),
            capabilities: ServerCapabilities {
                tools: ToolsCapability {
                    list_changed: false,
                },
                resources: ResourcesCapability {
                    subscribe: false,
                    list_changed: false,
                },
            },
            server_info: ServerInfo {
                name: env!("CARGO_PKG_NAME").to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
            },
            instructions: "Safe read-only system diagnostics, structured log viewer, \
                           and virtual-serial (PTY) telemetry bridge."
                .to_owned(),
        };

        Ok(serde_json::to_value(result)?)
    }

    fn handle_tools_list(&self) -> Result<Value, BridgeError> {
        let tools = vec![
            ToolDefinition {
                name: "sys_diagnostics".to_owned(),
                description: "Run an allowlisted, read-only Linux system diagnostic probe \
                              (never spawns shells)."
                    .to_owned(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "probe": {
                            "type": "string",
                            "enum": DiagnosticProbe::allowlist(),
                            "description": "Allowlisted diagnostic probe to execute."
                        }
                    },
                    "required": ["probe"],
                    "additionalProperties": false
                }),
            },
            ToolDefinition {
                name: "read_logs".to_owned(),
                description: "Query recent structured telemetry logs from the bounded \
                              in-memory ring buffer with optional level and component filters."
                    .to_owned(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "level": {
                            "type": "string",
                            "enum": ["trace", "debug", "info", "warn", "error"],
                            "description": "Minimum severity level to return."
                        },
                        "component": {
                            "type": "string",
                            "description": "Case-insensitive subsystem/target substring filter."
                        },
                        "since_seq": {
                            "type": "integer",
                            "minimum": 0,
                            "description": "Return only entries with sequence number > since_seq."
                        },
                        "limit": {
                            "type": "integer",
                            "minimum": 1,
                            "maximum": MAX_LOG_QUERY_LIMIT,
                            "description": "Maximum number of most-recent matching logs."
                        }
                    },
                    "additionalProperties": false
                }),
            },
            ToolDefinition {
                name: "serial_send".to_owned(),
                description: "Send a framed ASCII diagnostic command over the virtual PTY or \
                              hardware serial link (e.g., PING, TEMP?, STATUS?, LED ON, LED OFF, \
                              TELEMETRY?, RESET)."
                    .to_owned(),
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "command": {
                            "type": "string",
                            "description": "Single-line ASCII command without CR/LF."
                        },
                        "timeout_ms": {
                            "type": "integer",
                            "minimum": 50,
                            "maximum": 5000,
                            "description": "Optional read timeout in milliseconds."
                        }
                    },
                    "required": ["command"],
                    "additionalProperties": false
                }),
            },
            ToolDefinition {
                name: "serial_status".to_owned(),
                description: "Return active serial bridge configuration, link status, and \
                              TX/RX/timeout counters."
                    .to_owned(),
                input_schema: json!({
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false
                }),
            },
            ToolDefinition {
                name: "serial_list".to_owned(),
                description: "List available system serial ports alongside the active virtual \
                              PTY or hardware endpoint."
                    .to_owned(),
                input_schema: json!({
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false
                }),
            },
        ];

        Ok(serde_json::to_value(ToolsListResult { tools })?)
    }

    async fn handle_tools_call(&self, params: Option<Value>) -> Result<Value, BridgeError> {
        let Some(raw_params) = params else {
            return Err(BridgeError::InvalidParams(
                "tools/call requires a params object".to_owned(),
            ));
        };
        let call: ToolCallParams = serde_json::from_value(raw_params).map_err(|err| {
            BridgeError::InvalidParams(format!("invalid tools/call params: {err}"))
        })?;

        let args = if call.arguments.is_null() {
            json!({})
        } else {
            call.arguments
        };

        let result = match call.name.as_str() {
            "sys_diagnostics" => self.tool_sys_diagnostics(args)?,
            "read_logs" => self.tool_read_logs(args)?,
            "serial_send" => self.tool_serial_send(args).await?,
            "serial_status" => self.tool_serial_status()?,
            "serial_list" => self.tool_serial_list()?,
            unknown => {
                return Err(BridgeError::MethodNotFound(format!(
                    "unknown MCP tool '{unknown}'"
                )));
            }
        };

        Ok(serde_json::to_value(result)?)
    }

    fn tool_sys_diagnostics(&self, args: Value) -> Result<ToolCallResult, BridgeError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            probe: String,
        }

        let parsed: Args = serde_json::from_value(args).map_err(|err| {
            BridgeError::InvalidParams(format!("invalid sys_diagnostics arguments: {err}"))
        })?;
        let report = run_diagnostic(&parsed.probe)?;
        ToolCallResult::ok_json(&report)
    }

    fn tool_read_logs(&self, args: Value) -> Result<ToolCallResult, BridgeError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            level: Option<String>,
            component: Option<String>,
            since_seq: Option<u64>,
            limit: Option<usize>,
        }

        let parsed: Args = serde_json::from_value(args).map_err(|err| {
            BridgeError::InvalidParams(format!("invalid read_logs arguments: {err}"))
        })?;
        let min_level = match parsed.level.as_deref() {
            Some(lvl) => Some(LogLevel::parse_str(lvl)?),
            None => None,
        };
        let snapshot = self.logs.query(&LogQuery {
            min_level,
            component: parsed.component,
            since_seq: parsed.since_seq,
            limit: parsed.limit,
        });
        ToolCallResult::ok_json(&snapshot)
    }

    async fn tool_serial_send(&self, args: Value) -> Result<ToolCallResult, BridgeError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            command: String,
            timeout_ms: Option<u64>,
        }

        let parsed: Args = serde_json::from_value(args).map_err(|err| {
            BridgeError::InvalidParams(format!("invalid serial_send arguments: {err}"))
        })?;
        let reply = self
            .serial
            .send_command(&parsed.command, parsed.timeout_ms)
            .await?;

        if reply.device_ok {
            ToolCallResult::ok_json(&reply)
        } else {
            ToolCallResult::error_json(&reply)
        }
    }

    fn tool_serial_status(&self) -> Result<ToolCallResult, BridgeError> {
        let status = self.serial.status();
        ToolCallResult::ok_json(&status)
    }

    fn tool_serial_list(&self) -> Result<ToolCallResult, BridgeError> {
        let ports = self.serial.list_ports();
        ToolCallResult::ok_json(&json!({ "ports": ports }))
    }

    fn handle_resources_list(&self) -> Result<Value, BridgeError> {
        let resources = vec![
            ResourceDefinition {
                uri: "logs://recent".to_owned(),
                name: "Recent Structured Logs".to_owned(),
                description: "Most recent structured telemetry records from the bounded log ring."
                    .to_owned(),
                mime_type: "application/json".to_owned(),
            },
            ResourceDefinition {
                uri: "serial://telemetry".to_owned(),
                name: "Virtual Serial Device Telemetry".to_owned(),
                description: "Live sensor and controller telemetry queried over the serial link."
                    .to_owned(),
                mime_type: "application/json".to_owned(),
            },
        ];

        Ok(serde_json::to_value(ResourcesListResult { resources })?)
    }

    async fn handle_resources_read(&self, params: Option<Value>) -> Result<Value, BridgeError> {
        let Some(raw_params) = params else {
            return Err(BridgeError::InvalidParams(
                "resources/read requires a params object".to_owned(),
            ));
        };
        let read_req: ResourceReadParams = serde_json::from_value(raw_params).map_err(|err| {
            BridgeError::InvalidParams(format!("invalid resources/read params: {err}"))
        })?;

        let text = match read_req.uri.as_str() {
            "logs://recent" => {
                let snapshot = self.logs.query(&LogQuery {
                    limit: Some(100),
                    ..LogQuery::default()
                });
                serde_json::to_string_pretty(&snapshot)?
            }
            "serial://telemetry" => {
                let telemetry = self.serial.read_telemetry().await?;
                serde_json::to_string_pretty(&telemetry)?
            }
            unknown => {
                return Err(BridgeError::UnknownResource(unknown.to_owned()));
            }
        };

        let result = ResourceReadResult {
            contents: vec![ResourceContent {
                uri: read_req.uri,
                mime_type: "application/json".to_owned(),
                text,
            }],
        };

        Ok(serde_json::to_value(result)?)
    }
}
