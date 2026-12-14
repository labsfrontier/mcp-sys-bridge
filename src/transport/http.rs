//! Axum HTTP + Server-Sent Events (SSE) transport for [`crate::server::McpServer`].
//!
//! Exposed endpoints:
//! - `GET /health` — liveness and bridge metadata check
//! - `GET /sse` — MCP SSE stream issuing an `endpoint` event and forwarding session responses
//! - `POST /messages` — JSON-RPC 2.0 entrypoint (stateless or routed to an active `?session_id=`)
//! - `GET /logs/stream` — real-time SSE stream of structured telemetry log entries

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::stream::{self, Stream, StreamExt};
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{BroadcastStream, ReceiverStream};
use uuid::Uuid;

use crate::error::BridgeError;
use crate::protocol::JsonRpcResponse;
use crate::server::McpServer;

/// Bounded per-session outbound SSE message queue depth.
const SSE_SESSION_QUEUE_DEPTH: usize = 64;

/// Additional body buffer above `max_message_bytes` so handlers can return JSON-RPC errors
/// before Axum's hard body limit cuts off truly huge payloads.
const HARD_BODY_LIMIT_MARGIN: usize = 4_096;

type SessionMap = HashMap<String, mpsc::Sender<String>>;

fn lock_sessions(sessions: &Mutex<SessionMap>) -> MutexGuard<'_, SessionMap> {
    sessions.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone)]
struct HttpState {
    server: McpServer,
    sessions: Arc<Mutex<SessionMap>>,
}

impl HttpState {
    fn new(server: McpServer) -> Self {
        Self {
            server,
            sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn register_session(&self) -> (String, mpsc::Receiver<String>) {
        let session_id = Uuid::new_v4().to_string();
        let (tx, rx) = mpsc::channel(SSE_SESSION_QUEUE_DEPTH);
        let mut guard = lock_sessions(&self.sessions);
        guard.insert(session_id.clone(), tx);
        (session_id, rx)
    }

    fn get_session(&self, session_id: &str) -> Option<mpsc::Sender<String>> {
        let guard = lock_sessions(&self.sessions);
        guard.get(session_id).cloned()
    }

    fn remove_session(&self, session_id: &str) {
        let mut guard = lock_sessions(&self.sessions);
        guard.remove(session_id);
    }
}

struct SessionDropGuard {
    session_id: String,
    sessions: Arc<Mutex<SessionMap>>,
}

impl Drop for SessionDropGuard {
    fn drop(&mut self) {
        let mut guard = lock_sessions(&self.sessions);
        guard.remove(&self.session_id);
    }
}

#[derive(Debug, Deserialize)]
struct MessageQuery {
    session_id: Option<String>,
}

/// Builds the Axum [`Router`] exposing all MCP HTTP/SSE endpoints.
#[must_use]
pub fn build_router(server: McpServer) -> Router {
    let body_limit = server
        .max_message_bytes()
        .saturating_add(HARD_BODY_LIMIT_MARGIN);
    let state = HttpState::new(server);

    Router::new()
        .route("/health", get(health_handler))
        .route("/sse", get(sse_handler))
        .route("/messages", post(messages_handler))
        .route("/logs/stream", get(logs_stream_handler))
        .layer(DefaultBodyLimit::max(body_limit))
        .with_state(state)
}

/// Starts the HTTP/SSE server bound to `bind_addr` until Ctrl-C / termination signal.
///
/// # Errors
///
/// Returns [`BridgeError::Io`] if binding or serving the TCP listener fails.
pub async fn run_http(server: McpServer, bind_addr: SocketAddr) -> Result<(), BridgeError> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;

    tracing::info!(
        target: "mcp_sys_bridge::transport::http",
        bind_addr = %local_addr,
        "starting MCP HTTP/SSE transport"
    );

    let router = build_router(server);
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!(
        target: "mcp_sys_bridge::transport::http",
        "shutdown signal received; stopping HTTP/SSE server"
    );
}

async fn health_handler(State(state): State<HttpState>) -> Json<serde_json::Value> {
    Json(json!({
        "status": "ok",
        "service": env!("CARGO_PKG_NAME"),
        "version": env!("CARGO_PKG_VERSION"),
        "initialized": state.server.is_initialized(),
        "serial_device": state.server.serial().device_path(),
    }))
}

async fn sse_handler(
    State(state): State<HttpState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (session_id, rx) = state.register_session();
    let endpoint_path = format!("/messages?session_id={session_id}");
    tracing::info!(
        target: "mcp_sys_bridge::transport::http",
        session_id = session_id.as_str(),
        "SSE client connected"
    );

    let guard = Arc::new(SessionDropGuard {
        session_id,
        sessions: Arc::clone(&state.sessions),
    });

    let initial = stream::once(async move {
        Ok::<Event, Infallible>(Event::default().event("endpoint").data(endpoint_path))
    });

    let messages = ReceiverStream::new(rx).map(move |payload| {
        let _keep_alive = Arc::clone(&guard);
        Ok::<Event, Infallible>(Event::default().event("message").data(payload))
    });

    let combined = initial.chain(messages);
    Sse::new(combined).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
}

async fn messages_handler(
    State(state): State<HttpState>,
    Query(query): Query<MessageQuery>,
    body: Bytes,
) -> Response {
    let max_bytes = state.server.max_message_bytes();
    if body.len() > max_bytes {
        let err = BridgeError::MessageTooLarge { max_bytes };
        let resp = JsonRpcResponse::from_error(None, &err);
        return (StatusCode::PAYLOAD_TOO_LARGE, Json(resp)).into_response();
    }

    let maybe_sender = if let Some(ref sid) = query.session_id {
        match state.get_session(sid) {
            Some(tx) => Some((sid.clone(), tx)),
            None => {
                let err = BridgeError::InvalidRequest(format!("unknown SSE session_id '{sid}'"));
                let resp = JsonRpcResponse::from_error(None, &err);
                return (StatusCode::NOT_FOUND, Json(resp)).into_response();
            }
        }
    } else {
        None
    };

    let response = state.server.handle_raw_message(&body).await;

    match (maybe_sender, response) {
        (Some((sid, tx)), Some(resp)) => {
            if let Ok(serialized) = serde_json::to_string(&resp) {
                if tx.try_send(serialized).is_err() {
                    state.remove_session(&sid);
                    tracing::warn!(
                        target: "mcp_sys_bridge::transport::http",
                        session_id = sid.as_str(),
                        "SSE session channel full or closed; removed session"
                    );
                }
            }
            (StatusCode::ACCEPTED, Json(resp)).into_response()
        }
        (Some(_), None) | (None, None) => StatusCode::ACCEPTED.into_response(),
        (None, Some(resp)) => (StatusCode::OK, Json(resp)).into_response(),
    }
}

async fn logs_stream_handler(
    State(state): State<HttpState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = state.server.logs().subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|item| async move {
        match item {
            Ok(entry) => serde_json::to_string(&entry)
                .ok()
                .map(|payload| Ok(Event::default().event("log").data(payload))),
            Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(skipped)) => {
                let payload = json!({ "lagged_events": skipped }).to_string();
                Some(Ok(Event::default().event("lagged").data(payload)))
            }
        }
    });

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keep-alive"),
    )
}
