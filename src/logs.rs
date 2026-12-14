//! Bounded, thread-safe structured log ring buffer with real-time broadcast streaming
//! and `tracing_subscriber::Layer` integration.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::Context;
use tracing_subscriber::Layer;

use crate::error::BridgeError;

/// Default maximum number of log records retained in memory.
pub const DEFAULT_LOG_CAPACITY: usize = 512;

/// Broadcast channel buffer capacity for real-time SSE log subscribers.
const LOG_BROADCAST_CAPACITY: usize = 256;

/// Hard upper bound on rows returned by a single `read_logs` call.
pub const MAX_LOG_QUERY_LIMIT: usize = 500;

/// Ordered severity level for structured log records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    /// Fine-grained diagnostic tracing.
    Trace,
    /// Developer debugging information.
    Debug,
    /// Normal operational milestones.
    Info,
    /// Recoverable or notable anomalies.
    Warn,
    /// Failures requiring operator attention.
    Error,
}

impl LogLevel {
    /// Parses a case-insensitive severity filter string.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidParams`] for unknown severity names.
    pub fn parse_str(value: &str) -> Result<Self, BridgeError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "trace" => Ok(Self::Trace),
            "debug" => Ok(Self::Debug),
            "info" => Ok(Self::Info),
            "warn" | "warning" => Ok(Self::Warn),
            "error" => Ok(Self::Error),
            other => Err(BridgeError::InvalidParams(format!(
                "invalid log level '{other}': expected trace, debug, info, warn, or error"
            ))),
        }
    }
}

impl From<&Level> for LogLevel {
    fn from(level: &Level) -> Self {
        match *level {
            Level::TRACE => Self::Trace,
            Level::DEBUG => Self::Debug,
            Level::INFO => Self::Info,
            Level::WARN => Self::Warn,
            Level::ERROR => Self::Error,
        }
    }
}

/// Single structured log record stored inside [`LogRing`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    /// Monotonically increasing sequence identifier starting at 1.
    pub seq: u64,
    /// UTC timestamp when the record was captured.
    pub timestamp: DateTime<Utc>,
    /// Log severity.
    pub level: LogLevel,
    /// Originating module or subsystem target.
    pub component: String,
    /// Primary log message.
    pub message: String,
    /// Additional structured key-value fields attached to the event.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, String>,
}

/// Query filter for retrieving recent log records.
#[derive(Debug, Clone, Default)]
pub struct LogQuery {
    /// Minimum severity threshold (inclusive).
    pub min_level: Option<LogLevel>,
    /// Optional case-insensitive substring match against `component`.
    pub component: Option<String>,
    /// Only return records with `seq > since_seq`.
    pub since_seq: Option<u64>,
    /// Maximum number of most-recent matching entries to return.
    pub limit: Option<usize>,
}

/// Snapshot returned by [`LogRing::query`] and exposed via `read_logs` / `logs://recent`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogSnapshot {
    /// Maximum capacity of the underlying ring buffer.
    pub capacity: usize,
    /// Number of entries currently retained in the ring buffer.
    pub retained: usize,
    /// Cumulative number of oldest entries evicted due to ring wrap-around.
    pub evicted_total: u64,
    /// Highest sequence number ever recorded.
    pub latest_seq: u64,
    /// Matching log entries ordered oldest-to-newest.
    pub entries: Vec<LogEntry>,
}

#[derive(Debug)]
struct LogRingInner {
    capacity: usize,
    next_seq: u64,
    evicted_total: u64,
    entries: VecDeque<LogEntry>,
}

/// Thread-safe bounded ring buffer for structured telemetry logs with live broadcast fan-out.
#[derive(Debug, Clone)]
pub struct LogRing {
    inner: Arc<Mutex<LogRingInner>>,
    tx: broadcast::Sender<LogEntry>,
}

impl LogRing {
    /// Creates a new [`LogRing`] with the given positive capacity (clamped to at least 1).
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        let (tx, _rx) = broadcast::channel(LOG_BROADCAST_CAPACITY);
        Self {
            inner: Arc::new(Mutex::new(LogRingInner {
                capacity: cap,
                next_seq: 1,
                evicted_total: 0,
                entries: VecDeque::with_capacity(cap),
            })),
            tx,
        }
    }

    /// Pushes a structured log record into the ring buffer and broadcasts it to SSE listeners.
    pub fn push(
        &self,
        level: LogLevel,
        component: impl Into<String>,
        message: impl Into<String>,
        fields: BTreeMap<String, String>,
    ) -> LogEntry {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let seq = guard.next_seq;
        guard.next_seq = guard.next_seq.saturating_add(1);
        if guard.entries.len() == guard.capacity {
            guard.entries.pop_front();
            guard.evicted_total = guard.evicted_total.saturating_add(1);
        }
        let entry = LogEntry {
            seq,
            timestamp: Utc::now(),
            level,
            component: component.into(),
            message: message.into(),
            fields,
        };
        guard.entries.push_back(entry.clone());
        drop(guard);

        let _ = self.tx.send(entry.clone());
        entry
    }

    /// Queries the ring buffer with optional severity, component, cursor, and limit filters.
    #[must_use]
    pub fn query(&self, filter: &LogQuery) -> LogSnapshot {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let component_needle = filter.component.as_deref().map(str::to_ascii_lowercase);
        let max_rows = filter.limit.unwrap_or(100).clamp(1, MAX_LOG_QUERY_LIMIT);

        let mut matched: Vec<LogEntry> = guard
            .entries
            .iter()
            .filter(|entry| {
                if filter.min_level.is_some_and(|min| entry.level < min) {
                    return false;
                }
                if filter.since_seq.is_some_and(|seq| entry.seq <= seq) {
                    return false;
                }
                if component_needle
                    .as_ref()
                    .is_some_and(|needle| !entry.component.to_ascii_lowercase().contains(needle))
                {
                    return false;
                }
                true
            })
            .cloned()
            .collect();

        if matched.len() > max_rows {
            let drain_count = matched.len().saturating_sub(max_rows);
            matched.drain(0..drain_count);
        }

        LogSnapshot {
            capacity: guard.capacity,
            retained: guard.entries.len(),
            evicted_total: guard.evicted_total,
            latest_seq: guard.next_seq.saturating_sub(1),
            entries: matched,
        }
    }

    /// Subscribes to live structured log events as they are pushed into the ring.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<LogEntry> {
        self.tx.subscribe()
    }
}

impl Default for LogRing {
    fn default() -> Self {
        Self::new(DEFAULT_LOG_CAPACITY)
    }
}

/// `tracing_subscriber::Layer` that mirrors structured `tracing` events into a [`LogRing`].
#[derive(Debug, Clone)]
pub struct LogRingLayer {
    ring: LogRing,
}

impl LogRingLayer {
    /// Creates a tracing layer targeting the provided [`LogRing`].
    #[must_use]
    pub fn new(ring: LogRing) -> Self {
        Self { ring }
    }
}

#[derive(Default)]
struct FieldVisitor {
    message: Option<String>,
    fields: BTreeMap<String, String>,
}

impl Visit for FieldVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let formatted = format!("{value:?}");
        if field.name() == "message" {
            self.message = Some(formatted);
        } else {
            self.fields.insert(field.name().to_owned(), formatted);
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = Some(value.to_owned());
        } else {
            self.fields.insert(field.name().to_owned(), value.to_owned());
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields.insert(field.name().to_owned(), value.to_string());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields.insert(field.name().to_owned(), value.to_string());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields.insert(field.name().to_owned(), value.to_string());
    }
}

impl<S: Subscriber> Layer<S> for LogRingLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let metadata = event.metadata();
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);

        let message = visitor.message.unwrap_or_else(|| metadata.name().to_owned());
        let level = LogLevel::from(metadata.level());
        let component = metadata.target().to_owned();

        let _ = self.ring.push(level, component, message, visitor.fields);
    }
}
