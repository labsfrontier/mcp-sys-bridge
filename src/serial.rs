//! Virtual Serial Port (Linux PTY) and hardware serial telemetry bridge.
//!
//! In default virtual mode, [`SerialBridge::spawn_virtual`] allocates a genuine Linux
//! pseudoterminal pair via POSIX `posix_openpt` / `grantpt` / `unlockpt` / `ptsname_r`,
//! spawns an in-process simulated hardware sensor/controller firmware thread on the
//! master side, and opens the `/dev/pts/<N>` slave device through [`serial2::SerialPort`].
//!
//! In external hardware mode, [`SerialBridge::connect_device`] validates the target
//! device path and connects directly to a physical UART or external PTY path.

use std::io::{ErrorKind, Read, Write};
use std::os::fd::AsFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use nix::fcntl::OFlag;
use nix::poll::{poll, PollFd, PollFlags, PollTimeout};
use nix::pty::{grantpt, posix_openpt, ptsname_r, unlockpt, PtyMaster};
use serde::{Deserialize, Serialize};
use serial2::SerialPort;
use tokio::sync::Mutex as AsyncMutex;

use crate::error::BridgeError;

/// Default serial baud rate.
pub const DEFAULT_BAUD_RATE: u32 = 115_200;

/// Default read timeout for a single command roundtrip in milliseconds.
pub const DEFAULT_SERIAL_TIMEOUT_MS: u64 = 1_000;

/// Minimum allowed per-command timeout in milliseconds.
pub const MIN_SERIAL_TIMEOUT_MS: u64 = 50;

/// Maximum allowed per-command timeout in milliseconds.
pub const MAX_SERIAL_TIMEOUT_MS: u64 = 5_000;

/// Maximum allowed length of a single outgoing serial command.
pub const MAX_SERIAL_COMMAND_BYTES: usize = 256;

/// Maximum allowed length of an incoming framed serial response line.
const MAX_SERIAL_LINE_BYTES: usize = 4_096;

/// Allowed serial device path prefixes when connecting to an external device.
const ALLOWED_DEVICE_PREFIXES: &[&str] = &["/dev/tty", "/dev/pts/", "/dev/serial/", "/dev/cu."];

/// Operating mode of the serial bridge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SerialMode {
    /// In-process simulated sensor/controller connected over a real Linux PTY pair.
    VirtualPty,
    /// External hardware serial port or externally managed PTY path.
    Hardware,
}

/// Configuration for initializing a [`SerialBridge`].
#[derive(Debug, Clone)]
pub struct SerialConfig {
    /// Optional external serial device path. When `None`, a virtual PTY device is spawned.
    pub device_path: Option<String>,
    /// Line speed in bits per second.
    pub baud_rate: u32,
    /// Default command response timeout in milliseconds.
    pub default_timeout_ms: u64,
}

impl Default for SerialConfig {
    fn default() -> Self {
        Self {
            device_path: None,
            baud_rate: DEFAULT_BAUD_RATE,
            default_timeout_ms: DEFAULT_SERIAL_TIMEOUT_MS,
        }
    }
}

/// Structured result of a single serial command roundtrip.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerialCommandResponse {
    /// Command transmitted to the device.
    pub command: String,
    /// Raw single-line response received from the device.
    pub response: String,
    /// `false` if the device returned a protocol error frame (`ERR ...`).
    pub device_ok: bool,
    /// Measured roundtrip latency in milliseconds.
    pub latency_ms: u64,
    /// Active serial device path.
    pub device_path: String,
}

/// Snapshot of bridge connection health and traffic counters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerialStatus {
    /// Whether the bridge is operating in `virtual_pty` or `hardware` mode.
    pub mode: SerialMode,
    /// Active serial port path (e.g., `/dev/pts/4` or `/dev/ttyUSB0`).
    pub device_path: String,
    /// Configured baud rate.
    pub baud_rate: u32,
    /// Whether the port handle is open and active.
    pub connected: bool,
    /// Total frames transmitted.
    pub tx_frames: u64,
    /// Total valid frames received.
    pub rx_frames: u64,
    /// Total read timeouts encountered.
    pub timeout_count: u64,
    /// Total device or transport errors recorded.
    pub error_count: u64,
    /// Most recent error message, if any.
    pub last_error: Option<String>,
    /// Most recent command sent.
    pub last_command: Option<String>,
    /// Most recent response received.
    pub last_response: Option<String>,
}

/// Single port descriptor returned by `serial_list`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerialPortInfo {
    /// Filesystem device path.
    pub path: String,
    /// Classification (`virtual_pty` or `system`).
    pub kind: String,
    /// Whether this port is currently active in the bridge.
    pub active: bool,
}

/// Structured telemetry snapshot returned by `TELEMETRY?` and `serial://telemetry`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SerialTelemetry {
    /// Active serial device path.
    pub device_path: String,
    /// Operating mode.
    pub mode: SerialMode,
    /// Firmware identifier reported by the controller.
    pub firmware: String,
    /// Simulated or measured temperature in degrees Celsius.
    pub temp_c: f64,
    /// Supply rail voltage in volts.
    pub voltage_v: f64,
    /// Current indicator LED state.
    pub led_on: bool,
    /// Controller uptime in milliseconds.
    pub uptime_ms: u64,
    /// Frames received by the controller.
    pub rx_frames: u64,
    /// Frames transmitted by the controller.
    pub tx_frames: u64,
    /// Controller-side command error count.
    pub errors: u64,
}

#[derive(Debug, Default)]
struct BridgeMetrics {
    tx_frames: u64,
    rx_frames: u64,
    timeout_count: u64,
    error_count: u64,
    last_error: Option<String>,
    last_command: Option<String>,
    last_response: Option<String>,
}

/// Deterministic in-process simulated hardware sensor/controller protocol state machine.
#[derive(Debug)]
pub struct SimulatedHardwareDevice {
    started_at: Instant,
    led_on: bool,
    base_temp_c: f64,
    voltage_v: f64,
    rx_frames: u64,
    tx_frames: u64,
    errors: u64,
}

impl SimulatedHardwareDevice {
    /// Firmware identifier string reported in telemetry frames.
    pub const FIRMWARE_VERSION: &'static str = "sim-ctrl-1.2.0";

    /// Creates a new simulated controller starting at the current instant.
    #[must_use]
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            led_on: false,
            base_temp_c: 24.20,
            voltage_v: 3.31,
            rx_frames: 0,
            tx_frames: 0,
            errors: 0,
        }
    }

    fn current_temp_c(&self) -> f64 {
        let delta = ((self.rx_frames % 10) as f64) * 0.05;
        let led_heat = if self.led_on { 0.35 } else { 0.0 };
        ((self.base_temp_c + delta + led_heat) * 100.0).round() / 100.0
    }

    /// Processes a single newline-stripped command frame and returns the response line.
    pub fn handle_command(&mut self, raw_line: &str) -> String {
        let cmd = raw_line.trim();
        self.rx_frames = self.rx_frames.saturating_add(1);
        let temp_c = self.current_temp_c();
        let uptime_ms = self.started_at.elapsed().as_millis() as u64;

        let response = match cmd {
            "PING" => "PONG".to_owned(),
            "TEMP?" => format!("TEMP={temp_c:.2}C"),
            "LED ON" => {
                self.led_on = true;
                "OK LED=ON".to_owned()
            }
            "LED OFF" => {
                self.led_on = false;
                "OK LED=OFF".to_owned()
            }
            "STATUS?" => {
                let led_str = if self.led_on { "ON" } else { "OFF" };
                format!(
                    "STATUS LED={led_str} TEMP={temp_c:.2}C UPTIME_MS={uptime_ms} \
                     RX={} TX={} ERR={}",
                    self.rx_frames,
                    self.tx_frames.saturating_add(1),
                    self.errors,
                )
            }
            "TELEMETRY?" => {
                let next_tx = self.tx_frames.saturating_add(1);
                let payload = serde_json::json!({
                    "firmware": Self::FIRMWARE_VERSION,
                    "temp_c": temp_c,
                    "voltage_v": self.voltage_v,
                    "led_on": self.led_on,
                    "uptime_ms": uptime_ms,
                    "rx_frames": self.rx_frames,
                    "tx_frames": next_tx,
                    "errors": self.errors,
                });
                format!("TELEMETRY {payload}")
            }
            "RESET" => {
                self.led_on = false;
                self.errors = 0;
                self.rx_frames = 0;
                self.tx_frames = 0;
                return "OK RESET".to_owned();
            }
            "" => {
                self.errors = self.errors.saturating_add(1);
                "ERR EMPTY_CMD".to_owned()
            }
            _ => {
                self.errors = self.errors.saturating_add(1);
                "ERR UNKNOWN_CMD".to_owned()
            }
        };

        self.tx_frames = self.tx_frames.saturating_add(1);
        response
    }
}

impl Default for SimulatedHardwareDevice {
    fn default() -> Self {
        Self::new()
    }
}

struct VirtualDeviceGuard {
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Drop for VirtualDeviceGuard {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

struct SerialBridgeInner {
    mode: SerialMode,
    device_path: String,
    baud_rate: u32,
    default_timeout_ms: u64,
    port: Arc<AsyncMutex<SerialPort>>,
    metrics: Mutex<BridgeMetrics>,
    _virtual_guard: Option<VirtualDeviceGuard>,
}

/// Thread-safe asynchronous serial port bridge supporting virtual PTY and hardware modes.
#[derive(Clone)]
pub struct SerialBridge {
    inner: Arc<SerialBridgeInner>,
}

impl std::fmt::Debug for SerialBridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SerialBridge")
            .field("mode", &self.inner.mode)
            .field("device_path", &self.inner.device_path)
            .field("baud_rate", &self.inner.baud_rate)
            .finish()
    }
}

impl SerialBridge {
    /// Initializes a serial bridge from [`SerialConfig`].
    ///
    /// Spawns a virtual PTY device when `config.device_path` is `None`, or connects
    /// to the specified external device path when `Some`.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidParams`] if an external device path fails validation,
    /// or [`BridgeError::SerialIo`] if the PTY or serial port cannot be opened.
    pub fn from_config(config: &SerialConfig) -> Result<Self, BridgeError> {
        match config.device_path.as_deref() {
            Some(path) => Self::connect_device(path, config.baud_rate, config.default_timeout_ms),
            None => Self::spawn_virtual(config.baud_rate, config.default_timeout_ms),
        }
    }

    /// Allocates a real Linux PTY pair, starts the simulated controller firmware on the
    /// master end, and connects a [`SerialPort`] to the slave `/dev/pts/<N>` path.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::SerialIo`] if PTY creation, configuration, or thread launch fails.
    pub fn spawn_virtual(baud_rate: u32, default_timeout_ms: u64) -> Result<Self, BridgeError> {
        let master = posix_openpt(OFlag::O_RDWR | OFlag::O_NOCTTY | OFlag::O_CLOEXEC)
            .map_err(|err| BridgeError::SerialIo(format!("posix_openpt failed: {err}")))?;
        grantpt(&master).map_err(|err| BridgeError::SerialIo(format!("grantpt failed: {err}")))?;
        unlockpt(&master)
            .map_err(|err| BridgeError::SerialIo(format!("unlockpt failed: {err}")))?;
        let slave_path = ptsname_r(&master)
            .map_err(|err| BridgeError::SerialIo(format!("ptsname_r failed: {err}")))?;

        let mut port = SerialPort::open(&slave_path, baud_rate).map_err(|err| {
            BridgeError::SerialIo(format!("failed to open PTY slave {slave_path}: {err}"))
        })?;
        let clamped_timeout = clamp_timeout(default_timeout_ms);
        port.set_read_timeout(Duration::from_millis(clamped_timeout))
            .map_err(|err| BridgeError::SerialIo(format!("set_read_timeout failed: {err}")))?;
        port.set_write_timeout(Duration::from_millis(clamped_timeout))
            .map_err(|err| BridgeError::SerialIo(format!("set_write_timeout failed: {err}")))?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let thread_shutdown = Arc::clone(&shutdown);
        let thread_path = slave_path.clone();
        let handle = thread::Builder::new()
            .name("mcp-virtual-serial-device".to_owned())
            .spawn(move || run_virtual_device_loop(master, thread_shutdown, &thread_path))
            .map_err(|err| {
                BridgeError::SerialIo(format!("failed to spawn virtual device thread: {err}"))
            })?;

        tracing::info!(
            target: "mcp_sys_bridge::serial",
            device_path = slave_path.as_str(),
            baud_rate = baud_rate,
            mode = "virtual_pty",
            "virtual serial PTY telemetry bridge initialized"
        );

        Ok(Self {
            inner: Arc::new(SerialBridgeInner {
                mode: SerialMode::VirtualPty,
                device_path: slave_path,
                baud_rate,
                default_timeout_ms: clamped_timeout,
                port: Arc::new(AsyncMutex::new(port)),
                metrics: Mutex::new(BridgeMetrics::default()),
                _virtual_guard: Some(VirtualDeviceGuard {
                    shutdown,
                    handle: Some(handle),
                }),
            }),
        })
    }

    /// Connects to an external serial device or PTY slave path.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidParams`] if `device_path` is disallowed, or
    /// [`BridgeError::SerialIo`] if the device cannot be opened.
    pub fn connect_device(
        device_path: &str,
        baud_rate: u32,
        default_timeout_ms: u64,
    ) -> Result<Self, BridgeError> {
        validate_device_path(device_path)?;

        let mut port = SerialPort::open(device_path, baud_rate).map_err(|err| {
            BridgeError::SerialIo(format!("failed to open serial device {device_path}: {err}"))
        })?;
        let clamped_timeout = clamp_timeout(default_timeout_ms);
        port.set_read_timeout(Duration::from_millis(clamped_timeout))
            .map_err(|err| BridgeError::SerialIo(format!("set_read_timeout failed: {err}")))?;
        port.set_write_timeout(Duration::from_millis(clamped_timeout))
            .map_err(|err| BridgeError::SerialIo(format!("set_write_timeout failed: {err}")))?;

        tracing::info!(
            target: "mcp_sys_bridge::serial",
            device_path = device_path,
            baud_rate = baud_rate,
            mode = "hardware",
            "external serial device connected"
        );

        Ok(Self {
            inner: Arc::new(SerialBridgeInner {
                mode: SerialMode::Hardware,
                device_path: device_path.to_owned(),
                baud_rate,
                default_timeout_ms: clamped_timeout,
                port: Arc::new(AsyncMutex::new(port)),
                metrics: Mutex::new(BridgeMetrics::default()),
                _virtual_guard: None,
            }),
        })
    }

    /// Returns the active serial device path.
    #[must_use]
    pub fn device_path(&self) -> &str {
        &self.inner.device_path
    }

    fn lock_metrics(&self) -> std::sync::MutexGuard<'_, BridgeMetrics> {
        let metrics = &self.inner.metrics;
        metrics.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns a snapshot of current serial link health and traffic statistics.
    #[must_use]
    pub fn status(&self) -> SerialStatus {
        let guard = self.lock_metrics();
        SerialStatus {
            mode: self.inner.mode,
            device_path: self.inner.device_path.clone(),
            baud_rate: self.inner.baud_rate,
            connected: true,
            tx_frames: guard.tx_frames,
            rx_frames: guard.rx_frames,
            timeout_count: guard.timeout_count,
            error_count: guard.error_count,
            last_error: guard.last_error.clone(),
            last_command: guard.last_command.clone(),
            last_response: guard.last_response.clone(),
        }
    }

    /// Lists available system serial ports alongside the active bridge endpoint.
    #[must_use]
    pub fn list_ports(&self) -> Vec<SerialPortInfo> {
        let mut ports = Vec::new();
        let active_path = &self.inner.device_path;

        ports.push(SerialPortInfo {
            path: active_path.clone(),
            kind: match self.inner.mode {
                SerialMode::VirtualPty => "virtual_pty".to_owned(),
                SerialMode::Hardware => "hardware".to_owned(),
            },
            active: true,
        });

        if let Ok(system_ports) = SerialPort::available_ports() {
            for port_path in system_ports {
                let path_str = port_path.to_string_lossy().into_owned();
                if path_str != *active_path {
                    ports.push(SerialPortInfo {
                        path: path_str,
                        kind: "system".to_owned(),
                        active: false,
                    });
                }
            }
        }

        ports
    }

    /// Sends a single framed ASCII command over the serial port and awaits a newline-terminated
    /// reply within `timeout_ms` (or the bridge's configured default).
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::InvalidParams`] if `command` is empty, too long, or contains
    /// control characters (`\r`, `\n`, `\0`); [`BridgeError::SerialTimeout`] on read timeout;
    /// or [`BridgeError::SerialIo`] on I/O errors.
    pub async fn send_command(
        &self,
        command: &str,
        timeout_ms: Option<u64>,
    ) -> Result<SerialCommandResponse, BridgeError> {
        let clean_cmd = validate_serial_command(command)?;
        let default_ms = self.inner.default_timeout_ms;
        let effective_timeout_ms = clamp_timeout(timeout_ms.unwrap_or(default_ms));
        let cmd_owned = clean_cmd.to_owned();
        let port_lock = Arc::clone(&self.inner.port);
        let device_path = self.inner.device_path.clone();

        let started = Instant::now();
        let mut port_guard = port_lock.lock_owned().await;

        let exchange = tokio::task::spawn_blocking(move || {
            exchange_line(&mut port_guard, &cmd_owned, effective_timeout_ms)
        })
        .await
        .map_err(|err| BridgeError::Internal(format!("serial worker task failed: {err}")))?;

        let latency_ms = started.elapsed().as_millis() as u64;
        let mut metrics = self.lock_metrics();
        metrics.tx_frames = metrics.tx_frames.saturating_add(1);
        metrics.last_command = Some(clean_cmd.to_owned());

        match exchange {
            Ok(response) => {
                metrics.rx_frames = metrics.rx_frames.saturating_add(1);
                metrics.last_response = Some(response.clone());
                let device_ok = !response.starts_with("ERR ");
                if !device_ok {
                    metrics.error_count = metrics.error_count.saturating_add(1);
                    metrics.last_error = Some(response.clone());
                }
                drop(metrics);

                tracing::info!(
                    target: "mcp_sys_bridge::serial",
                    command = clean_cmd,
                    response = response.as_str(),
                    latency_ms = latency_ms,
                    device_ok = device_ok,
                    "serial command exchange completed"
                );

                Ok(SerialCommandResponse {
                    command: clean_cmd.to_owned(),
                    response,
                    device_ok,
                    latency_ms,
                    device_path,
                })
            }
            Err(err) => {
                if matches!(err, BridgeError::SerialTimeout { .. }) {
                    metrics.timeout_count = metrics.timeout_count.saturating_add(1);
                }
                metrics.error_count = metrics.error_count.saturating_add(1);
                metrics.last_error = Some(err.to_string());
                drop(metrics);

                tracing::warn!(
                    target: "mcp_sys_bridge::serial",
                    command = clean_cmd,
                    error = %err,
                    "serial command exchange failed"
                );

                Err(err)
            }
        }
    }

    /// Queries structured telemetry (`TELEMETRY?`) from the connected controller.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::SerialTimeout`] or [`BridgeError::SerialIo`] if the exchange
    /// fails or returns an unparseable telemetry frame.
    pub async fn read_telemetry(&self) -> Result<SerialTelemetry, BridgeError> {
        let reply = self.send_command("TELEMETRY?", None).await?;
        let json_part = reply.response.strip_prefix("TELEMETRY ").ok_or_else(|| {
            BridgeError::SerialIo(format!(
                "unexpected telemetry frame format: '{}'",
                reply.response
            ))
        })?;

        #[derive(Deserialize)]
        struct RawTelemetry {
            firmware: String,
            temp_c: f64,
            voltage_v: f64,
            led_on: bool,
            uptime_ms: u64,
            rx_frames: u64,
            tx_frames: u64,
            errors: u64,
        }

        let parsed: RawTelemetry = serde_json::from_str(json_part).map_err(|err| {
            BridgeError::SerialIo(format!("malformed telemetry JSON from device: {err}"))
        })?;

        Ok(SerialTelemetry {
            device_path: self.inner.device_path.clone(),
            mode: self.inner.mode,
            firmware: parsed.firmware,
            temp_c: parsed.temp_c,
            voltage_v: parsed.voltage_v,
            led_on: parsed.led_on,
            uptime_ms: parsed.uptime_ms,
            rx_frames: parsed.rx_frames,
            tx_frames: parsed.tx_frames,
            errors: parsed.errors,
        })
    }
}

fn clamp_timeout(timeout_ms: u64) -> u64 {
    timeout_ms.clamp(MIN_SERIAL_TIMEOUT_MS, MAX_SERIAL_TIMEOUT_MS)
}

fn validate_device_path(path: &str) -> Result<(), BridgeError> {
    let trimmed = path.trim();
    if trimmed.is_empty() || trimmed.contains("..") || trimmed.contains('\0') {
        return Err(BridgeError::InvalidParams(format!(
            "invalid serial device path '{path}'"
        )));
    }
    if !ALLOWED_DEVICE_PREFIXES
        .iter()
        .any(|prefix| trimmed.starts_with(prefix))
    {
        return Err(BridgeError::InvalidParams(format!(
            "serial device path '{path}' must start with one of: {}",
            ALLOWED_DEVICE_PREFIXES.join(", ")
        )));
    }
    Ok(())
}

fn validate_serial_command(command: &str) -> Result<&str, BridgeError> {
    if command.chars().any(|ch| matches!(ch, '\r' | '\n' | '\0')) {
        return Err(BridgeError::InvalidParams(
            "serial command must not contain CR, LF, or NUL control characters".to_owned(),
        ));
    }
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return Err(BridgeError::InvalidParams(
            "serial command must not be empty".to_owned(),
        ));
    }
    if trimmed.len() > MAX_SERIAL_COMMAND_BYTES {
        return Err(BridgeError::InvalidParams(format!(
            "serial command exceeds maximum length of {MAX_SERIAL_COMMAND_BYTES} bytes"
        )));
    }
    Ok(trimmed)
}

fn exchange_line(
    port: &mut SerialPort,
    command: &str,
    timeout_ms: u64,
) -> Result<String, BridgeError> {
    let _ = port.discard_input_buffer();

    let mut wire_frame = Vec::with_capacity(command.len().saturating_add(1));
    wire_frame.extend_from_slice(command.as_bytes());
    wire_frame.push(b'\n');
    port.write_all(&wire_frame)
        .map_err(|err| BridgeError::SerialIo(format!("serial write failed: {err}")))?;

    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    let mut line_buf = Vec::with_capacity(128);
    let mut chunk = [0u8; 256];

    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(BridgeError::SerialTimeout {
                command: command.to_owned(),
                timeout_ms,
            });
        }
        let remaining = deadline.saturating_duration_since(now);
        let step_timeout = remaining
            .min(Duration::from_millis(100))
            .max(Duration::from_millis(1));
        port.set_read_timeout(step_timeout)
            .map_err(|err| BridgeError::SerialIo(format!("set_read_timeout failed: {err}")))?;

        match port.read(&mut chunk) {
            Ok(0) => {
                return Err(BridgeError::SerialIo(
                    "serial device closed connection unexpectedly".to_owned(),
                ));
            }
            Ok(n) => {
                for &byte in &chunk[..n] {
                    if byte == b'\n' {
                        let response = String::from_utf8_lossy(&line_buf)
                            .trim_end_matches('\r')
                            .to_owned();
                        return Ok(response);
                    }
                    if line_buf.len() >= MAX_SERIAL_LINE_BYTES {
                        return Err(BridgeError::SerialIo(format!(
                            "serial response exceeded {MAX_SERIAL_LINE_BYTES} bytes without newline"
                        )));
                    }
                    line_buf.push(byte);
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    ErrorKind::TimedOut | ErrorKind::WouldBlock | ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(err) => {
                return Err(BridgeError::SerialIo(format!("serial read failed: {err}")));
            }
        }
    }
}

fn run_virtual_device_loop(mut master: PtyMaster, shutdown: Arc<AtomicBool>, slave_path: &str) {
    let mut device = SimulatedHardwareDevice::new();
    let mut rx_buf: Vec<u8> = Vec::with_capacity(256);
    let mut chunk = [0u8; 256];

    while !shutdown.load(Ordering::Relaxed) {
        let mut poll_fds = [PollFd::new(master.as_fd(), PollFlags::POLLIN)];
        match poll(&mut poll_fds, PollTimeout::from(25u16)) {
            Ok(0) => continue,
            Ok(_) => {
                let revents = poll_fds[0].revents().unwrap_or_else(PollFlags::empty);
                if !revents.contains(PollFlags::POLLIN) {
                    if revents.intersects(PollFlags::POLLHUP | PollFlags::POLLERR) {
                        thread::sleep(Duration::from_millis(10));
                    }
                    continue;
                }
            }
            Err(nix::errno::Errno::EINTR) => continue,
            Err(err) => {
                tracing::debug!(
                    target: "mcp_sys_bridge::serial",
                    device_path = slave_path,
                    error = %err,
                    "virtual PTY poll loop exiting"
                );
                break;
            }
        }

        match master.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                for &byte in &chunk[..n] {
                    if byte == b'\n' {
                        let line = String::from_utf8_lossy(&rx_buf);
                        let response = device.handle_command(&line);
                        rx_buf.clear();

                        let mut out = Vec::with_capacity(response.len().saturating_add(1));
                        out.extend_from_slice(response.as_bytes());
                        out.push(b'\n');
                        if master.write_all(&out).is_err() {
                            return;
                        }
                    } else if rx_buf.len() >= MAX_SERIAL_LINE_BYTES {
                        rx_buf.clear();
                        let _ = master.write_all(b"ERR FRAME_TOO_LONG\n");
                    } else {
                        rx_buf.push(byte);
                    }
                }
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == ErrorKind::WouldBlock => continue,
            Err(_) => break,
        }
    }
}
