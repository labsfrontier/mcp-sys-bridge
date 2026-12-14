//! Safe, read-only system diagnostics powered by direct OS/`/proc` inspection.
//!
//! By design, this module NEVER spawns shells or external subprocesses. Every probe is
//! validated against a strict allowlist and rejects shell metacharacters or path traversal
//! inputs before any OS read occurs.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::Path;
use std::thread;

use serde::{Deserialize, Serialize};

use crate::error::BridgeError;

/// Maximum number of processes returned by the `processes` probe.
pub const MAX_PROCESS_ENTRIES: usize = 25;

/// Strict allowlist of non-sensitive environment keys inspected by `env_summary`.
const SAFE_ENV_KEYS: &[&str] = &[
    "HOSTNAME",
    "LANG",
    "PWD",
    "RUST_LOG",
    "SHELL",
    "TERM",
    "USER",
];

/// Characters that immediately flag a command-injection or path-traversal attempt.
const FORBIDDEN_CHARS: &[char] = &[
    ';', '|', '&', '$', '`', '>', '<', '(', ')', '{', '}', '\n', '\r', '\0', '/', '\\', ' ',
];

/// Allowlisted read-only system diagnostic probes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticProbe {
    /// System uptime and idle duration from `/proc/uptime`.
    Uptime,
    /// 1-, 5-, and 15-minute load averages from `/proc/loadavg`.
    Loadavg,
    /// Memory and swap statistics from `/proc/meminfo`.
    Memory,
    /// Hostname, kernel release, architecture, and logical CPU count.
    Host,
    /// Bounded snapshot of running processes from `/proc/<pid>/comm`.
    Processes,
    /// Strictly filtered, non-sensitive environment summary.
    EnvSummary,
    /// Combined snapshot of uptime, loadavg, memory, and host metadata.
    Summary,
}

impl DiagnosticProbe {
    /// Returns all allowlisted probe names.
    #[must_use]
    pub const fn allowlist() -> &'static [&'static str] {
        &[
            "uptime",
            "loadavg",
            "memory",
            "host",
            "processes",
            "env_summary",
            "summary",
        ]
    }

    /// Validates and parses an untrusted probe name against the strict allowlist.
    ///
    /// # Errors
    ///
    /// Returns [`BridgeError::DisallowedCommand`] if the input is empty, contains
    /// shell/path metacharacters, or is not in the allowlist.
    pub fn parse_allowlisted(input: &str) -> Result<Self, BridgeError> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Err(BridgeError::DisallowedCommand {
                probe: input.to_owned(),
                reason: "probe name must not be empty".to_owned(),
            });
        }

        if input.contains("..") || input.chars().any(|ch| FORBIDDEN_CHARS.contains(&ch)) {
            return Err(BridgeError::DisallowedCommand {
                probe: input.to_owned(),
                reason: "forbidden shell or path metacharacters detected".to_owned(),
            });
        }

        match trimmed {
            "uptime" => Ok(Self::Uptime),
            "loadavg" => Ok(Self::Loadavg),
            "memory" => Ok(Self::Memory),
            "host" => Ok(Self::Host),
            "processes" => Ok(Self::Processes),
            "env_summary" => Ok(Self::EnvSummary),
            "summary" => Ok(Self::Summary),
            _ => Err(BridgeError::DisallowedCommand {
                probe: input.to_owned(),
                reason: format!(
                    "probe is not in the read-only allowlist: [{}]",
                    Self::allowlist().join(", ")
                ),
            }),
        }
    }
}

/// System uptime metrics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UptimeReport {
    /// Total seconds since boot.
    pub uptime_seconds: f64,
    /// Total cumulative idle CPU seconds.
    pub idle_seconds: f64,
    /// Human-readable `Xd Yh Zm` summary.
    pub formatted: String,
}

/// Load average metrics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoadAvgReport {
    /// 1-minute load average.
    pub one_min: f64,
    /// 5-minute load average.
    pub five_min: f64,
    /// 15-minute load average.
    pub fifteen_min: f64,
    /// Kernel runnable/total scheduling entities (e.g., `"2/514"`).
    pub entities: String,
}

/// Memory utilization metrics in kibibytes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryReport {
    /// Total physical RAM in KiB.
    pub total_kib: u64,
    /// Free physical RAM in KiB.
    pub free_kib: u64,
    /// Available physical RAM in KiB.
    pub available_kib: u64,
    /// Buffer cache in KiB.
    pub buffers_kib: u64,
    /// Page cache in KiB.
    pub cached_kib: u64,
    /// Total swap space in KiB.
    pub swap_total_kib: u64,
    /// Free swap space in KiB.
    pub swap_free_kib: u64,
    /// Estimated memory utilization percentage based on `MemAvailable`.
    pub used_percent: f64,
}

/// Host and kernel metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostReport {
    /// System hostname.
    pub hostname: String,
    /// Kernel OS type (e.g., `"Linux"`).
    pub os_type: String,
    /// Kernel release string.
    pub kernel_release: String,
    /// Target CPU architecture.
    pub arch: String,
    /// Number of logical CPU cores available to this process.
    pub logical_cpus: usize,
}

/// Single bounded process entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessEntry {
    /// Process identifier.
    pub pid: u32,
    /// Short command name from `/proc/<pid>/comm`.
    pub comm: String,
    /// Single-character Linux process state (`R`, `S`, `D`, `Z`, etc.).
    pub state: String,
}

/// Bounded process table snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessesReport {
    /// Total number of processes observed in `/proc`.
    pub total_observed: usize,
    /// Number of entries returned (capped at [`MAX_PROCESS_ENTRIES`]).
    pub returned: usize,
    /// Whether the list was truncated to enforce the response cap.
    pub truncated: bool,
    /// Process entries ordered by ascending PID.
    pub processes: Vec<ProcessEntry>,
}

/// Strictly redacted environment summary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnvSummaryReport {
    /// Number of entries in `PATH` (values themselves are not dumped).
    pub path_entry_count: usize,
    /// Non-sensitive allowlisted variables currently set.
    pub allowlisted_vars: BTreeMap<String, String>,
    /// Count of omitted environment variables excluded by security policy.
    pub redacted_var_count: usize,
}

/// Combined host overview snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryReport {
    /// Host metadata.
    pub host: HostReport,
    /// System uptime.
    pub uptime: UptimeReport,
    /// Load averages.
    pub loadavg: LoadAvgReport,
    /// Memory usage.
    pub memory: MemoryReport,
}

/// Structured output returned by [`run_diagnostic`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "probe", content = "data", rename_all = "snake_case")]
pub enum DiagnosticOutput {
    /// Output for `uptime`.
    Uptime(UptimeReport),
    /// Output for `loadavg`.
    Loadavg(LoadAvgReport),
    /// Output for `memory`.
    Memory(MemoryReport),
    /// Output for `host`.
    Host(HostReport),
    /// Output for `processes`.
    Processes(ProcessesReport),
    /// Output for `env_summary`.
    EnvSummary(EnvSummaryReport),
    /// Output for `summary`.
    Summary(SummaryReport),
}

/// Executes an allowlisted read-only system diagnostic probe.
///
/// # Errors
///
/// Returns [`BridgeError::DisallowedCommand`] if `probe_name` is rejected by the allowlist,
/// or [`BridgeError::DiagnosticIo`] if OS inspection fails.
pub fn run_diagnostic(probe_name: &str) -> Result<DiagnosticOutput, BridgeError> {
    let probe = DiagnosticProbe::parse_allowlisted(probe_name)?;
    tracing::info!(
        target: "mcp_sys_bridge::diagnostics",
        probe = probe_name,
        "executing allowlisted diagnostic probe"
    );

    match probe {
        DiagnosticProbe::Uptime => Ok(DiagnosticOutput::Uptime(read_uptime()?)),
        DiagnosticProbe::Loadavg => Ok(DiagnosticOutput::Loadavg(read_loadavg()?)),
        DiagnosticProbe::Memory => Ok(DiagnosticOutput::Memory(read_memory()?)),
        DiagnosticProbe::Host => Ok(DiagnosticOutput::Host(read_host()?)),
        DiagnosticProbe::Processes => Ok(DiagnosticOutput::Processes(read_processes(
            MAX_PROCESS_ENTRIES,
        )?)),
        DiagnosticProbe::EnvSummary => Ok(DiagnosticOutput::EnvSummary(read_env_summary())),
        DiagnosticProbe::Summary => Ok(DiagnosticOutput::Summary(SummaryReport {
            host: read_host()?,
            uptime: read_uptime()?,
            loadavg: read_loadavg()?,
            memory: read_memory()?,
        })),
    }
}

fn read_proc_file(path: &str) -> Result<String, BridgeError> {
    fs::read_to_string(path)
        .map_err(|err| BridgeError::DiagnosticIo(format!("failed to read {path}: {err}")))
}

fn read_uptime() -> Result<UptimeReport, BridgeError> {
    let raw = read_proc_file("/proc/uptime")?;
    let mut parts = raw.split_whitespace();
    let uptime_seconds = parts
        .next()
        .ok_or_else(|| BridgeError::DiagnosticIo("missing uptime field".to_owned()))?
        .parse::<f64>()
        .map_err(|err| BridgeError::DiagnosticIo(format!("invalid uptime value: {err}")))?;
    let idle_seconds = parts
        .next()
        .ok_or_else(|| BridgeError::DiagnosticIo("missing idle field".to_owned()))?
        .parse::<f64>()
        .map_err(|err| BridgeError::DiagnosticIo(format!("invalid idle value: {err}")))?;

    let total_secs = uptime_seconds.max(0.0) as u64;
    let days = total_secs / 86_400;
    let hours = (total_secs % 86_400) / 3_600;
    let minutes = (total_secs % 3_600) / 60;
    let seconds = total_secs % 60;
    let formatted = format!("{days}d {hours}h {minutes}m {seconds}s");

    Ok(UptimeReport {
        uptime_seconds,
        idle_seconds,
        formatted,
    })
}

fn read_loadavg() -> Result<LoadAvgReport, BridgeError> {
    let raw = read_proc_file("/proc/loadavg")?;
    let mut parts = raw.split_whitespace();
    let one_min = parse_f64_field(parts.next(), "loadavg.1m")?;
    let five_min = parse_f64_field(parts.next(), "loadavg.5m")?;
    let fifteen_min = parse_f64_field(parts.next(), "loadavg.15m")?;
    let entities = parts
        .next()
        .ok_or_else(|| BridgeError::DiagnosticIo("missing loadavg entities".to_owned()))?
        .to_owned();

    Ok(LoadAvgReport {
        one_min,
        five_min,
        fifteen_min,
        entities,
    })
}

fn parse_f64_field(field: Option<&str>, label: &str) -> Result<f64, BridgeError> {
    field
        .ok_or_else(|| BridgeError::DiagnosticIo(format!("missing {label} field")))?
        .parse::<f64>()
        .map_err(|err| BridgeError::DiagnosticIo(format!("invalid {label} value: {err}")))
}

fn read_memory() -> Result<MemoryReport, BridgeError> {
    let raw = read_proc_file("/proc/meminfo")?;
    let mut values: BTreeMap<&str, u64> = BTreeMap::new();

    for line in raw.lines() {
        if let Some((key, rest)) = line.split_once(':') {
            if let Some(num_str) = rest.split_whitespace().next() {
                if let Ok(val) = num_str.parse::<u64>() {
                    values.insert(key.trim(), val);
                }
            }
        }
    }

    let total_kib = values.get("MemTotal").copied().unwrap_or(0);
    let free_kib = values.get("MemFree").copied().unwrap_or(0);
    let available_kib = values.get("MemAvailable").copied().unwrap_or(free_kib);
    let buffers_kib = values.get("Buffers").copied().unwrap_or(0);
    let cached_kib = values.get("Cached").copied().unwrap_or(0);
    let swap_total_kib = values.get("SwapTotal").copied().unwrap_or(0);
    let swap_free_kib = values.get("SwapFree").copied().unwrap_or(0);

    let used_percent = if total_kib > 0 {
        let used_kib = total_kib.saturating_sub(available_kib);
        ((used_kib as f64 / total_kib as f64) * 1000.0).round() / 10.0
    } else {
        0.0
    };

    Ok(MemoryReport {
        total_kib,
        free_kib,
        available_kib,
        buffers_kib,
        cached_kib,
        swap_total_kib,
        swap_free_kib,
        used_percent,
    })
}

fn read_host() -> Result<HostReport, BridgeError> {
    let hostname = read_proc_file("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_owned())
        .unwrap_or_else(|_| "unknown".to_owned());
    let os_type = read_proc_file("/proc/sys/kernel/ostype")
        .map(|s| s.trim().to_owned())
        .unwrap_or_else(|_| env::consts::OS.to_owned());
    let kernel_release = read_proc_file("/proc/sys/kernel/osrelease")
        .map(|s| s.trim().to_owned())
        .unwrap_or_else(|_| "unknown".to_owned());
    let logical_cpus = thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1);

    Ok(HostReport {
        hostname,
        os_type,
        kernel_release,
        arch: env::consts::ARCH.to_owned(),
        logical_cpus,
    })
}

fn read_processes(limit: usize) -> Result<ProcessesReport, BridgeError> {
    let entries = fs::read_dir(Path::new("/proc"))
        .map_err(|err| BridgeError::DiagnosticIo(format!("failed to read /proc: {err}")))?;

    let mut pids = Vec::new();
    for entry in entries.flatten() {
        if let Some(name) = entry.file_name().to_str() {
            if let Ok(pid) = name.parse::<u32>() {
                pids.push(pid);
            }
        }
    }
    pids.sort_unstable();

    let total_observed = pids.len();
    let truncated = total_observed > limit;
    let mut processes = Vec::with_capacity(limit.min(total_observed));

    for pid in pids.into_iter().take(limit) {
        let Ok(comm_raw) = fs::read_to_string(format!("/proc/{pid}/comm")) else {
            continue;
        };
        let state = read_process_state(pid).unwrap_or_else(|| "?".to_owned());
        processes.push(ProcessEntry {
            pid,
            comm: comm_raw.trim().to_owned(),
            state,
        });
    }

    let returned = processes.len();
    Ok(ProcessesReport {
        total_observed,
        returned,
        truncated,
        processes,
    })
}

fn read_process_state(pid: u32) -> Option<String> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let after_comm = stat.rsplit_once(')')?.1;
    after_comm.split_whitespace().next().map(str::to_owned)
}

fn read_env_summary() -> EnvSummaryReport {
    let mut allowlisted_vars = BTreeMap::new();
    let mut total_vars = 0usize;
    let mut path_entry_count = 0usize;

    for (key, value) in env::vars() {
        total_vars = total_vars.saturating_add(1);
        if key == "PATH" {
            path_entry_count = env::split_paths(&value).count();
        } else if SAFE_ENV_KEYS.contains(&key.as_str()) {
            allowlisted_vars.insert(key, value);
        }
    }

    let accounted = allowlisted_vars
        .len()
        .saturating_add(usize::from(path_entry_count > 0));
    let redacted_var_count = total_vars.saturating_sub(accounted);

    EnvSummaryReport {
        path_entry_count,
        allowlisted_vars,
        redacted_var_count,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowlist_accepts_all_declared_probes() {
        for name in DiagnosticProbe::allowlist() {
            assert!(
                DiagnosticProbe::parse_allowlisted(name).is_ok(),
                "expected allowlisted probe '{name}' to parse"
            );
        }
    }

    #[test]
    fn allowlist_blocks_injection_and_traversal_patterns() {
        for bad in [
            "",
            "   ",
            "uptime; id",
            "host|cat /etc/passwd",
            "memory && whoami",
            "../uptime",
            "/proc/uptime",
            "uptime\0",
            "unknown_probe",
        ] {
            assert!(
                matches!(
                    DiagnosticProbe::parse_allowlisted(bad),
                    Err(BridgeError::DisallowedCommand { .. })
                ),
                "expected '{bad}' to be rejected"
            );
        }
    }
}
