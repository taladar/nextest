// Copyright (c) The nextest Contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Measuring what a test's process tree uses, for rationd's history.
//!
//! The double-spawn child does the measuring: when nextest asks for it (see
//! [`MEASURE_ENV`]), the child spawns the test and waits for it instead of
//! executing it in place. Since the test is then its only child, the
//! `RUSAGE_CHILDREN` resource usage and the I/O counters of the double-spawn
//! child cover exactly the test's whole process tree once it is reaped. Memory
//! and GPU figures are only available while processes live, so a sampler
//! thread walks the tree every [`SAMPLE_INTERVAL`].
//!
//! The figures are written as JSON to the file named by [`MEASURE_ENV`],
//! which the executor reads after the test exits.

// Only Unix measures; elsewhere the double-spawn child doesn't exist.
#![cfg_attr(not(unix), expect(dead_code))]

use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path, time::Duration};

/// The environment variable naming the file the double-spawn child writes
/// the measurement to. Only set by nextest, and removed before the test is
/// spawned.
pub(crate) const MEASURE_ENV: &str = "__NEXTEST_RATION_MEASURE";

/// How often the sampler walks the process tree.
const SAMPLE_INTERVAL: Duration = Duration::from_millis(250);

/// What a test's process tree used. Every figure is optional, since not
/// every platform provides it.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub(crate) struct Measurement {
    /// CPU time, user plus system, in microseconds.
    pub(crate) cpu_us: Option<u64>,
    /// The peak anonymous memory of the whole tree, in bytes.
    pub(crate) peak_anon: Option<u64>,
    /// The peak GPU memory of the whole tree, in bytes.
    pub(crate) peak_vram: Option<u64>,
    /// GPU engine time of the whole tree, in nanoseconds.
    pub(crate) gpu_ns: Option<u64>,
    /// Bytes read from storage.
    pub(crate) io_read_bytes: Option<u64>,
    /// Bytes written to storage.
    pub(crate) io_write_bytes: Option<u64>,
}

impl Measurement {
    /// Reads the measurement the double-spawn child wrote to `path`, and
    /// removes the file. `None` if there is none, for example because the
    /// child was killed.
    pub(crate) fn take(path: &Path) -> Option<Self> {
        let text = std::fs::read(path).ok()?;
        // The file has served its purpose either way.
        _ = std::fs::remove_file(path);
        serde_json::from_slice(&text).ok()
    }

    fn write(&self, path: &Path) -> std::io::Result<()> {
        let text = serde_json::to_vec(self).map_err(std::io::Error::other)?;
        std::fs::write(path, text)
    }
}

/// Runs `command` as a child, measures it, writes the measurement to
/// `result_path`, and exits the way the child did.
///
/// Only returns if the child can't be spawned.
#[cfg(unix)]
pub(crate) fn run_measured(
    mut command: std::process::Command,
    result_path: &Path,
) -> std::io::Error {
    use std::os::unix::process::ExitStatusExt;

    command.env_remove(MEASURE_ENV);
    keep_running_on_termination_signals();
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => return error,
    };
    let sampler = Sampler::start(child.id());
    let status = child.wait();
    let peaks = sampler.finish();

    let mut measurement = Measurement {
        peak_anon: peaks.anon,
        peak_vram: peaks.vram,
        gpu_ns: peaks.gpu_ns,
        ..Measurement::default()
    };
    if let Ok(usage) = nix::sys::resource::getrusage(nix::sys::resource::UsageWho::RUSAGE_CHILDREN)
    {
        let micros = |time: nix::sys::time::TimeVal| {
            u64::try_from(time.tv_sec())
                .unwrap_or(0)
                .saturating_mul(1_000_000)
                .saturating_add(u64::try_from(time.tv_usec()).unwrap_or(0))
        };
        measurement.cpu_us =
            Some(micros(usage.user_time()).saturating_add(micros(usage.system_time())));
        // The largest single process. Short tests may end before the first
        // sample, and a sample may miss a spike, so take the larger figure.
        // On Linux, `ru_maxrss` is in kilobytes.
        let max_rss = u64::try_from(usage.max_rss())
            .unwrap_or(0)
            .saturating_mul(1024);
        if max_rss > 0 {
            measurement.peak_anon = Some(
                measurement
                    .peak_anon
                    .map_or(max_rss, |anon| anon.max(max_rss)),
            );
        }
    }
    // This process's I/O counters include those of its reaped children.
    if let Some((read, write)) = own_io_bytes() {
        measurement.io_read_bytes = Some(read);
        measurement.io_write_bytes = Some(write);
    }
    // A failure to write only loses the measurement, never the test result.
    _ = measurement.write(result_path);

    match status {
        Ok(status) => {
            if let Some(code) = status.code() {
                std::process::exit(code);
            }
            if let Some(signal) = status.signal() {
                die_by_signal(signal);
            }
            std::process::exit(1)
        }
        Err(error) => error,
    }
}

/// Keeps this process alive through the termination signals nextest sends to
/// the test's process group, so that it outlives the test and can report how
/// it ended.
///
/// A handler rather than ignoring the signals, since handlers are reset to
/// the default in the spawned test while ignored signals would stay ignored.
#[cfg(unix)]
fn keep_running_on_termination_signals() {
    use nix::sys::signal::{SaFlags, SigAction, SigHandler, SigSet, Signal, sigaction};

    extern "C" fn ignore(_signal: nix::libc::c_int) {}

    let action = SigAction::new(
        SigHandler::Handler(ignore),
        SaFlags::SA_RESTART,
        SigSet::empty(),
    );
    for signal in [
        Signal::SIGINT,
        Signal::SIGTERM,
        Signal::SIGHUP,
        Signal::SIGQUIT,
    ] {
        // SAFETY: the handler does nothing, so it is async-signal-safe, and
        // this process runs no other code that cares about these signals.
        _ = unsafe { sigaction(signal, &action) };
    }
}

/// Ends this process with `signal`, as the test ended, so that nextest sees
/// the same result as without measuring.
#[cfg(unix)]
fn die_by_signal(signal: i32) -> ! {
    use nix::sys::signal::{SaFlags, SigAction, SigHandler, SigSet, Signal, raise, sigaction};

    if let Ok(signal) = Signal::try_from(signal) {
        let default = SigAction::new(SigHandler::SigDfl, SaFlags::empty(), SigSet::empty());
        // SAFETY: restoring the default disposition has no preconditions.
        _ = unsafe { sigaction(signal, &default) };
        let mut set = SigSet::empty();
        set.add(signal);
        _ = set.thread_unblock();
        _ = raise(signal);
    }
    // The signal doesn't terminate (it can't have ended the test, then), or
    // couldn't be raised: report it the way shells do.
    std::process::exit(128 + signal)
}

/// The I/O counters of this process, which include its reaped children.
fn own_io_bytes() -> Option<(u64, u64)> {
    let text = std::fs::read_to_string("/proc/self/io").ok()?;
    let field = |name: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| value.trim().parse::<u64>().ok())
    };
    Some((field("read_bytes:")?, field("write_bytes:")?))
}

/// The peaks the sampler saw.
#[derive(Debug, Default)]
struct Peaks {
    anon: Option<u64>,
    vram: Option<u64>,
    gpu_ns: Option<u64>,
}

/// Samples the memory and GPU use of a process tree in a thread.
struct Sampler {
    stop: std::sync::mpsc::Sender<()>,
    thread: std::thread::JoinHandle<Peaks>,
}

impl Sampler {
    fn start(root: u32) -> Self {
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            let mut peaks = Peaks::default();
            // GPU time per DRM client, which is cumulative per client, so the
            // tree's GPU time is the sum of each client's last value.
            let mut gpu: BTreeMap<u64, u64> = BTreeMap::new();
            loop {
                let pids = process_tree(root);
                let anon: u64 = pids.iter().filter_map(|pid| rss_anon(*pid)).sum();
                if anon > 0 {
                    peaks.anon = Some(peaks.anon.unwrap_or(0).max(anon));
                }
                let clients = drm_clients(&pids);
                if !clients.is_empty() {
                    let vram: u64 = clients.values().map(|client| client.vram).sum();
                    peaks.vram = Some(peaks.vram.unwrap_or(0).max(vram));
                    for (id, client) in &clients {
                        let last = gpu.entry(*id).or_default();
                        *last = (*last).max(client.engine_ns);
                    }
                    peaks.gpu_ns = Some(gpu.values().sum());
                }
                // Wakes up at once when the test exits.
                match stopped.recv_timeout(SAMPLE_INTERVAL) {
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                    Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                }
            }
            peaks
        });
        Self { stop, thread }
    }

    fn finish(self) -> Peaks {
        drop(self.stop);
        self.thread.join().unwrap_or_default()
    }
}

/// The root and all its descendants that are alive.
fn process_tree(root: u32) -> Vec<u32> {
    let mut pids = vec![root];
    let mut index = 0;
    while let Some(&pid) = pids.get(index) {
        index += 1;
        let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
            continue;
        };
        for task in tasks.flatten() {
            let Ok(children) = std::fs::read_to_string(task.path().join("children")) else {
                continue;
            };
            for child in children
                .split_ascii_whitespace()
                .filter_map(|child| child.parse::<u32>().ok())
            {
                if !pids.contains(&child) {
                    pids.push(child);
                }
            }
        }
    }
    pids
}

/// A process's anonymous resident memory, in bytes.
fn rss_anon(pid: u32) -> Option<u64> {
    parse_rss_anon(&std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?)
}

fn parse_rss_anon(status: &str) -> Option<u64> {
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("RssAnon:"))?;
    let kib: u64 = line.trim().trim_end_matches("kB").trim().parse().ok()?;
    Some(kib.saturating_mul(1024))
}

/// What one DRM client (an open GPU device) of the tree uses.
#[derive(Debug, Default, Eq, PartialEq)]
struct DrmClient {
    /// Bytes of VRAM.
    vram: u64,
    /// Engine time so far, in nanoseconds, summed over the engines.
    engine_ns: u64,
}

/// The DRM clients of the processes, by client ID. File descriptors shared
/// between processes are one client, counted once.
fn drm_clients(pids: &[u32]) -> BTreeMap<u64, DrmClient> {
    let mut clients = BTreeMap::new();
    for pid in pids {
        let Ok(fds) = std::fs::read_dir(format!("/proc/{pid}/fdinfo")) else {
            continue;
        };
        for fd in fds.flatten() {
            let Ok(text) = std::fs::read_to_string(fd.path()) else {
                continue;
            };
            if let Some((id, client)) = parse_drm_fdinfo(&text) {
                clients.entry(id).or_insert(client);
            }
        }
    }
    clients
}

/// Parses one fdinfo file, `None` unless it is a DRM client.
fn parse_drm_fdinfo(text: &str) -> Option<(u64, DrmClient)> {
    let mut id = None;
    let mut client = DrmClient::default();
    for line in text.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        if key == "drm-client-id" {
            id = value.parse().ok();
        } else if key == "drm-total-vram" || (key == "drm-memory-vram" && client.vram == 0) {
            client.vram = parse_size(value).unwrap_or(0);
        } else if key.starts_with("drm-engine-") && !key.starts_with("drm-engine-capacity") {
            let nanos = value.trim_end_matches("ns").trim();
            client.engine_ns = client.engine_ns.saturating_add(nanos.parse().unwrap_or(0));
        }
    }
    id.map(|id| (id, client))
}

/// Parses a DRM fdinfo size such as `1024 KiB`.
fn parse_size(value: &str) -> Option<u64> {
    let mut parts = value.split_ascii_whitespace();
    let number: u64 = parts.next()?.parse().ok()?;
    let factor = match parts.next() {
        None => 1,
        Some("KiB") => 1 << 10,
        Some("MiB") => 1 << 20,
        Some("GiB") => 1 << 30,
        Some(_) => return None,
    };
    Some(number.saturating_mul(factor))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_and_fdinfo_parse() {
        let status =
            "Name:\ttest\nVmRSS:\t   20480 kB\nRssAnon:\t   12288 kB\nRssFile:\t 8192 kB\n";
        assert_eq!(parse_rss_anon(status), Some(12 << 20));
        assert_eq!(parse_rss_anon("Name:\tzombie\n"), None);

        let amdgpu = "pos:\t0\nflags:\t02100002\ndrm-driver:\tamdgpu\ndrm-client-id:\t42\n\
                      drm-memory-vram:\t4096 KiB\ndrm-total-vram:\t2 MiB\n\
                      drm-engine-gfx:\t1500 ns\ndrm-engine-compute:\t500 ns\n\
                      drm-engine-capacity-gfx:\t1\n";
        assert_eq!(
            parse_drm_fdinfo(amdgpu),
            Some((
                42,
                DrmClient {
                    vram: 2 << 20,
                    engine_ns: 2000,
                }
            )),
            "total VRAM wins over the older key, capacities are not time"
        );
        let older = "drm-client-id:\t7\ndrm-memory-vram:\t1 GiB\n";
        assert_eq!(
            parse_drm_fdinfo(older).map(|(_, client)| client.vram),
            Some(1 << 30)
        );
        assert_eq!(
            parse_drm_fdinfo("pos:\t0\nflags:\t0\n"),
            None,
            "not a DRM file"
        );
    }

    #[test]
    fn measurements_round_trip_through_the_file() {
        let dir = camino_tempfile::Utf8TempDir::with_prefix("nextest-ration-").expect("temp dir");
        let path = dir.path().join("m.json").into_std_path_buf();
        let measurement = Measurement {
            cpu_us: Some(5),
            peak_anon: Some(1 << 20),
            io_read_bytes: Some(0),
            ..Measurement::default()
        };
        measurement.write(&path).expect("written");
        assert_eq!(Measurement::take(&path), Some(measurement));
        assert!(!path.exists(), "the file is removed");
        assert_eq!(Measurement::take(&path), None, "nothing to take twice");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_process_tree_includes_grandchildren() {
        // sh starts a sleep and waits for it.
        let mut child = std::process::Command::new("sh")
            .args(["-c", "sleep 5 & wait"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("sh spawned");
        let root = child.id();
        let mut tree = Vec::new();
        for _ in 0..100 {
            tree = process_tree(root);
            if tree.len() >= 2 {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        for pid in tree.iter().rev() {
            _ = nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(i32::try_from(*pid).expect("pid fits")),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        _ = child.wait();
        assert!(tree.len() >= 2, "the sleep is found below sh: {tree:?}");
        assert_eq!(tree.first(), Some(&root));
    }
}
