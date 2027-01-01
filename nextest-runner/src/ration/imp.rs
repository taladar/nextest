// Copyright (c) The nextest Contributors
// SPDX-License-Identifier: MIT OR Apache-2.0

//! The client side of rationd's socket protocol, as far as nextest needs it.
//!
//! The protocol is newline-delimited JSON over a Unix socket. This module
//! speaks the small part of it nextest uses, written here rather than taken
//! from rationd's crates, so nextest keeps no dependency on them. The
//! handshake checks the protocol version, and any other version means "no
//! rationd".
//!
//! One task owns the connection (see [`run_connection`]). Test tasks talk to
//! it through [`RationClient`] and [`RationGrant`], which send commands over
//! a channel: an acquire carries its own channel for the replies to it, so
//! any number of tests can wait on one connection at the same time. If
//! rationd closes the connection (a crash; a restart keeps it), the task
//! reconnects, takes the grants of running tests back, and asks again for the
//! waiting ones in their place in rationd's queue.

use crate::trace::{Blocker, TRACEPARENT_ENV, Wait};
use camino::{Utf8Path, Utf8PathBuf};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, warn};

/// The protocol version this module speaks.
const PROTOCOL_VERSION: u32 = 1;

/// Where rationd listens unless `RATION_SOCKET` says otherwise.
const DEFAULT_SOCKET: &str = "/run/rationd/rationd.sock";

/// The environment variable naming another socket.
const SOCKET_ENV: &str = "RATION_SOCKET";

/// The environment variable carrying a grant's context token.
///
/// `ration run` and other clients set it for their children. Grants asked for
/// under it are children of that grant and borrow its reservation first.
/// Nextest reads it to nest under an enclosing grant (for example the one a
/// pre-commit hook holds for the whole test run), and sets it for each test
/// to the test's own grant.
pub(crate) const CONTEXT_ENV: &str = "RATION_CONTEXT";

/// The environment variable carrying the units of named resources a grant
/// was assigned (an avatar of a test account pool, a worktree), as JSON:
/// `{"resource": [{"name": "unit", "data": {..}}]}`.
///
/// `ration run` sets it for its children, keeping the units of outer grants.
/// Nextest does the same for each test whose grant got units: the test sees
/// the units of the enclosing grants and its own.
pub(crate) const UNITS_ENV: &str = "RATION_UNITS";

/// The environment variable naming the repository that copied source trees
/// belong to, as JSON: `{"<directory>": "<repo of the history key>"}`.
///
/// A tool that copies a tree to work in it (such as cargo-mutants) sets it, so
/// that the tests run there keep their history with the original repository.
/// The entry with the longest directory containing the workspace wins.
const REPOS_ENV: &str = "RATION_REPOS";

/// The units of named resources by resource, as rationd sends them and
/// [`UNITS_ENV`] carries them. The units are kept as JSON, since nextest
/// only passes them on.
pub(crate) type RationUnits = serde_json::Map<String, serde_json::Value>;

/// The environment variable that turns admission off when set to `0`,
/// `false`, or `off`.
const DISABLE_ENV: &str = "NEXTEST_RATION";

/// The client name sent in the handshake, shown in `ration status`.
const CLIENT_NAME: &str = "cargo-nextest";

/// How long the connection and the handshake may take.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long the connection task tries to reconnect after rationd closed the
/// connection, before the rest of the run goes without admission.
///
/// A restart of rationd normally keeps the connection; after a crash, rationd
/// closes it, comes back within seconds, and keeps the grants of the tests
/// that are running for a while so they can be taken back.
const RECONNECT_PATIENCE: Duration = Duration::from_secs(60);

/// The longest pause between two attempts to reconnect.
const RECONNECT_PAUSE_MAX: Duration = Duration::from_secs(2);

/// The number of keys per `plan` request.
///
/// rationd closes the connection on a message over 1 MiB, which the keys of a
/// few thousand tests exceed. It also serves nothing else while it answers a
/// request, not even the jobserver tokens other builds wait for, so each
/// request must be quick.
const PLAN_BATCH: usize = 100;

/// How long planning all tests may take. rationd looks up the history of every
/// key, which takes a while for thousands of tests.
const PLAN_TIMEOUT: Duration = Duration::from_secs(60);

/// How long an acquire may wait for rationd's first answer before the test
/// stops waiting and runs anyway. Once rationd has answered (`queued`), the
/// request waits as long as it takes: rationd repeats `queued` only when the
/// position or the reason changes, so a test queued behind a long one hears
/// nothing for minutes, and a lost connection is reported on its own.
const QUEUE_SILENCE_TIMEOUT: Duration = Duration::from_secs(120);

/// A history key: the repository, the test binary, and the test.
///
/// This matches the keys `ration history import-junit` produces from nextest's
/// JUnit reports, so imported durations and measured runs share a history.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize)]
pub(crate) struct RationKey {
    /// The absolute git common dir of the workspace, shared by all worktrees
    /// of a repository, or the workspace root outside of git.
    pub(crate) repo: Arc<str>,
    /// The test binary ID.
    pub(crate) binary: String,
    /// The test name.
    pub(crate) test: String,
}

/// The cost of a grant in each budget dimension.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub(crate) struct RationCost {
    /// CPU cores.
    pub(crate) cpu: f64,
    /// Bytes of anonymous memory.
    pub(crate) mem: u64,
    /// The share of the GPU, from 0 to 1.
    pub(crate) gpu: f64,
    /// Bytes of GPU memory.
    #[serde(skip_serializing_if = "is_zero")]
    pub(crate) vram: u64,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// How a test attempt ended, as rationd records it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RationOutcome {
    /// The attempt passed.
    Success,
    /// The attempt failed.
    Failure,
    /// The attempt was terminated for taking too long.
    Timeout,
    /// The attempt was killed by a signal.
    Signal,
}

/// What a test attempt used, reported to rationd for its history.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub(crate) struct RationUsage {
    /// The wall-clock time of the attempt, without the time spent waiting for
    /// admission.
    pub(crate) duration_ms: u64,
    /// CPU time, user plus system, of the whole process tree.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) cpu_us: Option<u64>,
    /// The peak anonymous memory of the whole process tree.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) peak_anon: Option<u64>,
    /// The peak GPU memory of the whole process tree.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) peak_vram: Option<u64>,
    /// The GPU time of the whole process tree.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) gpu_ns: Option<u64>,
    /// Bytes read from storage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) io_read_bytes: Option<u64>,
    /// Bytes written to storage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) io_write_bytes: Option<u64>,
    /// The device (`major:minor`) of the file system most of the I/O goes to,
    /// which rationd maps to one of its I/O device groups. The byte counts
    /// alone don't say which disk they went to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) io_device: Option<String>,
    /// The time spent waiting for admission.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) queued_ms: Option<u64>,
    /// How the attempt ended.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) outcome: Option<RationOutcome>,
}

/// What a test asks rationd for.
#[derive(Clone, Debug)]
pub(crate) struct AdmissionRequest {
    /// The history key. Without an explicit cost, rationd projects the cost
    /// from this key's history, then from its binary's history.
    pub(crate) key: RationKey,
    /// A short description for `ration status`.
    pub(crate) label: String,
    /// Named resources to hold while the test runs, in rationd's claim
    /// syntax (`name`, `name:N`, or `name:read`).
    pub(crate) claims: Vec<String>,
    /// The cost to use while the key has no history yet.
    pub(crate) default_cost: Option<RationCost>,
    /// The `traceparent` of the test's span, if it has one. rationd then says
    /// what the test waits for, and others that wait for the test can link to
    /// it.
    pub(crate) trace: Option<String>,
}

/// A connection to rationd, shared by all tests of a run.
///
/// Cloning is cheap, and clones share the connection.
#[derive(Clone, Debug)]
pub(crate) struct RationClient {
    commands: mpsc::UnboundedSender<Command>,
    repo: Arc<str>,
    context: Option<Arc<str>>,
    /// The units of the enclosing grants, from [`UNITS_ENV`].
    inherited_units: Arc<RationUnits>,
    /// The `traceparent` nextest was started with, for the tests without a
    /// span of their own. rationd ignores one that isn't valid or recorded.
    inherited_trace: Option<Arc<str>>,
    gave_up: Arc<AtomicBool>,
}

impl RationClient {
    /// Connects to rationd for the workspace at `workspace_root`.
    ///
    /// Returns `None` when rationd isn't there, when it speaks another
    /// protocol version, when `NEXTEST_RATION` turns admission off, or on
    /// platforms without Unix sockets. Each case is logged at debug level
    /// only. Must be called within a Tokio runtime, which then runs the
    /// connection.
    pub(crate) async fn connect(workspace_root: &Utf8Path) -> Option<Self> {
        if let Ok(value) = std::env::var(DISABLE_ENV)
            && matches!(value.trim(), "0" | "false" | "off")
        {
            debug!("rationd admission disabled by {DISABLE_ENV}={value}");
            return None;
        }
        let socket = std::env::var_os(SOCKET_ENV)
            .filter(|path| !path.is_empty())
            .map_or_else(
                || std::path::PathBuf::from(DEFAULT_SOCKET),
                std::path::PathBuf::from,
            );
        let context = std::env::var(CONTEXT_ENV)
            .ok()
            .filter(|token| !token.is_empty());
        let repo = repository_key(workspace_root).await;
        let mut client = Self::connect_at(&socket, repo, context).await?;
        client.inherited_units = Arc::new(inherited_units());
        client.inherited_trace = std::env::var(TRACEPARENT_ENV)
            .ok()
            .filter(|context| !context.is_empty())
            .map(Into::into);
        Some(client)
    }

    /// Connects to rationd at `socket`, with an explicit repository and
    /// enclosing context.
    pub(crate) async fn connect_at(
        socket: &std::path::Path,
        repo: String,
        context: Option<String>,
    ) -> Option<Self> {
        Self::connect_with(socket, repo, context, RECONNECT_PATIENCE).await
    }

    /// [`Self::connect_at`], trying to reconnect for up to `patience` when
    /// rationd closes the connection.
    async fn connect_with(
        socket: &std::path::Path,
        repo: String,
        context: Option<String>,
        patience: Duration,
    ) -> Option<Self> {
        let stream = match tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake(socket)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(error)) => {
                debug!(
                    "running tests without rationd admission: {}: {error}",
                    socket.display()
                );
                return None;
            }
            Err(_elapsed) => {
                debug!(
                    "running tests without rationd admission: {}: no handshake reply",
                    socket.display()
                );
                return None;
            }
        };
        debug!("rationd admits the tests ({})", socket.display());
        let (commands, receiver) = mpsc::unbounded_channel();
        tokio::spawn(run_connection(
            socket.to_path_buf(),
            patience,
            stream,
            receiver,
        ));
        Some(Self {
            commands,
            repo: repo.into(),
            context: context.map(Into::into),
            inherited_units: Arc::default(),
            inherited_trace: None,
            gave_up: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Returns the history key of a test.
    pub(crate) fn key(&self, binary: &str, test: &str) -> RationKey {
        RationKey {
            repo: self.repo.clone(),
            binary: binary.to_owned(),
            test: test.to_owned(),
        }
    }

    /// Asks for the projected duration of each key, in order.
    ///
    /// `None` for a key without any history, not even of its binary. Returns
    /// `None` altogether if rationd doesn't answer. Asks in batches of
    /// [`PLAN_BATCH`] keys.
    pub(crate) async fn plan(&self, keys: Vec<RationKey>) -> Option<Vec<Option<Duration>>> {
        let count = keys.len();
        match tokio::time::timeout(PLAN_TIMEOUT, self.plan_batches(&keys)).await {
            Ok(Some(durations)) if durations.len() == count => Some(durations),
            Ok(Some(durations)) => {
                debug!(
                    "rationd planned {} of {count} tests, not ordering by duration",
                    durations.len()
                );
                None
            }
            Ok(None) => {
                debug!("rationd did not plan the tests, not ordering by duration");
                None
            }
            Err(_elapsed) => {
                debug!("rationd took too long to plan the tests, not ordering by duration");
                None
            }
        }
    }

    /// Asks for the projected durations batch by batch, `None` if rationd
    /// doesn't answer one of them.
    async fn plan_batches(&self, keys: &[RationKey]) -> Option<Vec<Option<Duration>>> {
        let mut durations = Vec::with_capacity(keys.len());
        for batch in keys.chunks(PLAN_BATCH) {
            let (reply, response) = oneshot::channel();
            let command = Command::Plan {
                keys: batch.to_vec(),
                reply,
            };
            self.commands.send(command).ok()?;
            durations.extend(response.await.ok()??);
        }
        Some(durations)
    }

    /// Waits until rationd admits a test.
    ///
    /// [`Acquired::RunWithout`] means "run it anyway": rationd went away or
    /// never answered (logged once as a warning, after which the rest of the
    /// run goes without admission). A refusal for the moment (rationd's queue
    /// is full) is no such answer: the request is made again after a delay,
    /// until rationd admits it. Any other refusal is
    /// [`Acquired::Refused`]. Dropping the returned future stops waiting; a
    /// grant that arrives later is released at once.
    pub(crate) async fn acquire(&self, mut request: AdmissionRequest) -> Acquired {
        let label = request.label.clone();
        if request.trace.is_none() {
            request.trace = self.inherited_trace.as_deref().map(str::to_owned);
        }
        let mut wait = Wait::default();
        let started = Instant::now();
        // Whether rationd answered at all, so that its silence after that is
        // a wait in its queue rather than a dead rationd.
        let mut answered = false;
        let mut refusals = 0;
        loop {
            match self
                .acquire_once(request.clone(), &label, started, &mut answered, &mut wait)
                .await
            {
                Attempt::Done(Acquired::Granted(mut grant)) => {
                    if let Some((_, until)) = &mut wait.period {
                        *until = SystemTime::now();
                    }
                    grant.wait = wait;
                    return Acquired::Granted(grant);
                }
                Attempt::Done(acquired) => return acquired,
                Attempt::AskAgain(message) => {
                    let delay = retry_delay(refusals);
                    refusals = refusals.saturating_add(1);
                    debug!(
                        "{label}: rationd cannot queue it now, asking again in {}s: {message}",
                        delay.as_secs()
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    /// Asks rationd once to admit a test, and waits for its answer.
    async fn acquire_once(
        &self,
        request: AdmissionRequest,
        label: &str,
        started: Instant,
        answered: &mut bool,
        wait: &mut Wait,
    ) -> Attempt {
        if self.gave_up.load(Ordering::Relaxed) {
            return Attempt::Done(Acquired::RunWithout);
        }
        let asked = SystemTime::now();
        let (events, mut receiver) = mpsc::unbounded_channel();
        let command = Command::Acquire {
            request,
            context: self.context.clone(),
            events,
        };
        if self.commands.send(command).is_err() {
            self.give_up("the connection to rationd is closed");
            return Attempt::Done(Acquired::RunWithout);
        }
        loop {
            let event = if *answered {
                Ok(receiver.recv().await)
            } else {
                tokio::time::timeout(QUEUE_SILENCE_TIMEOUT, receiver.recv()).await
            };
            match event {
                Ok(Some(AcquireEvent::Queued {
                    position,
                    reason,
                    causes,
                })) => {
                    *answered = true;
                    wait.period.get_or_insert((asked, asked));
                    add_causes(wait, causes);
                    debug!("{label}: waiting for rationd (position {position}): {reason}");
                }
                Ok(Some(AcquireEvent::Granted {
                    grant,
                    context,
                    units,
                })) => {
                    return Attempt::Done(Acquired::Granted(RationGrant {
                        id: grant,
                        context,
                        units_env: units_env(&self.inherited_units, units),
                        queued: started.elapsed(),
                        wait: Wait::default(),
                        commands: self.commands.clone(),
                    }));
                }
                Ok(Some(AcquireEvent::Refused { kind, message })) => {
                    // An answer all the same: rationd is there.
                    *answered = true;
                    if refused_for_now(&kind) {
                        wait.period.get_or_insert((asked, asked));
                        return Attempt::AskAgain(message);
                    }
                    return Attempt::Done(Acquired::Refused(format!("{message} ({kind})")));
                }
                Ok(Some(AcquireEvent::Lost) | None) => {
                    self.give_up("the connection to rationd was lost");
                    return Attempt::Done(Acquired::RunWithout);
                }
                Err(_elapsed) => {
                    self.give_up(&format!(
                        "rationd did not answer {label}'s request for {}s",
                        QUEUE_SILENCE_TIMEOUT.as_secs()
                    ));
                    return Attempt::Done(Acquired::RunWithout);
                }
            }
        }
    }

    /// Stops asking rationd for the rest of the run, warning once.
    fn give_up(&self, why: &str) {
        if !self.gave_up.swap(true, Ordering::Relaxed) {
            warn!("{why}; running the remaining tests without rationd admission");
        }
    }
}

/// A grant held while a test runs.
///
/// Dropping it releases the grant.
#[derive(Debug)]
pub(crate) struct RationGrant {
    id: u64,
    context: String,
    /// The value of [`UNITS_ENV`] for the test, if the grant got units.
    units_env: Option<String>,
    queued: Duration,
    /// When and what for the test waited.
    wait: Wait,
    commands: mpsc::UnboundedSender<Command>,
}

impl RationGrant {
    /// Returns when and what for the test waited. What for is only known for
    /// a traced test.
    pub(crate) fn wait(&self) -> &Wait {
        &self.wait
    }

    /// Returns the context token to pass to the test as `RATION_CONTEXT`.
    pub(crate) fn context(&self) -> &str {
        &self.context
    }

    /// Returns the value to pass to the test as `RATION_UNITS`: the units of
    /// the enclosing grants and the units this grant was assigned. `None`
    /// if the grant got no units, when the inherited variable reaches the
    /// test unchanged.
    pub(crate) fn units_env(&self) -> Option<&str> {
        self.units_env.as_deref()
    }

    /// Reports what one attempt of the test used. Each report is one run in
    /// rationd's history.
    pub(crate) fn report(&self, mut usage: RationUsage) {
        usage.queued_ms.get_or_insert(duration_ms(self.queued));
        // A failure to send means the connection is gone, which releases the
        // grant and drops the report anyway.
        _ = self.commands.send(Command::Report {
            grant: self.id,
            usage,
        });
    }
}

impl Drop for RationGrant {
    fn drop(&mut self) {
        // A failure to send means the connection is gone, which releases the
        // grant anyway.
        _ = self.commands.send(Command::Release { grant: self.id });
    }
}

/// Reads the units of the enclosing grants from [`UNITS_ENV`]; none if it is
/// unset or unreadable.
fn inherited_units() -> RationUnits {
    std::env::var(UNITS_ENV)
        .ok()
        .and_then(|json| serde_json::from_str(&json).ok())
        .unwrap_or_default()
}

/// The [`UNITS_ENV`] value for a test whose grant got `units`: the inherited
/// units with the grant's added, a resource of the grant's replacing the same
/// resource of an enclosing grant, as `ration run` does. `None` if the grant
/// got no units.
fn units_env(inherited: &RationUnits, units: RationUnits) -> Option<String> {
    if units.is_empty() {
        return None;
    }
    let mut all = inherited.clone();
    all.extend(units);
    serde_json::to_string(&all).ok()
}

/// Converts a duration to whole milliseconds, saturating.
pub(crate) fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Returns the device number (`major:minor`) of the file system `path` is on.
///
/// A device number rather than the path itself, since rationd runs as its own
/// user and might not be able to look into home directories.
#[cfg(target_os = "linux")]
pub(crate) fn device_number(path: &Utf8Path) -> Option<String> {
    use std::os::unix::fs::MetadataExt;

    let device = std::fs::metadata(path).ok()?.dev();
    Some(format!("{}:{}", libc::major(device), libc::minor(device)))
}

/// Device numbers are only known to rationd on Linux.
#[cfg(not(target_os = "linux"))]
pub(crate) fn device_number(_path: &Utf8Path) -> Option<String> {
    None
}

/// Returns the repository that `repos`, the JSON object in [`REPOS_ENV`], names
/// for the source tree `dir`: the entry with the longest directory containing
/// it. Returns `None` if there is none, or if `repos` is invalid.
fn copied_repository(repos: &str, dir: &Utf8Path) -> Option<String> {
    let canonical = |path: &Utf8Path| path.canonicalize_utf8().unwrap_or_else(|_| path.to_owned());
    let repos: BTreeMap<Utf8PathBuf, String> = serde_json::from_str(repos).ok()?;
    let dir = canonical(dir);
    repos
        .into_iter()
        .map(|(tree, repo)| (canonical(&tree), repo))
        .filter(|(tree, repo)| tree.is_absolute() && !repo.is_empty() && dir.starts_with(tree))
        .max_by_key(|(tree, _)| tree.components().count())
        .map(|(_, repo)| repo)
}

/// Returns the repository part of the history keys: the repository
/// [`REPOS_ENV`] names for the workspace, else the absolute git common dir of
/// the workspace, so that all worktrees of a repository share their history,
/// or the workspace root outside of git.
async fn repository_key(workspace_root: &Utf8Path) -> String {
    if let Some(repo) = std::env::var(REPOS_ENV)
        .ok()
        .and_then(|repos| copied_repository(&repos, workspace_root))
    {
        return repo;
    }
    let output = tokio::process::Command::new("git")
        .arg("rev-parse")
        .arg("--path-format=absolute")
        .arg("--git-common-dir")
        .current_dir(workspace_root)
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .await;
    match output {
        Ok(output) if output.status.success() => match String::from_utf8(output.stdout) {
            Ok(dir) if !dir.trim().is_empty() => dir.trim().to_owned(),
            _ => workspace_root.to_string(),
        },
        _ => workspace_root.to_string(),
    }
}

/// A command from a client handle to the connection task.
#[derive(Debug)]
enum Command {
    Acquire {
        request: AdmissionRequest,
        context: Option<Arc<str>>,
        events: mpsc::UnboundedSender<AcquireEvent>,
    },
    Plan {
        keys: Vec<RationKey>,
        reply: oneshot::Sender<Option<Vec<Option<Duration>>>>,
    },
    Report {
        grant: u64,
        usage: RationUsage,
    },
    Release {
        grant: u64,
    },
}

/// What the connection task tells a waiting acquire.
#[derive(Debug)]
enum AcquireEvent {
    Queued {
        position: u32,
        reason: String,
        causes: Vec<WireCause>,
    },
    Granted {
        grant: u64,
        context: String,
        units: RationUnits,
    },
    Refused {
        /// rationd's `kind` of the error, such as `busy` or `invalid`.
        kind: String,
        message: String,
    },
    Lost,
}

/// Adds what a `queued` reply says a test waits for to `wait`.
fn add_causes(wait: &mut Wait, causes: Vec<WireCause>) {
    for cause in causes {
        match cause {
            WireCause::Budget => wait.budget = true,
            WireCause::Held { resource, trace } => {
                let blocker = Blocker { resource, trace };
                if !wait.blockers.contains(&blocker) {
                    wait.blockers.push(blocker);
                }
            }
            WireCause::Other => {}
        }
    }
}

/// Whether rationd refused a request of `kind` only for the moment, so that
/// asking again later may succeed: its queue was full (`busy`), or the
/// request waited past its own deadline (`timeout`). Every other kind is a
/// mistake in the request or in rationd that asking again will not mend.
fn refused_for_now(kind: &str) -> bool {
    matches!(kind, "busy" | "timeout")
}

/// How long to wait before asking again after a refusal for the moment,
/// by the number of refusals so far: doubling from 1 s up to 10 s.
fn retry_delay(refusals: u32) -> Duration {
    Duration::from_secs(1u64 << refusals.min(4)).min(RETRY_DELAY_MAX)
}

/// The outcome of asking rationd once.
enum Attempt {
    Done(Acquired),
    /// Refused for the moment, with rationd's message: ask again later.
    AskAgain(String),
}

/// The longest wait between asking again after a refusal for the moment.
const RETRY_DELAY_MAX: Duration = Duration::from_secs(10);

/// The outcome of waiting for rationd.
#[derive(Debug)]
pub(crate) enum Acquired {
    /// Admitted: hold the grant while the test runs.
    Granted(RationGrant),
    /// rationd is gone or never answered: run the test without it.
    RunWithout,
    /// rationd refused the request for good, with its message: the request
    /// is wrong (a claim of a resource it does not know or that the user
    /// may not use, say), so the test must not run as if it were admitted.
    Refused(String),
}

/// A message to rationd.
#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireRequest<'a> {
    Hello {
        version: u32,
        client: &'a str,
    },
    Acquire {
        req: u64,
        key: &'a RationKey,
        class: &'a str,
        #[serde(skip_serializing_if = "<[String]>::is_empty")]
        claims: &'a [String],
        #[serde(skip_serializing_if = "Option::is_none")]
        context: Option<&'a str>,
        label: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        default_cost: Option<&'a RationCost>,
        /// When the request was first sent, in milliseconds since the Unix
        /// epoch, if it is sent again after a lost connection: it keeps its
        /// place in rationd's queue.
        #[serde(skip_serializing_if = "Option::is_none")]
        queued_since_ms: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        trace: Option<&'a str>,
    },
    Release {
        grant: u64,
    },
    /// Takes a grant back on a new connection after rationd lost the one it
    /// was given on.
    Reattach {
        grant: u64,
        context: &'a str,
    },
    Report {
        grant: u64,
        usage: &'a RationUsage,
    },
    Plan {
        keys: &'a [RationKey],
    },
}

/// A message from rationd. Messages nextest has no use for are `Other`.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireResponse {
    Welcome {
        version: u32,
    },
    Queued {
        req: u64,
        #[serde(default)]
        position: u32,
        #[serde(default)]
        reason: String,
        /// What it waits for; only sent for a request with a `trace`.
        #[serde(default)]
        causes: Vec<WireCause>,
    },
    Granted {
        req: u64,
        grant: u64,
        #[serde(default)]
        context: String,
        /// The units assigned to the grant, by resource; absent from older
        /// rationd versions and for grants claiming no pool.
        #[serde(default)]
        units: RationUnits,
    },
    Projections {
        projections: Vec<WireProjection>,
    },
    Error {
        #[serde(default)]
        req: Option<u64>,
        #[serde(default)]
        kind: String,
        #[serde(default)]
        message: String,
    },
    #[serde(other)]
    Other,
}

/// One reason a request is queued. Reasons nextest has no use for are
/// `Other`.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WireCause {
    /// The machine's CPU, memory, GPU, or I/O.
    Budget,
    /// Someone holds a resource.
    Held {
        #[serde(default)]
        resource: String,
        /// The `traceparent` of whoever holds it, if that is traced.
        #[serde(default)]
        trace: Option<String>,
    },
    #[serde(other)]
    Other,
}

/// One projection in a `projections` reply.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct WireProjection {
    duration_ms: Option<u64>,
}

#[cfg(unix)]
type Stream = tokio::net::UnixStream;

#[cfg(not(unix))]
type Stream = std::convert::Infallible;

/// Connects to `socket` and performs the handshake.
#[cfg(unix)]
async fn handshake(socket: &std::path::Path) -> std::io::Result<Stream> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let mut stream = tokio::net::UnixStream::connect(socket).await?;
    let hello = WireRequest::Hello {
        version: PROTOCOL_VERSION,
        client: CLIENT_NAME,
    };
    stream.write_all(&encode(&hello)?).await?;
    // Read the reply byte by byte up to the newline, so that nothing after it
    // is buffered away from the connection task.
    let mut line = Vec::new();
    {
        let mut reader = BufReader::with_capacity(1, &mut stream);
        reader.read_until(b'\n', &mut line).await?;
    }
    match serde_json::from_slice::<WireResponse>(&line) {
        Ok(WireResponse::Welcome { version }) if version == PROTOCOL_VERSION => Ok(stream),
        Ok(WireResponse::Welcome { version }) => Err(std::io::Error::other(format!(
            "rationd speaks protocol version {version}, nextest speaks {PROTOCOL_VERSION}"
        ))),
        Ok(other) => Err(std::io::Error::other(format!(
            "unexpected handshake reply: {other:?}"
        ))),
        Err(error) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unreadable handshake reply: {error}"),
        )),
    }
}

#[cfg(not(unix))]
async fn handshake(_socket: &std::path::Path) -> std::io::Result<Stream> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "rationd is only available on Unix",
    ))
}

/// Encodes a message as one line.
fn encode(message: &WireRequest<'_>) -> std::io::Result<Vec<u8>> {
    let mut line = serde_json::to_vec(message).map_err(std::io::Error::other)?;
    line.push(b'\n');
    Ok(line)
}

/// An acquire waiting for its reply, kept so that it can be sent again on a
/// new connection.
#[derive(Debug)]
struct Waiter {
    events: mpsc::UnboundedSender<AcquireEvent>,
    request: AdmissionRequest,
    context: Option<Arc<str>>,
    /// When it was first sent, in milliseconds since the Unix epoch.
    since_ms: i64,
}

/// The state of the connection task.
#[derive(Debug, Default)]
struct Connection {
    next_req: u64,
    /// The acquires waiting for a reply, by request ID.
    waiting: HashMap<u64, Waiter>,
    /// The plans waiting for a reply, in the order they were sent. rationd
    /// answers requests other than acquires in order.
    plans: VecDeque<oneshot::Sender<Option<Vec<Option<Duration>>>>>,
    /// The grants held by tests, with their context tokens, to take back on
    /// a new connection.
    held: HashMap<u64, String>,
}

/// Milliseconds since the Unix epoch.
fn wall_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
        })
}

impl Connection {
    /// The line asking for `waiter`'s grant as request `req`.
    fn encode_acquire(req: u64, waiter: &Waiter, again: bool) -> std::io::Result<Vec<u8>> {
        encode(&WireRequest::Acquire {
            req,
            key: &waiter.request.key,
            class: "normal",
            claims: &waiter.request.claims,
            context: waiter.context.as_deref(),
            label: &waiter.request.label,
            default_cost: waiter.request.default_cost.as_ref(),
            queued_since_ms: again.then_some(waiter.since_ms),
            trace: waiter.request.trace.as_deref(),
        })
    }

    /// The lines to send on a new connection after the old one was lost:
    /// the held grants are taken back, and the waiting acquires asked for
    /// again in their place in the queue. Plans waiting for a reply get
    /// none.
    fn resume(&mut self) -> Vec<Vec<u8>> {
        for reply in self.plans.drain(..) {
            _ = reply.send(None);
        }
        let mut lines: Vec<Vec<u8>> = self
            .held
            .iter()
            .filter_map(|(grant, context)| {
                encode(&WireRequest::Reattach {
                    grant: *grant,
                    context,
                })
                .ok()
            })
            .collect();
        let mut waiting: Vec<(&u64, &Waiter)> = self.waiting.iter().collect();
        waiting.sort_by_key(|(req, _)| **req);
        lines.extend(
            waiting
                .into_iter()
                .filter_map(|(req, waiter)| Self::encode_acquire(*req, waiter, true).ok()),
        );
        lines
    }

    /// Turns a command into the line to send, registering what waits for a
    /// reply.
    fn encode_command(&mut self, command: Command) -> Option<Vec<u8>> {
        let encoded = match &command {
            Command::Acquire {
                request,
                context,
                events,
            } => {
                self.next_req = self.next_req.wrapping_add(1);
                let waiter = Waiter {
                    events: events.clone(),
                    request: request.clone(),
                    context: context.clone(),
                    since_ms: wall_ms(),
                };
                let line = Self::encode_acquire(self.next_req, &waiter, false);
                if line.is_ok() {
                    self.waiting.insert(self.next_req, waiter);
                }
                line
            }
            Command::Plan { keys, .. } => encode(&WireRequest::Plan { keys }),
            Command::Report { grant, usage } => encode(&WireRequest::Report {
                grant: *grant,
                usage,
            }),
            Command::Release { grant } => {
                self.held.remove(grant);
                encode(&WireRequest::Release { grant: *grant })
            }
        };
        let line = match encoded {
            Ok(line) => line,
            Err(error) => {
                // Serializing these types can't fail in practice. If it ever
                // does, the command's waiter gets the same answer as for a
                // lost connection.
                debug!("encoding a rationd request: {error}");
                Self::reject(command);
                return None;
            }
        };
        match command {
            Command::Plan { reply, .. } => self.plans.push_back(reply),
            Command::Acquire { .. } | Command::Report { .. } | Command::Release { .. } => {}
        }
        Some(line)
    }

    /// Handles one line from rationd, returning a line to send back if any.
    fn handle_line(&mut self, line: &str) -> Option<Vec<u8>> {
        let response = match serde_json::from_str::<WireResponse>(line) {
            Ok(response) => response,
            Err(error) => {
                debug!("ignoring an unreadable message from rationd ({error}): {line}");
                return None;
            }
        };
        match response {
            WireResponse::Queued {
                req,
                position,
                reason,
                causes,
            } => {
                if let Some(waiter) = self.waiting.get(&req) {
                    // If the waiter is gone, the entry stays until the grant
                    // arrives, which is then released.
                    _ = waiter.events.send(AcquireEvent::Queued {
                        position,
                        reason,
                        causes,
                    });
                }
                None
            }
            WireResponse::Granted {
                req,
                grant,
                context,
                units,
            } => {
                let delivered = self.waiting.remove(&req).is_some_and(|waiter| {
                    waiter
                        .events
                        .send(AcquireEvent::Granted {
                            grant,
                            context: context.clone(),
                            units,
                        })
                        .is_ok()
                });
                if delivered {
                    self.held.insert(grant, context);
                    None
                } else {
                    // Nobody waits for this grant anymore (the run was
                    // cancelled, or the wait timed out): give it back.
                    encode(&WireRequest::Release { grant }).ok()
                }
            }
            WireResponse::Error {
                req: Some(req),
                kind,
                message,
            } => {
                if let Some(waiter) = self.waiting.remove(&req) {
                    _ = waiter.events.send(AcquireEvent::Refused { kind, message });
                }
                None
            }
            WireResponse::Error {
                req: None, message, ..
            } => {
                // The reply to a report or a release, for a grant rationd no
                // longer knows. Nothing to do about it.
                debug!("rationd: {message}");
                None
            }
            WireResponse::Projections { projections } => {
                if let Some(reply) = self.plans.pop_front() {
                    let durations = projections
                        .into_iter()
                        .map(|projection| projection.duration_ms.map(Duration::from_millis))
                        .collect();
                    _ = reply.send(Some(durations));
                }
                None
            }
            WireResponse::Welcome { .. } | WireResponse::Other => None,
        }
    }

    /// Answers everything that waits, after the connection was lost.
    fn lose(&mut self) {
        self.held.clear();
        for (_, waiter) in self.waiting.drain() {
            _ = waiter.events.send(AcquireEvent::Lost);
        }
        for reply in self.plans.drain(..) {
            _ = reply.send(None);
        }
    }

    /// Answers a command that can't be sent.
    fn reject(command: Command) {
        match command {
            Command::Acquire { events, .. } => _ = events.send(AcquireEvent::Lost),
            Command::Plan { reply, .. } => _ = reply.send(None),
            Command::Report { .. } | Command::Release { .. } => {}
        }
    }
}

/// Runs the connection until every client handle and grant is dropped.
///
/// Closing the connection makes rationd release whatever grants are still
/// held. When rationd closes it (it crashed and restarts), the task connects
/// again to `socket` for up to `patience`, takes the held grants back and
/// asks again for the waiting tests; commands sent meanwhile wait. Only if
/// rationd does not come back is everything that waits answered as lost.
#[cfg(unix)]
async fn run_connection(
    socket: std::path::PathBuf,
    patience: Duration,
    stream: Stream,
    mut commands: mpsc::UnboundedReceiver<Command>,
) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let mut connection = Connection::default();
    let mut current = stream;
    let mut resumed = false;
    loop {
        let (read, mut write) = current.into_split();
        let mut lines = BufReader::new(read).lines();
        let mut lost = false;
        if resumed {
            for line in connection.resume() {
                if let Err(error) = write.write_all(&line).await {
                    debug!("writing to rationd: {error}");
                    lost = true;
                    break;
                }
            }
        }
        while !lost {
            tokio::select! {
                command = commands.recv() => {
                    let Some(command) = command else {
                        return;
                    };
                    if let Some(line) = connection.encode_command(command)
                        && let Err(error) = write.write_all(&line).await
                    {
                        debug!("writing to rationd: {error}");
                        lost = true;
                    }
                }
                line = lines.next_line() => {
                    match line {
                        Ok(Some(line)) => {
                            if let Some(reply) = connection.handle_line(&line)
                                && let Err(error) = write.write_all(&reply).await
                            {
                                debug!("writing to rationd: {error}");
                                lost = true;
                            }
                        }
                        Ok(None) => {
                            debug!("rationd closed the connection");
                            lost = true;
                        }
                        Err(error) => {
                            debug!("reading from rationd: {error}");
                            lost = true;
                        }
                    }
                }
            }
        }
        match reconnect(&socket, patience).await {
            Some(stream) => {
                debug!("reconnected to rationd");
                current = stream;
                resumed = true;
            }
            None => {
                connection.lose();
                while let Some(command) = commands.recv().await {
                    Connection::reject(command);
                }
                return;
            }
        }
    }
}

/// Connects to rationd again after it closed the connection, trying for up
/// to `patience`.
#[cfg(unix)]
async fn reconnect(socket: &std::path::Path, patience: Duration) -> Option<Stream> {
    let started = Instant::now();
    let mut pause = Duration::from_millis(100);
    loop {
        match tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake(socket)).await {
            Ok(Ok(stream)) => return Some(stream),
            Ok(Err(error)) => debug!("reconnecting to rationd: {error}"),
            Err(_elapsed) => debug!("reconnecting to rationd: no handshake reply"),
        }
        if started.elapsed() >= patience {
            return None;
        }
        tokio::time::sleep(pause).await;
        pause = pause.saturating_mul(2).min(RECONNECT_PAUSE_MAX);
    }
}

#[cfg(not(unix))]
async fn run_connection(
    _socket: std::path::PathBuf,
    _patience: Duration,
    stream: Stream,
    _commands: mpsc::UnboundedReceiver<Command>,
) {
    match stream {}
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use camino_tempfile::Utf8TempDir;
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
        net::{UnixListener, unix::OwnedWriteHalf},
    };

    /// A scripted rationd on a socket in a temporary directory.
    struct FakeRationd {
        lines: Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
        write: OwnedWriteHalf,
    }

    impl FakeRationd {
        /// Accepts one connection and answers the handshake.
        async fn accept(listener: &UnixListener, version: u32) -> Self {
            let (stream, _) = listener.accept().await.expect("connection accepted");
            let (read, write) = stream.into_split();
            let mut server = Self {
                lines: BufReader::new(read).lines(),
                write,
            };
            let hello = server.receive().await;
            assert_eq!(hello["type"], "hello", "first message: {hello}");
            assert_eq!(hello["client"], CLIENT_NAME);
            server
                .send(json!({ "type": "welcome", "version": version }))
                .await;
            server
        }

        async fn receive(&mut self) -> Value {
            let line = self
                .lines
                .next_line()
                .await
                .expect("readable")
                .expect("a line");
            serde_json::from_str(&line).expect("valid JSON")
        }

        async fn send(&mut self, message: Value) {
            let mut line = serde_json::to_vec(&message).expect("serializable");
            line.push(b'\n');
            self.write.write_all(&line).await.expect("writable");
        }
    }

    fn socket() -> (Utf8TempDir, std::path::PathBuf, UnixListener) {
        let dir = Utf8TempDir::with_prefix("nextest-ration-").expect("temporary directory");
        let path = dir.path().join("rationd.sock").into_std_path_buf();
        let listener = UnixListener::bind(&path).expect("socket bound");
        (dir, path, listener)
    }

    fn request(client: &RationClient, test: &str) -> AdmissionRequest {
        AdmissionRequest {
            key: client.key("my-crate::tests", test),
            label: format!("nextest my-crate::tests {test}"),
            claims: vec!["grid:avatars".to_owned()],
            default_cost: None,
            trace: None,
        }
    }

    #[tokio::test]
    async fn without_rationd_there_is_no_client() {
        let dir = Utf8TempDir::with_prefix("nextest-ration-").expect("temporary directory");
        let missing = dir.path().join("missing.sock").into_std_path_buf();
        assert!(
            RationClient::connect_at(&missing, "/repo/.git".to_owned(), None)
                .await
                .is_none(),
            "a missing socket means no admission"
        );
    }

    #[tokio::test]
    async fn another_protocol_version_means_no_client() {
        let (_dir, path, listener) = socket();
        let server = tokio::spawn(async move {
            let _server = FakeRationd::accept(&listener, PROTOCOL_VERSION + 1).await;
        });
        assert!(
            RationClient::connect_at(&path, "/repo/.git".to_owned(), None)
                .await
                .is_none(),
            "a protocol mismatch means no admission"
        );
        server.await.expect("server finished");
    }

    #[tokio::test]
    async fn plan_acquire_report_and_release() {
        let (_dir, path, listener) = socket();
        let server = tokio::spawn(async move {
            let mut server = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;

            let plan = server.receive().await;
            assert_eq!(plan["type"], "plan");
            assert_eq!(plan["keys"].as_array().map(Vec::len), Some(2));
            assert_eq!(plan["keys"][0]["repo"], "/repo/.git");
            assert_eq!(plan["keys"][0]["binary"], "my-crate::tests");
            server
                .send(json!({
                    "type": "projections",
                    "projections": [
                        { "key": plan["keys"][0], "runs": 3, "duration_ms": 1500 },
                        { "key": plan["keys"][1], "runs": 0 },
                    ],
                }))
                .await;

            let acquire = server.receive().await;
            assert_eq!(acquire["type"], "acquire");
            assert_eq!(acquire["key"]["test"], "slow");
            assert_eq!(acquire["claims"], json!(["grid:avatars"]));
            assert_eq!(
                acquire["context"], "outer",
                "nested under the enclosing grant"
            );
            assert_eq!(
                acquire["trace"], "the run's span",
                "without a span of its own"
            );
            let req = acquire["req"].clone();
            server
                .send(json!({
                    "type": "queued", "req": req, "position": 1, "reason": "cpu",
                    "causes": [
                        { "kind": "budget" },
                        { "kind": "held", "resource": "x", "holder": {}, "trace": "other" },
                        { "kind": "something new" },
                    ],
                }))
                .await;
            server
                .send(json!({
                    "type": "granted", "req": req, "grant": 7,
                    "cost": { "cpu": 1.0, "mem": 0, "gpu": 0.0 }, "context": "inner",
                    "units": { "grid:avatars": [{ "name": "avatar-b" }] },
                }))
                .await;

            let report = server.receive().await;
            assert_eq!(report["type"], "report");
            assert_eq!(report["grant"], 7);
            assert_eq!(report["usage"]["duration_ms"], 1200);
            assert_eq!(report["usage"]["cpu_us"], 900_000);
            assert_eq!(report["usage"]["io_read_bytes"], 4096);
            assert_eq!(report["usage"]["io_device"], "252:2");
            assert_eq!(report["usage"]["outcome"], "success");
            assert!(report["usage"]["queued_ms"].is_u64(), "queued time added");
            server.send(json!({ "type": "ok" })).await;

            let release = server.receive().await;
            assert_eq!(release, json!({ "type": "release", "grant": 7 }));
        });

        let mut client =
            RationClient::connect_at(&path, "/repo/.git".to_owned(), Some("outer".to_owned()))
                .await
                .expect("connected");
        client.inherited_trace = Some("the run's span".into());
        // the enclosing grant's units, as `connect` reads them from
        // RATION_UNITS
        client.inherited_units = Arc::new(
            serde_json::from_value(json!({
                "worktree:/r": [{ "name": "main", "data": { "path": "/r" } }],
                "grid:avatars": [{ "name": "avatar-a" }],
            }))
            .expect("units"),
        );
        let durations = client
            .plan(vec![
                client.key("my-crate::tests", "slow"),
                client.key("my-crate::tests", "new"),
            ])
            .await;
        assert_eq!(
            durations,
            Some(vec![Some(Duration::from_millis(1500)), None])
        );
        let grant = granted(client.acquire(request(&client, "slow")).await);
        assert_eq!(grant.context(), "inner");
        let wait = grant.wait();
        assert!(wait.period.is_some() && wait.budget, "{wait:?}");
        assert_eq!(
            wait.blockers,
            [Blocker {
                resource: "x".to_owned(),
                trace: Some("other".to_owned()),
            }]
        );
        let units: Value =
            serde_json::from_str(grant.units_env().expect("the grant got units")).expect("JSON");
        assert_eq!(
            units,
            json!({
                "worktree:/r": [{ "name": "main", "data": { "path": "/r" } }],
                "grid:avatars": [{ "name": "avatar-b" }],
            }),
            "the enclosing grant's units stay, the test's own replace the same resource"
        );
        grant.report(RationUsage {
            duration_ms: 1200,
            cpu_us: Some(900_000),
            io_read_bytes: Some(4096),
            io_device: Some("252:2".to_owned()),
            outcome: Some(RationOutcome::Success),
            ..RationUsage::default()
        });
        drop(grant);
        server.await.expect("server checks passed");
    }

    #[tokio::test]
    async fn large_plans_are_sent_in_batches() {
        let (_dir, path, listener) = socket();
        let total = PLAN_BATCH * 2 + 1;
        let server = tokio::spawn(async move {
            let mut server = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;
            let mut sizes = Vec::new();
            while sizes.iter().sum::<usize>() < total {
                let plan = server.receive().await;
                let keys = plan["keys"].as_array().expect("keys").clone();
                sizes.push(keys.len());
                // The duration is the number in the test's name.
                let projections: Vec<Value> = keys
                    .iter()
                    .map(|key| {
                        let test = key["test"].as_str().expect("test name");
                        json!({ "key": key, "duration_ms": test.parse::<u64>().expect("number") })
                    })
                    .collect();
                server
                    .send(json!({ "type": "projections", "projections": projections }))
                    .await;
            }
            assert_eq!(sizes, [PLAN_BATCH, PLAN_BATCH, 1]);
        });
        let client = RationClient::connect_at(&path, "/repo/.git".to_owned(), None)
            .await
            .expect("connected");
        let keys = (0..total)
            .map(|number| client.key("my-crate", &number.to_string()))
            .collect();
        let expected: Vec<_> = (0..total)
            .map(|number| Some(Duration::from_millis(number as u64)))
            .collect();
        assert_eq!(client.plan(keys).await, Some(expected), "all, in order");
        server.await.expect("server checks passed");
    }

    /// The grant of an admitted test.
    #[track_caller]
    fn granted(acquired: Acquired) -> RationGrant {
        match acquired {
            Acquired::Granted(grant) => grant,
            other => panic!("expected a grant, got {other:?}"),
        }
    }

    /// A refusal for good is the test's refusal, with rationd's message;
    /// admission goes on for the other tests.
    #[tokio::test]
    async fn a_refusal_refuses_the_test_and_keeps_admission() {
        let (_dir, path, listener) = socket();
        let server = tokio::spawn(async move {
            let mut server = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;
            let first = server.receive().await;
            server
                .send(json!({
                    "type": "error", "req": first["req"], "kind": "invalid",
                    "message": "unknown resource",
                }))
                .await;
            let second = server.receive().await;
            assert_eq!(second["key"]["test"], "b", "test a is not asked for again");
            server
                .send(
                    json!({ "type": "granted", "req": second["req"], "grant": 2, "context": "c" }),
                )
                .await;
            let release = server.receive().await;
            assert_eq!(release["type"], "release");
        });
        let client = RationClient::connect_at(&path, "/repo/.git".to_owned(), None)
            .await
            .expect("connected");
        match client.acquire(request(&client, "a")).await {
            Acquired::Refused(message) => assert_eq!(message, "unknown resource (invalid)"),
            other => panic!("expected a refusal, got {other:?}"),
        }
        let grant = granted(client.acquire(request(&client, "b")).await);
        assert_eq!(
            grant.units_env(),
            None,
            "without units, RATION_UNITS is left as it is"
        );
        drop(grant);
        server.await.expect("server checks passed");
    }

    /// A full queue refuses only for the moment: the request is made again
    /// until rationd admits it, and the test never runs without a grant.
    #[tokio::test]
    async fn a_busy_rationd_is_asked_again_until_it_admits_the_test() {
        let (_dir, path, listener) = socket();
        let server = tokio::spawn(async move {
            let mut server = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;
            let first = server.receive().await;
            server
                .send(json!({
                    "type": "error", "req": first["req"], "kind": "busy",
                    "message": "512 requests are waiting already",
                }))
                .await;
            let second = server.receive().await;
            assert_eq!(second["type"], "acquire", "asked again: {second}");
            assert_eq!(second["key"]["test"], "a");
            assert_ne!(second["req"], first["req"], "as a new request");
            server
                .send(
                    json!({ "type": "granted", "req": second["req"], "grant": 3, "context": "c" }),
                )
                .await;
            let release = server.receive().await;
            assert_eq!(release, json!({ "type": "release", "grant": 3 }));
        });
        let client = RationClient::connect_at(&path, "/repo/.git".to_owned(), None)
            .await
            .expect("connected");
        let grant = granted(client.acquire(request(&client, "a")).await);
        drop(grant);
        server.await.expect("server checks passed");
    }

    #[test]
    fn only_busy_and_timeout_are_refusals_for_the_moment() {
        assert!(refused_for_now("busy"));
        assert!(refused_for_now("timeout"));
        for kind in ["invalid", "denied", "not_found", "internal", ""] {
            assert!(!refused_for_now(kind), "{kind}");
        }
        assert_eq!(retry_delay(0), Duration::from_secs(1));
        assert_eq!(retry_delay(2), Duration::from_secs(4));
        assert_eq!(retry_delay(9), RETRY_DELAY_MAX);
    }

    #[tokio::test]
    async fn after_a_lost_connection_waiting_tests_ask_again_and_grants_are_taken_back() {
        let (_dir, path, listener) = socket();
        let server = tokio::spawn(async move {
            let mut first = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;
            let acquire = first.receive().await;
            assert_eq!(acquire["type"], "acquire");
            assert_eq!(acquire.get("queued_since_ms"), None);
            first
                .send(json!({ "type": "queued", "req": acquire["req"], "position": 3, "reason": "cpu" }))
                .await;
            // rationd crashes
            drop(first);
            let mut second = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;
            let again = second.receive().await;
            assert_eq!(again["type"], "acquire");
            assert_eq!(again["key"]["test"], "a");
            assert!(
                again["queued_since_ms"].as_i64().is_some(),
                "asked again in its place: {again}"
            );
            second
                .send(json!({ "type": "granted", "req": again["req"], "grant": 7, "context": "inner" }))
                .await;
            // and again, while the test runs
            drop(second);
            let mut third = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;
            let reattach = third.receive().await;
            assert_eq!(
                reattach,
                json!({ "type": "reattach", "grant": 7, "context": "inner" })
            );
            third.send(json!({ "type": "ok" })).await;
            let release = third.receive().await;
            assert_eq!(release, json!({ "type": "release", "grant": 7 }));
        });
        let client = RationClient::connect_at(&path, "/repo/.git".to_owned(), None)
            .await
            .expect("connected");
        let grant = granted(client.acquire(request(&client, "a")).await);
        assert_eq!(grant.context(), "inner");
        // Released once the third connection is up and the grant is back.
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(grant);
        server.await.expect("server checks passed");
    }

    #[tokio::test]
    async fn a_lost_connection_ends_admission_for_the_run() {
        let (_dir, path, listener) = socket();
        let server = tokio::spawn(async move {
            let mut server = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;
            let acquire = server.receive().await;
            assert_eq!(acquire["type"], "acquire");
            // Dropping the server closes the connection, and rationd does
            // not come back.
        });
        let client =
            RationClient::connect_with(&path, "/repo/.git".to_owned(), None, Duration::ZERO)
                .await
                .expect("connected");
        assert!(matches!(
            client.acquire(request(&client, "a")).await,
            Acquired::RunWithout
        ));
        server.await.expect("server finished");
        assert!(
            matches!(
                client.acquire(request(&client, "b")).await,
                Acquired::RunWithout
            ),
            "the rest of the run goes without admission"
        );
        assert!(
            client.plan(vec![client.key("b", "c")]).await.is_none(),
            "and without a plan"
        );
    }

    #[tokio::test]
    async fn a_grant_arriving_after_the_wait_was_dropped_is_released() {
        let (_dir, path, listener) = socket();
        let (acquired_tx, acquired_rx) = oneshot::channel();
        let (dropped_tx, dropped_rx) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let mut server = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;
            let acquire = server.receive().await;
            _ = acquired_tx.send(());
            // Grant only after the waiting side gave up.
            dropped_rx.await.expect("the wait was dropped");
            server
                .send(
                    json!({ "type": "granted", "req": acquire["req"], "grant": 9, "context": "c" }),
                )
                .await;
            let release = server.receive().await;
            assert_eq!(release, json!({ "type": "release", "grant": 9 }));
        });
        let client = RationClient::connect_at(&path, "/repo/.git".to_owned(), None)
            .await
            .expect("connected");
        let wait = client.acquire(request(&client, "a"));
        tokio::select! {
            _ = wait => panic!("not granted yet"),
            _ = acquired_rx => {}
        }
        _ = dropped_tx.send(());
        server.await.expect("server checks passed");
    }

    #[tokio::test]
    async fn the_connection_closes_once_every_handle_is_gone() {
        let (_dir, path, listener) = socket();
        let server = tokio::spawn(async move {
            let mut server = FakeRationd::accept(&listener, PROTOCOL_VERSION).await;
            let next = server.lines.next_line().await.expect("readable");
            assert_eq!(next, None, "closed without further messages");
        });
        let client = RationClient::connect_at(&path, "/repo/.git".to_owned(), None)
            .await
            .expect("connected");
        drop(client);
        server.await.expect("server checks passed");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn device_numbers_match_stat() {
        let dir = Utf8TempDir::with_prefix("nextest-ration-").expect("temporary directory");
        let output = std::process::Command::new("stat")
            .args(["-c", "%Hd:%Ld"])
            .arg(dir.path())
            .output()
            .expect("stat ran");
        let expected = String::from_utf8(output.stdout).expect("valid UTF-8");
        assert_eq!(device_number(dir.path()).as_deref(), Some(expected.trim()));
        assert_eq!(device_number(&dir.path().join("missing")), None);
    }

    #[test]
    fn copied_trees_belong_to_the_repository_with_the_longest_directory() {
        let repos = r#"{"/copies/a": "/src/a/.git", "/copies/a/vendor/b": "/src/b/.git"}"#;
        let repo = |dir: &str| copied_repository(repos, Utf8Path::new(dir));
        assert_eq!(repo("/copies/a").as_deref(), Some("/src/a/.git"));
        assert_eq!(repo("/copies/a/crate").as_deref(), Some("/src/a/.git"));
        assert_eq!(
            repo("/copies/a/vendor/b/src").as_deref(),
            Some("/src/b/.git")
        );
        assert_eq!(repo("/copies/ab"), None);
        assert_eq!(repo("/elsewhere"), None);
    }

    #[test]
    fn unusable_repository_entries_are_ignored() {
        let dir = Utf8Path::new("/copies/a");
        assert_eq!(copied_repository("", dir), None);
        assert_eq!(copied_repository("/src/a/.git", dir), None);
        assert_eq!(copied_repository(r#"{"/copies/a": ""}"#, dir), None);
        assert_eq!(copied_repository(r#"{"": "/src/a/.git"}"#, dir), None);
    }

    #[test]
    fn messages_use_rationds_wire_format() {
        let key = RationKey {
            repo: "/repo/.git".into(),
            binary: "b".to_owned(),
            test: "t".to_owned(),
        };
        let cost = RationCost {
            cpu: 2.0,
            mem: 1 << 30,
            gpu: 0.5,
            vram: 0,
        };
        let line = encode(&WireRequest::Acquire {
            req: 1,
            key: &key,
            class: "normal",
            claims: &[],
            context: None,
            label: "l",
            default_cost: Some(&cost),
            queued_since_ms: None,
            trace: None,
        })
        .expect("encodable");
        let value: Value = serde_json::from_slice(&line).expect("valid JSON");
        assert_eq!(
            value,
            json!({
                "type": "acquire", "req": 1,
                "key": { "repo": "/repo/.git", "binary": "b", "test": "t" },
                "class": "normal", "label": "l",
                "default_cost": { "cpu": 2.0, "mem": 1_073_741_824_u64, "gpu": 0.5 },
            })
        );
        assert_eq!(line.last(), Some(&b'\n'), "one message per line");

        let unknown: WireResponse =
            serde_json::from_str(r#"{"type":"status","budget":{}}"#).expect("parsed");
        assert!(matches!(unknown, WireResponse::Other), "{unknown:?}");
    }
}
