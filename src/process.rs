//! ADR-028: managed process lifecycle.
//!
//! When a backend declares a `process` block, the gateway owns its inference
//! server (llama-server, Strata, oMLX, ...) as a child process:
//!
//! - **start**: spawn the configured command at startup (`autostart`) or on
//!   demand (fullscreen release); the backend becomes dispatchable once the
//!   monitor's health probes succeed, exactly like an external server.
//! - **stop**: suspend the backend in the scheduler (no new dispatches),
//!   apply the backend's `on_stop` policy to queued work, optionally wait
//!   for in-flight requests to drain, then terminate the child (SIGTERM to
//!   the child's process group on unix, escalation to SIGKILL after
//!   `stop_timeout_secs`; immediate kill on Windows, where graceful
//!   non-console termination does not exist and draining is a scheduler-
//!   level concern).
//! - **crash handling**: unexpected exits restart after a short delay while
//!   `restart_on_crash` is set; a process that keeps dying within
//!   [`FAST_EXIT_WINDOW`] of its spawn trips the crash guard after
//!   [`CRASH_GUARD_LIMIT`] consecutive fast exits and is marked `Failed`
//!   instead of hot-looping a broken model.
//!
//! Health gating stays with the monitor (ADR: the gateway never decides a
//! server is "ready" on the process's behalf — the configured health probe
//! does). The manager only owns the process lifecycle and the scheduler's
//! suspend/resume intent flags.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::config::{GatewayConfig, ProcessConfig, StopPolicy};
use crate::monitor::NodeStates;
use crate::scheduler::{QueuedAction, SchedulerHandle};
use crate::types::BackendId;

/// An exit this soon after spawn counts as a "fast" exit: the model likely
/// failed to load (bad path, OOM, port clash) and restarting immediately
/// would hot-loop.
const FAST_EXIT_WINDOW: Duration = Duration::from_secs(10);
/// Consecutive fast exits that trip the crash guard and mark the backend
/// `Failed` instead of restarting again.
const CRASH_GUARD_LIMIT: u32 = 3;
/// Pause before restarting a crashed process (gives transient issues —
/// a still-shutting-down predecessor, a busy port — a moment to clear).
const RESTART_DELAY: Duration = Duration::from_secs(2);
/// Poll interval while waiting for in-flight requests to drain.
const DRAIN_POLL: Duration = Duration::from_millis(250);
/// Margin added on top of `stop_timeout` when waiting for the supervisor
/// task to confirm termination (SIGKILL escalation + reap).
const REAP_MARGIN: Duration = Duration::from_secs(5);
/// Per-backend drain cap during gateway shutdown: the server's graceful
/// drain already ran, so in-flight work is nearly always done; anything
/// left gets a short, bounded second chance.
const SHUTDOWN_DRAIN_CAP: Duration = Duration::from_secs(5);

/// Lifecycle position of one managed child process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ProcessState {
    /// Not running; a (re)start is possible.
    Stopped,
    /// Spawn requested; the child is being started or probed.
    Starting,
    /// Child is running.
    Running { pid: u32 },
    /// Intentional stop in progress (policy applied, draining, terminating).
    Stopping,
    /// Crash guard tripped: the process kept dying right after spawn and
    /// was not restarted. A later explicit start clears the failure.
    Failed { reason: String },
}

impl ProcessState {
    /// Stable lowercase name for logs and the admin API.
    pub fn name(&self) -> &'static str {
        match self {
            ProcessState::Stopped => "stopped",
            ProcessState::Starting => "starting",
            ProcessState::Running { .. } => "running",
            ProcessState::Stopping => "stopping",
            ProcessState::Failed { .. } => "failed",
        }
    }
}

/// Dashboard/admin view of one managed process. Child environment and
/// arguments are never included (they may carry secrets).
#[derive(Debug, Clone, Serialize)]
pub struct ProcessInfo {
    pub backend: BackendId,
    pub state: ProcessState,
    pub on_stop: StopPolicy,
    pub autostart: bool,
    pub pid: Option<u32>,
}

/// Messages from the manager to a running supervisor task.
enum Control {
    /// Terminate the child now (drain already happened manager-side);
    /// `done` fires once the child is reaped.
    Stop(oneshot::Sender<()>),
}

struct Entry {
    cfg: ProcessConfig,
    enabled: bool,
    state: ProcessState,
    /// Set by [`ProcessManager::stop_backend`] before the control channel
    /// exists yet (start raced a stop): the supervisor terminates the child
    /// right after spawn instead of running it.
    stop_requested: bool,
    control: Option<mpsc::UnboundedSender<Control>>,
}

/// Shared state reachable from spawned supervisor tasks.
struct Shared {
    entries: Mutex<HashMap<BackendId, Entry>>,
    states: NodeStates,
    scheduler: SchedulerHandle,
    shutdown: CancellationToken,
}

/// Owns the lifecycle of every backend that declared a `process` block.
pub struct ProcessManager {
    shared: Arc<Shared>,
    /// Set by [`ProcessManager::shutdown_all`]: no process is started
    /// afterwards. A fullscreen-watchdog Resume racing the gateway
    /// shutdown must not resurrect children that are on their way out.
    frozen: AtomicBool,
}

impl ProcessManager {
    /// Build the manager from the validated config. Only backends with a
    /// `process` block are managed; all others are untouched.
    pub fn new(
        config: &GatewayConfig,
        states: NodeStates,
        scheduler: SchedulerHandle,
        shutdown: CancellationToken,
    ) -> Arc<Self> {
        let mut entries = HashMap::new();
        for backend in &config.backends {
            if let Some(cfg) = &backend.process {
                entries.insert(
                    backend.id.clone(),
                    Entry {
                        cfg: cfg.clone(),
                        enabled: backend.enabled,
                        state: ProcessState::Stopped,
                        stop_requested: false,
                        control: None,
                    },
                );
            }
        }
        Arc::new(Self {
            shared: Arc::new(Shared {
                entries: Mutex::new(entries),
                states,
                scheduler,
                shutdown,
            }),
            frozen: AtomicBool::new(false),
        })
    }

    /// Start every managed backend that is enabled and declared
    /// `autostart: true`. Idempotent; safe to call once at boot.
    pub async fn autostart(&self) {
        let ids: Vec<BackendId> = {
            let entries = self.shared.entries.lock().await;
            entries
                .iter()
                .filter(|(_, e)| e.enabled && e.cfg.autostart)
                .map(|(id, _)| id.clone())
                .collect()
        };
        for id in ids {
            self.start_backend(&id).await;
        }
    }

    /// Start one managed backend (spawns the supervisor if needed).
    /// Idempotent: a backend that is already starting/running is left
    /// alone. Unknown or unmanaged ids are ignored with a warning.
    /// No-op once the manager is frozen (gateway shutdown in progress).
    pub async fn start_backend(&self, id: &str) {
        if self.frozen.load(Ordering::Acquire) {
            return;
        }
        // Claim the start under the lock: only Stopped/Failed may transition
        // to Starting, which makes concurrent starts and stop/start races
        // safe without holding the lock across spawns.
        {
            let mut entries = self.shared.entries.lock().await;
            let Some(entry) = entries.get_mut(id) else {
                warn!(backend = id, "start requested for unmanaged backend");
                return;
            };
            match entry.state {
                ProcessState::Stopped | ProcessState::Failed { .. } => {
                    entry.state = ProcessState::Starting;
                    entry.stop_requested = false;
                }
                _ => return, // Starting/Running/Stopping: nothing to do.
            }
        }
        self.spawn_supervisor(id.to_string());
    }

    /// Stop one managed backend, applying its `on_stop` policy:
    /// suspend in the scheduler, fail/reroute queued work per policy, wait
    /// for in-flight requests (bounded by `drain_timeout_secs` unless the
    /// policy is `drop`), then terminate the child.
    ///
    /// Idempotent and safe to call concurrently: a second caller observes
    /// the stop in progress and waits for it to settle. Unknown ids are
    /// ignored with a warning.
    pub async fn stop_backend(&self, id: &str) {
        self.stop_backend_with_cap(id, None).await;
    }

    /// Stop every managed backend (fullscreen pause, gateway shutdown).
    /// Backends run in parallel so one slow drain does not serialize the
    /// rest. Disabled backends are skipped (their process was never ours
    /// to run).
    pub async fn stop_all(&self) {
        let ids: Vec<BackendId> = {
            let entries = self.shared.entries.lock().await;
            entries
                .iter()
                .filter(|(_, e)| e.enabled)
                .map(|(id, _)| id.clone())
                .collect()
        };
        let mut handles = Vec::with_capacity(ids.len());
        for id in ids {
            let shared = Arc::clone(&self.shared);
            handles.push(tokio::spawn(async move {
                stop_inner(&shared, &id, None).await;
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    }

    /// Start every managed, enabled backend (fullscreen release). Failed
    /// backends are retried: an explicit resume is operator intent, and
    /// the crash guard only exists to stop unattended hot-looping.
    pub async fn start_all(&self) {
        let ids: Vec<BackendId> = {
            let entries = self.shared.entries.lock().await;
            entries
                .iter()
                .filter(|(_, e)| e.enabled)
                .map(|(id, _)| id.clone())
                .collect()
        };
        for id in ids {
            self.start_backend(&id).await;
        }
    }

    /// Stop everything during gateway shutdown. In-flight requests already
    /// had the server's graceful drain; the per-backend drain cap is short
    /// ([`SHUTDOWN_DRAIN_CAP`]) so shutdown stays bounded.
    pub async fn shutdown_all(&self) {
        // Freeze first: a concurrent watchdog Resume must not start
        // processes while shutdown is stopping them.
        self.frozen.store(true, Ordering::Release);
        let ids: Vec<BackendId> = {
            let entries = self.shared.entries.lock().await;
            entries
                .iter()
                .filter(|(_, e)| e.enabled)
                .map(|(id, _)| id.clone())
                .collect()
        };
        let mut handles = Vec::with_capacity(ids.len());
        for id in ids {
            let shared = Arc::clone(&self.shared);
            handles.push(tokio::spawn(async move {
                stop_inner(&shared, &id, Some(SHUTDOWN_DRAIN_CAP)).await;
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    }

    /// Snapshot of every managed process for the admin API/dashboard.
    /// Sorted by backend id; never contains child env or args.
    pub async fn status(&self) -> Vec<ProcessInfo> {
        let entries = self.shared.entries.lock().await;
        let mut out: Vec<ProcessInfo> = entries
            .iter()
            .map(|(id, e)| ProcessInfo {
                backend: id.clone(),
                pid: match &e.state {
                    ProcessState::Running { pid } => Some(*pid),
                    _ => None,
                },
                state: e.state.clone(),
                on_stop: e.cfg.on_stop,
                autostart: e.cfg.autostart,
            })
            .collect();
        out.sort_by(|a, b| a.backend.cmp(&b.backend));
        out
    }

    fn spawn_supervisor(&self, id: BackendId) {
        let shared = Arc::clone(&self.shared);
        tokio::spawn(async move { supervise(&shared, id).await });
    }

    async fn stop_backend_with_cap(&self, id: &str, drain_cap: Option<Duration>) {
        let shared = Arc::clone(&self.shared);
        stop_inner(&shared, id, drain_cap).await;
    }
}

/// The stop sequence, shared by the direct and the fan-out paths.
async fn stop_inner(shared: &Arc<Shared>, id: &str, drain_cap: Option<Duration>) {
    // Claim the stop: only a live backend transitions to Stopping. A
    // concurrent stop is observed by waiting for it to settle below.
    let (cfg, control, already_stopping) = {
        let mut entries = shared.entries.lock().await;
        let Some(entry) = entries.get_mut(id) else {
            warn!(backend = id, "stop requested for unmanaged backend");
            return;
        };
        match entry.state {
            ProcessState::Running { .. } | ProcessState::Starting => {
                entry.state = ProcessState::Stopping;
                entry.stop_requested = true;
                (entry.cfg.clone(), entry.control.clone(), false)
            }
            ProcessState::Stopping => (entry.cfg.clone(), entry.control.clone(), true),
            // Stopped/Failed: nothing runs; just make sure the suspend
            // intent is lifted so a later start is not blocked by a stale
            // flag from an earlier stop.
            ProcessState::Stopped | ProcessState::Failed { .. } => {
                entry.state = ProcessState::Stopped;
                return;
            }
        }
    };

    if already_stopping {
        // Wait for the in-flight stop to finish (bounded well past the
        // worst-case drain + terminate so we never return early).
        let deadline = Instant::now() + cfg.drain_timeout + cfg.stop_timeout + REAP_MARGIN;
        while Instant::now() < deadline {
            let settled = {
                let entries = shared.entries.lock().await;
                entries
                    .get(id)
                    .map(|e| e.state != ProcessState::Stopping)
                    .unwrap_or(true)
            };
            if settled {
                return;
            }
            tokio::time::sleep(DRAIN_POLL).await;
        }
        return;
    }

    // 1. Suspend in the scheduler: no new dispatches; queued work is
    //    handled per the backend's policy.
    let action = match cfg.on_stop {
        StopPolicy::Drain => QueuedAction::Keep,
        StopPolicy::Redirect => QueuedAction::FailUnroutable,
        StopPolicy::Drop => QueuedAction::FailAll,
    };
    let report = shared.scheduler.suspend_backend(id, action).await;
    info!(
        backend = id,
        policy = ?cfg.on_stop,
        in_flight = report.in_flight,
        queued_failed = report.queued_failed,
        "managed backend suspended"
    );

    // 2. Let in-flight requests finish (drain/redirect). ADR-009: committed
    //    streams are never moved, so this wait is the only graceful path
    //    for them; `drop` kills immediately instead.
    if !matches!(cfg.on_stop, StopPolicy::Drop) {
        let cap = drain_cap.unwrap_or(cfg.drain_timeout);
        let deadline = Instant::now() + cap;
        loop {
            let snap = shared.scheduler.snapshot().await;
            let busy = snap.active_requests.iter().any(|a| a.backend == id);
            if !busy {
                break;
            }
            if Instant::now() >= deadline {
                warn!(
                    backend = id,
                    "drain timeout reached; stopping with in-flight requests"
                );
                break;
            }
            tokio::time::sleep(DRAIN_POLL).await;
        }
    }

    // 3. Terminate the child through its supervisor. When the control
    //    channel does not exist yet (stop raced a start), the supervisor
    //    sees `stop_requested` right after spawn and terminates itself;
    //    waiting for the state to leave Stopping covers both paths.
    if let Some(tx) = &control {
        let (done, done_rx) = oneshot::channel();
        if tx.send(Control::Stop(done)).is_err() {
            // Supervisor already gone; fall through to the state wait.
        } else {
            let _ = tokio::time::timeout(cfg.stop_timeout + REAP_MARGIN, done_rx).await;
        }
    }
    let deadline = Instant::now() + cfg.stop_timeout + REAP_MARGIN;
    while Instant::now() < deadline {
        let settled = {
            let entries = shared.entries.lock().await;
            entries
                .get(id)
                .map(|e| e.state != ProcessState::Stopping)
                .unwrap_or(true)
        };
        if settled {
            return;
        }
        tokio::time::sleep(DRAIN_POLL).await;
    }
    warn!(backend = id, "supervisor did not settle in time");
}

/// One backend's supervisor: spawn, supervise, restart (or give up), and
/// carry out termination requests. Lives for the whole time the backend is
/// supposed to be managed (stopped included — it exits when the state is
/// Stopped/Failed and no start is pending).
async fn supervise(shared: &Arc<Shared>, id: BackendId) {
    let cfg = {
        let entries = shared.entries.lock().await;
        match entries.get(&id) {
            Some(e) => e.cfg.clone(),
            None => return,
        }
    };
    let mut fast_exits: u32 = 0;

    loop {
        // Exit conditions checked before every spawn and between restarts.
        if shared.shutdown.is_cancelled() || is_stopping(shared, &id).await {
            set_state(shared, &id, ProcessState::Stopped).await;
            return;
        }

        let outcome = run_child(shared, &id, &cfg).await;
        match outcome {
            ChildOutcome::Terminated => {
                // stop_backend or shutdown killed the child; the state is
                // already Stopped (or will be set by the stopper).
                set_state(shared, &id, ProcessState::Stopped).await;
                return;
            }
            ChildOutcome::SpawnFailed(reason) => {
                // A command that cannot even spawn (missing binary, bad
                // cwd) will not fix itself by retrying: surface it.
                warn!(backend = %id, %reason, "managed process failed to spawn");
                set_state(
                    shared,
                    &id,
                    ProcessState::Failed {
                        reason: format!("spawn failed: {reason}"),
                    },
                )
                .await;
                return;
            }
            ChildOutcome::Exited { fast, code } => {
                fast_exits = if fast { fast_exits + 1 } else { 0 };
                warn!(
                    backend = %id,
                    ?code,
                    fast_exits,
                    "managed process exited"
                );
                if !cfg.restart_on_crash || fast_exits >= CRASH_GUARD_LIMIT {
                    set_state(
                        shared,
                        &id,
                        ProcessState::Failed {
                            reason: format!("exited ({code}) after {fast_exits} fast start(s)"),
                        },
                    )
                    .await;
                    return;
                }
                // Backoff before the next attempt; a stop or shutdown
                // during the pause ends the supervision cleanly.
                tokio::select! {
                    _ = shared.shutdown.cancelled() => {
                        set_state(shared, &id, ProcessState::Stopped).await;
                        return;
                    }
                    _ = tokio::time::sleep(RESTART_DELAY) => {}
                }
                if is_stopping(shared, &id).await {
                    set_state(shared, &id, ProcessState::Stopped).await;
                    return;
                }
            }
        }
    }
}

enum ChildOutcome {
    /// Child was terminated on purpose (stop request or shutdown).
    Terminated,
    /// The command could not be spawned at all.
    SpawnFailed(String),
    /// Child exited on its own. `fast` marks an exit within
    /// [`FAST_EXIT_WINDOW`] of the spawn.
    Exited { fast: bool, code: String },
}

/// Spawn one child and watch it until it exits or a stop arrives.
async fn run_child(shared: &Arc<Shared>, id: &str, cfg: &ProcessConfig) -> ChildOutcome {
    let mut cmd = Command::new(&cfg.command);
    cmd.args(&cfg.args)
        .envs(&cfg.env)
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        // Safety net: if the supervisor task is aborted or panics, the
        // child does not outlive the gateway.
        .kill_on_drop(true);
    if let Some(cwd) = &cfg.cwd {
        cmd.current_dir(cwd);
    }
    // Unix: run in a fresh process group so termination signals reach the
    // whole tree (wrapper scripts, launcher shells), not just the direct
    // child. Windows has no equivalent here; `kill` terminates the direct
    // child only (documented limitation).
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => return ChildOutcome::SpawnFailed(e.to_string()),
    };
    let pid = child.id();
    let spawned_at = Instant::now();

    // Race check: a stop that arrived while we were spawning. If the entry
    // is already Stopping, terminate immediately instead of running.
    if is_stopping(shared, id).await {
        terminate(&mut child, pid, cfg).await;
        return ChildOutcome::Terminated;
    }

    // Register the control channel and flip to Running under one lock so
    // stop_backend can always find (or race) the channel deterministically.
    let (tx, mut rx) = mpsc::unbounded_channel::<Control>();
    {
        let mut entries = shared.entries.lock().await;
        if let Some(entry) = entries.get_mut(id) {
            if entry.state == ProcessState::Stopping {
                drop(entries);
                terminate(&mut child, pid, cfg).await;
                return ChildOutcome::Terminated;
            }
            entry.control = Some(tx);
            entry.state = ProcessState::Running {
                pid: pid.unwrap_or(0),
            };
        }
    }

    // The process is coming back: lift the suspend intent and clear probe
    // backoff so the monitor rediscovers it at the base interval instead
    // of waiting out a failure backoff.
    shared.states.set_suspended(id, false).await;
    shared.states.reset_backoff(id).await;
    info!(backend = %id, pid, "managed process started");

    // Poll for exit while serving stop requests. try_wait (instead of a
    // single wait() future) keeps the child accessible in the stop branch.
    let mut ticker = tokio::time::interval(Duration::from_millis(100));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                match child.try_wait() {
                    Ok(Some(status)) => {
                        clear_control(shared, id).await;
                        let fast = spawned_at.elapsed() < FAST_EXIT_WINDOW;
                        return ChildOutcome::Exited {
                            fast,
                            code: code_of(&status),
                        };
                    }
                    Ok(None) => {}
                    Err(e) => {
                        clear_control(shared, id).await;
                        let fast = spawned_at.elapsed() < FAST_EXIT_WINDOW;
                        return ChildOutcome::Exited {
                            fast,
                            code: format!("wait error: {e}"),
                        };
                    }
                }
            }
            ctrl = rx.recv() => {
                match ctrl {
                    Some(Control::Stop(done)) => {
                        terminate(&mut child, pid, cfg).await;
                        clear_control(shared, id).await;
                        let _ = done.send(());
                        return ChildOutcome::Terminated;
                    }
                    // Control sender dropped unexpectedly: treat the run
                    // as ended by intent (the manager is gone or resetting).
                    None => {
                        clear_control(shared, id).await;
                        return ChildOutcome::Terminated;
                    }
                }
            }
            _ = shared.shutdown.cancelled() => {
                terminate(&mut child, pid, cfg).await;
                clear_control(shared, id).await;
                return ChildOutcome::Terminated;
            }
        }
    }
}

/// Terminate the child: SIGTERM to its process group on unix with SIGKILL
/// escalation after `stop_timeout`; immediate kill elsewhere.
// On non-unix the pid/policy arguments are unused (no process groups, no
// signal escalation) - the allow keeps both call sites symmetric.
#[cfg_attr(not(unix), allow(unused_variables))]
async fn terminate(child: &mut Child, pid: Option<u32>, cfg: &ProcessConfig) {
    #[cfg(unix)]
    {
        if let Some(pid) = pid {
            // SAFETY: `pid` is the process group leader of our own child
            // (spawned with process_group(0)) and has not been reaped yet,
            // so the id cannot have been recycled. killpg errors (ESRCH if
            // the child already exited) are harmless here.
            unsafe { libc::killpg(pid as libc::pid_t, libc::SIGTERM) };
        }
        if tokio::time::timeout(cfg.stop_timeout, child.wait())
            .await
            .is_err()
        {
            warn!("managed process did not exit after SIGTERM; escalating to SIGKILL");
            if let Some(pid) = pid {
                // SAFETY: same reasoning as the SIGTERM above; the child
                // is still unreaped because its wait() is pending.
                unsafe { libc::killpg(pid as libc::pid_t, libc::SIGKILL) };
            }
            let _ = tokio::time::timeout(REAP_MARGIN, child.wait()).await;
        }
    }
    #[cfg(not(unix))]
    {
        // Windows: no graceful termination signal exists for non-console
        // children; the drain wait (scheduler-level) already gave in-flight
        // requests their bounded chance.
        let _ = child.kill().await;
        let _ = tokio::time::timeout(REAP_MARGIN, child.wait()).await;
    }
}

fn code_of(status: &std::process::ExitStatus) -> String {
    if let Some(code) = status.code() {
        code.to_string()
    } else {
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            status
                .signal()
                .map_or_else(|| "unknown".to_string(), |sig| format!("signal {sig}"))
        }
        #[cfg(not(unix))]
        {
            "terminated".to_string()
        }
    }
}

async fn is_stopping(shared: &Arc<Shared>, id: &str) -> bool {
    let entries = shared.entries.lock().await;
    entries
        .get(id)
        .map(|e| e.state == ProcessState::Stopping || e.stop_requested)
        .unwrap_or(true)
}

async fn set_state(shared: &Arc<Shared>, id: &str, state: ProcessState) {
    let terminal = matches!(state, ProcessState::Stopped | ProcessState::Failed { .. });
    let mut entries = shared.entries.lock().await;
    if let Some(entry) = entries.get_mut(id) {
        // A stop claim always wins over supervisor-side state writes: if
        // the manager already moved the entry to Stopping, do not clobber
        // it back to Running/Starting. Stopped/Failed are terminal outcomes
        // the stopper waits for (a crash racing a stop must still surface).
        if entry.state == ProcessState::Stopping
            && !matches!(
                state,
                ProcessState::Stopping | ProcessState::Stopped | ProcessState::Failed { .. }
            )
        {
            return;
        }
        entry.state = state;
        if terminal {
            entry.control = None;
            entry.stop_requested = false;
        }
    }
}

async fn clear_control(shared: &Arc<Shared>, id: &str) {
    let mut entries = shared.entries.lock().await;
    if let Some(entry) = entries.get_mut(id) {
        entry.control = None;
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RawConfig;
    use crate::scheduler;
    // Only the unix-gated drain test below uses these.
    #[cfg(unix)]
    use crate::types::{QueuedRequest, SubmitEvent};
    #[cfg(unix)]
    use std::sync::Arc as StdArc;

    /// Build a manager + scheduler + states from a YAML config string.
    async fn harness(
        y: &str,
    ) -> (
        Arc<ProcessManager>,
        NodeStates,
        SchedulerHandle,
        CancellationToken,
        tokio::task::JoinHandle<()>,
    ) {
        let raw: RawConfig = serde_yaml_ng::from_str(y).expect("test yaml must parse");
        let cfg = Arc::new(raw.validate().expect("test config must validate"));
        let shutdown = CancellationToken::new();
        let ids: Vec<String> = cfg.backends.iter().map(|b| b.id.clone()).collect();
        let states = NodeStates::new(&ids);
        let (sched, join) = scheduler::spawn(
            cfg.clone(),
            states.clone(),
            None,
            shutdown.clone(),
            Duration::from_millis(100),
        );
        let pm = ProcessManager::new(&cfg, states.clone(), sched.clone(), shutdown.clone());
        (pm, states, sched, shutdown, join)
    }

    /// Poll `pm.status()` until the backend reaches `want` (or timeout).
    async fn wait_state(pm: &ProcessManager, id: &str, want: &str, tries: u32) -> ProcessState {
        for _ in 0..tries {
            for info in pm.status().await {
                if info.backend == id && info.state.name() == want {
                    return info.state;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("backend {id} did not reach state {want}");
    }

    fn sleep_yaml(cmd_extra: &str) -> String {
        format!(
            r#"
backends:
  - id: b1
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
    process:
      command: "/bin/sh"
      args: ["-c", "sleep 30"]
{cmd_extra}
profiles:
  - id: p1
    strategy: quality
    targets: [b1]
"#
        )
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn lifecycle_start_stop_start() {
        let (pm, states, _sched, shutdown, join) =
            harness(&sleep_yaml("      on_stop: drain")).await;
        pm.autostart().await;
        let st = wait_state(&pm, "b1", "running", 100).await;
        assert!(matches!(st, ProcessState::Running { pid } if pid > 0));
        // A running managed backend is not suspended.
        assert!(!states.is_suspended("b1").await);

        pm.stop_backend("b1").await;
        wait_state(&pm, "b1", "stopped", 100).await;
        assert!(
            states.is_suspended("b1").await,
            "stop must suspend the backend"
        );

        pm.start_backend("b1").await;
        wait_state(&pm, "b1", "running", 100).await;
        assert!(
            !states.is_suspended("b1").await,
            "start must lift the suspension"
        );

        pm.shutdown_all().await;
        wait_state(&pm, "b1", "stopped", 100).await;
        shutdown.cancel();
        join.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn drop_policy_stops_and_suspends() {
        let (pm, states, _sched, shutdown, join) =
            harness(&sleep_yaml("      on_stop: drop")).await;
        pm.autostart().await;
        wait_state(&pm, "b1", "running", 100).await;
        pm.stop_backend("b1").await;
        wait_state(&pm, "b1", "stopped", 100).await;
        assert!(states.is_suspended("b1").await);
        shutdown.cancel();
        join.abort();
    }

    #[tokio::test]
    async fn crash_without_restart_marks_failed() {
        #[cfg(unix)]
        let y = r#"
backends:
  - id: b1
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
    process:
      command: "/bin/sh"
      args: ["-c", "exit 3"]
      restart_on_crash: false
profiles:
  - id: p1
    strategy: quality
    targets: [b1]
"#;
        #[cfg(windows)]
        let y = r#"
backends:
  - id: b1
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
    process:
      command: "cmd"
      args: ["/C", "exit", "3"]
      restart_on_crash: false
profiles:
  - id: p1
    strategy: quality
    targets: [b1]
"#;
        let (pm, _states, _sched, shutdown, join) = harness(y).await;
        pm.autostart().await;
        let st = wait_state(&pm, "b1", "failed", 100).await;
        assert!(
            matches!(&st, ProcessState::Failed { reason } if reason.contains("exited")),
            "unexpected failure state: {st:?}"
        );
        shutdown.cancel();
        join.abort();
    }

    #[tokio::test]
    async fn spawn_failure_marks_failed() {
        let y = r#"
backends:
  - id: b1
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
    process:
      command: "definitely-not-a-real-binary-xyz"
profiles:
  - id: p1
    strategy: quality
    targets: [b1]
"#;
        let (pm, _states, _sched, shutdown, join) = harness(y).await;
        pm.autostart().await;
        let st = wait_state(&pm, "b1", "failed", 100).await;
        assert!(
            matches!(&st, ProcessState::Failed { reason } if reason.contains("spawn failed")),
            "unexpected failure state: {st:?}"
        );
        shutdown.cancel();
        join.abort();
    }

    /// The crash guard: a process that dies within FAST_EXIT_WINDOW of its
    /// spawn is retried at most CRASH_GUARD_LIMIT times, then marked Failed.
    #[cfg(unix)]
    #[tokio::test]
    async fn fast_exit_guard_trips() {
        let y = r#"
backends:
  - id: b1
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
    process:
      command: "/bin/sh"
      args: ["-c", "exit 1"]
      restart_on_crash: true
profiles:
  - id: p1
    strategy: quality
    targets: [b1]
"#;
        let (pm, _states, _sched, shutdown, join) = harness(y).await;
        pm.autostart().await;
        // 3 fast exits with a 2s restart delay between them: allow ~8s.
        let st = wait_state(&pm, "b1", "failed", 160).await;
        assert!(
            matches!(&st, ProcessState::Failed { reason } if reason.contains("fast")),
            "{st:?}"
        );
        shutdown.cancel();
        join.abort();
    }

    /// Drain policy: stopping waits (bounded by drain_timeout_secs) for
    /// in-flight requests instead of killing them instantly.
    #[cfg(unix)]
    #[tokio::test]
    async fn drain_waits_for_inflight_bounded() {
        let y = r#"
backends:
  - id: b1
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
    process:
      command: "/bin/sh"
      args: ["-c", "sleep 30"]
      drain_timeout_secs: 1
      on_stop: drain
profiles:
  - id: p1
    strategy: quality
    targets: [b1]
"#;
        let (pm, states, sched, shutdown, join) = harness(y).await;
        pm.autostart().await;
        wait_state(&pm, "b1", "running", 100).await;
        states
            .force_health("b1", crate::monitor::NodeHealth::Healthy)
            .await;

        // One in-flight request that never completes on its own.
        let now = std::time::Instant::now();
        let req = Box::new(QueuedRequest {
            id: 1,
            profile: "p1".into(),
            session: None,
            submitted_at: now,
            deadline: now + Duration::from_secs(60),
            stream: false,
            body: StdArc::new(serde_json::json!({})),
            priority: 0,
            avoid: Vec::new(),
            requires_vision: false,
            reply: None,
        });
        let mut rx = sched.submit(req);
        let accepted = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("submit event timed out")
            .expect("channel closed");
        match accepted {
            SubmitEvent::AcceptedAssigned { backend } if backend == "b1" => {}
            other => panic!("expected assignment to b1, got {other:?}"),
        }

        let started = Instant::now();
        pm.stop_backend("b1").await;
        let elapsed = started.elapsed();
        wait_state(&pm, "b1", "stopped", 100).await;
        assert!(
            elapsed >= Duration::from_millis(900),
            "drain must wait for the in-flight bound (drain_timeout_secs: 1), took {elapsed:?}"
        );
        shutdown.cancel();
        join.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_all_stops_everything() {
        let y = r#"
backends:
  - id: b1
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
    process:
      command: "/bin/sh"
      args: ["-c", "sleep 30"]
  - id: b2
    endpoint: "http://127.0.0.1:9002"
    quality_rank: 1
    process:
      command: "/bin/sh"
      args: ["-c", "sleep 30"]
profiles:
  - id: p1
    strategy: quality
    targets: [b1, b2]
"#;
        let (pm, _states, _sched, shutdown, join) = harness(y).await;
        pm.autostart().await;
        wait_state(&pm, "b1", "running", 100).await;
        wait_state(&pm, "b2", "running", 100).await;
        pm.shutdown_all().await;
        wait_state(&pm, "b1", "stopped", 100).await;
        wait_state(&pm, "b2", "stopped", 100).await;
        shutdown.cancel();
        join.abort();
    }

    #[tokio::test]
    async fn unmanaged_backend_is_ignored() {
        let y = r#"
backends:
  - id: external
    endpoint: "http://127.0.0.1:9001"
    quality_rank: 0
profiles:
  - id: p1
    strategy: quality
    targets: [external]
"#;
        let (pm, _states, _sched, shutdown, join) = harness(y).await;
        assert!(pm.status().await.is_empty());
        // Neither start nor stop panics or affects anything.
        pm.start_backend("external").await;
        pm.stop_backend("external").await;
        pm.start_all().await;
        pm.stop_all().await;
        assert!(pm.status().await.is_empty());
        shutdown.cancel();
        join.abort();
    }
}
