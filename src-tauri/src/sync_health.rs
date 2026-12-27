//! Progress-stall watchdog for the push pipeline.
//!
//! ## Why this exists
//!
//! Incident 2026-06-13: the daemon ran for 14h+ with `nexus-vault-sync.service`
//! reporting "Active (running)" while the push pipeline was silent. Only the
//! tauri auto-updater task kept logging activity (a 5-minute heartbeat loop
//! living in its own spawned task -- see [`crate::spawn_updater_check`]). The
//! push_client's `run_loop` had gone quiet but the OS process was still alive,
//! so liveness checks (PID present, parent service `Active`) reported healthy.
//! 80+ local edits sat unpushed.
//!
//! The empirically-binding lesson (operation-fix R1..R4):
//!
//! 1. **Liveness != progress.** A live process is not a healthy daemon.
//! 2. **Detection MUST gate on PROGRESS.** "Pending diffs but no push attempts
//!    in N minutes" is the only signal that catches a hung push task while
//!    the rest of the runtime (updater, tray, SSE reconnect backoff) keeps
//!    ticking.
//! 3. **Recovery MUST be automatic AND visible.** A silent log line did not
//!    save the user; a process restart + OS notification will.
//! 4. **Defense in depth against task death.** `tauri::async_runtime::spawn`
//!    is `tokio::spawn` -- a panic inside the spawned future is captured in
//!    the JoinHandle and never observed (we don't await it). The progress
//!    watchdog catches this class of failure indirectly: if the task is
//!    dead, no progress markers get stamped, and the threshold fires.
//!
//! ## Wire-up (one Arc per daemon)
//!
//! `SyncHealth::new()` returns an Arc. Pass the same Arc to:
//! * the `PushClient` (`with_health(...)`) so it stamps progress markers on
//!   every drain that processed at least one event;
//! * [`spawn_progress_stall_watchdog`] which polls every 60s and triggers
//!   the recovery path when the threshold elapses with `pending > 0`.
//!
//! ## Recovery
//!
//! On a fired stall the watchdog:
//! 1. Logs at ERROR with the stall window + pending count.
//! 2. Emits the `sync_stalled` Tauri event (wizard surfaces it).
//! 3. Calls `notify_user(...)` so the OS-native notification fires.
//! 4. Calls `app.restart()` to bring up a fresh process with healthy tasks.
//!
//! The restart is the same primitive the staged-update path uses
//! ([`crate::should_restart_now`] -> `app.restart()`), so the recovery
//! mechanism is already battle-tested for tray-resident daemons.
//!
//! ## Tunables (env)
//!
//! * `VAULT_SYNC_STALL_THRESHOLD_SECS` -- pending-with-no-progress window
//!   before a stall fires. Default 900 (15 min).
//! * `VAULT_SYNC_DISABLE_STALL_WATCHDOG` -- set to any non-empty value to
//!   suppress the recovery action (the watchdog still logs at WARN).
//!
//! Both env vars share the same reader trait as [`crate::reconciliation`]
//! so tests do not touch process env.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::reconciliation::EnvReader;

/// Default threshold: pending-with-no-progress window before a stall fires.
/// 15 minutes. Long enough to avoid false positives on a busy host doing one
/// very large push; short enough that the 2026-06-13 14-hour incident would
/// have been caught inside the first quarter-hour.
pub const DEFAULT_STALL_THRESHOLD_SECS: u64 = 900;

/// Env var: override the stall threshold (seconds).
pub const ENV_STALL_THRESHOLD: &str = "VAULT_SYNC_STALL_THRESHOLD_SECS";

/// Env var: when set (non-empty), the watchdog logs at WARN but does NOT
/// restart. Logs and notifications still fire -- opt out of the irreversible
/// restart only.
pub const ENV_DISABLE_RECOVERY: &str = "VAULT_SYNC_DISABLE_STALL_WATCHDOG";

/// Shared progress-tracking state. The push pipeline stamps it on drain;
/// the watchdog reads it on every tick. Cheap clones (Arc).
pub struct SyncHealth {
    /// Monotonic seconds since process start, last time `mark_progress`
    /// was called. We store the offset against `start` rather than the
    /// `Instant` itself so the atomic stays lock-free.
    last_progress_secs: AtomicU64,
    /// D7 (S511, TKT-2dc9a17e): monotonic seconds since process start, last time
    /// the FILE WATCHER loop iterated (`mark_watcher_alive`). A live OS process
    /// with a DEAD/stuck watcher loop accepts no local edits but reports healthy
    /// to a pending-only watchdog: this heartbeat makes a stale watcher visible.
    /// Initialized to a sentinel meaning "watcher not yet started" so a host
    /// before its first watch loop is NOT flagged stale.
    last_watcher_alive_secs: AtomicU64,
    /// D7: set true when the file_watcher's storm circuit-breaker trips. The
    /// watchdog auto-recovers (restart) on this REGARDLESS of pending count,
    /// because a fenced watcher will never drain on its own (the old behavior
    /// logged "restart the daemon" and nothing did).
    watcher_fenced: AtomicBool,
    /// True once `mark_watcher_alive` has ever been called, so the watchdog's
    /// staleness check does not fire during the pre-watch startup window.
    watcher_started: AtomicBool,
    /// RC-1 client half (TKT-a38b7c26): WALL-CLOCK unix seconds of the last
    /// time an upstream sync actually landed (a push the server Accepted or
    /// Merged). Unlike the monotonic `last_progress_secs` above (which drives
    /// the stall watchdog and also stamps on idle catch-up), this is a real
    /// timestamp the subscriber-registry heartbeat reports as `last_sync` so
    /// the server row reflects genuine sync activity, never process-relative
    /// seconds. `0` = no sync has landed since this process started (the
    /// heartbeat then omits `last_sync` rather than reporting a fake time).
    last_sync_epoch: AtomicI64,
    start: Instant,
}

impl SyncHealth {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            // Initialize as "just made progress" -- startup is not a stall.
            last_progress_secs: AtomicU64::new(0),
            last_watcher_alive_secs: AtomicU64::new(0),
            watcher_fenced: AtomicBool::new(false),
            watcher_started: AtomicBool::new(false),
            // 0 = "no upstream sync landed yet this process". The heartbeat
            // reports last_sync only once this becomes non-zero.
            last_sync_epoch: AtomicI64::new(0),
            start: Instant::now(),
        })
    }

    /// Stamp "progress just happened" -- called from `PushClient::run_loop`
    /// after every `drain_once` that processed at least one event, AND any
    /// time the pending journal depth drops (drain consumed the backlog).
    /// Cheap: a single relaxed atomic store.
    pub fn mark_progress(&self) {
        let secs = self.start.elapsed().as_secs();
        self.last_progress_secs.store(secs, Ordering::Relaxed);
    }

    /// Seconds elapsed since the last `mark_progress` call. Used by the
    /// watchdog AND exposed for tray telemetry.
    pub fn secs_since_progress(&self) -> u64 {
        let now = self.start.elapsed().as_secs();
        let last = self.last_progress_secs.load(Ordering::Relaxed);
        now.saturating_sub(last)
    }

    /// D7 (S511): stamp "the file_watcher loop is alive" -- called once per
    /// watcher event-loop iteration. Also marks the watcher as started so the
    /// staleness check arms only after the first heartbeat.
    pub fn mark_watcher_alive(&self) {
        let secs = self.start.elapsed().as_secs();
        self.last_watcher_alive_secs.store(secs, Ordering::Relaxed);
        self.watcher_started.store(true, Ordering::Relaxed);
    }

    /// D7 (S511): seconds since the last `mark_watcher_alive`. Returns 0 when
    /// the watcher has not started yet (no heartbeat to be stale against).
    pub fn secs_since_watcher_alive(&self) -> u64 {
        if !self.watcher_started.load(Ordering::Relaxed) {
            return 0;
        }
        let now = self.start.elapsed().as_secs();
        let last = self.last_watcher_alive_secs.load(Ordering::Relaxed);
        now.saturating_sub(last)
    }

    /// D7 (S511): mark the file_watcher storm circuit-breaker as fenced. The
    /// watchdog auto-recovers on this regardless of pending count.
    pub fn set_watcher_fenced(&self) {
        self.watcher_fenced.store(true, Ordering::Relaxed);
    }

    /// D7 (S511): true iff the watcher storm-fence has tripped.
    pub fn is_watcher_fenced(&self) -> bool {
        self.watcher_fenced.load(Ordering::Relaxed)
    }

    /// RC-1 client half (TKT-a38b7c26): stamp the wall-clock time at which an
    /// upstream sync actually landed. `epoch_secs` is unix seconds. Pure
    /// setter (no clock read) so tests can drive it deterministically; the
    /// `mark_synced_now` wrapper supplies the real clock in production.
    pub fn mark_synced_at(&self, epoch_secs: i64) {
        self.last_sync_epoch.store(epoch_secs, Ordering::Relaxed);
    }

    /// RC-1 client half: stamp "an upstream sync just landed" using the real
    /// wall clock. Called from the push drain only when the server actually
    /// Accepted/Merged at least one event this tick (a genuine sync), never on
    /// idle catch-up. A clock reading before UNIX_EPOCH (impossible in
    /// practice) degrades to a no-op rather than storing a negative stamp.
    pub fn mark_synced_now(&self) {
        if let Ok(d) = SystemTime::now().duration_since(UNIX_EPOCH) {
            self.mark_synced_at(d.as_secs() as i64);
        }
    }

    /// RC-1 client half: the wall-clock unix seconds of the last landed
    /// upstream sync, or `None` if none has landed since process start. The
    /// heartbeat reports this as `last_sync`; `None` means the field is
    /// omitted rather than reported as a fabricated time.
    pub fn last_sync_epoch(&self) -> Option<i64> {
        match self.last_sync_epoch.load(Ordering::Relaxed) {
            0 => None,
            e => Some(e),
        }
    }
}

/// Pure decision: should the watchdog declare the push pipeline stalled?
///
/// Inputs:
/// * `pending` -- current `push_journal.len()`. Zero pending = no diffs to
///   push = there can BE no stall (R1 boundary: stall requires pending diffs).
/// * `secs_since_progress` -- output of `SyncHealth::secs_since_progress()`.
/// * `threshold_secs` -- configured stall window.
///
/// Returns `true` iff `pending > 0` AND `secs_since_progress >= threshold_secs`.
/// Extracted as a pub fn so the test suite can exercise the boundary
/// behavior without spawning a tokio task or touching real time.
pub fn is_stalled(pending: usize, secs_since_progress: u64, threshold_secs: u64) -> bool {
    pending > 0 && secs_since_progress >= threshold_secs
}

/// D7 (S511, TKT-2dc9a17e): default watcher-heartbeat staleness window. The
/// watcher loop heartbeats on every event AND we drive a periodic liveness
/// tick, so a watcher that has not stamped in this long is hung/dead. 300s is
/// comfortably above any debounce/inotify latency yet well under the 15-min
/// push-stall window, so a dead watcher surfaces fast.
pub const DEFAULT_WATCHER_STALE_SECS: u64 = 300;

/// D7 (S511): why the watchdog should fire. Distinguishes the push-pipeline
/// stall (pending diffs, no drain) from the watcher-side failures (storm-fence
/// tripped, or the watch loop went silent), which must recover REGARDLESS of
/// pending count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryTrigger {
    /// Push pipeline silent with pending diffs (the 2026-06-13 dormancy class).
    PushStall,
    /// The file_watcher storm circuit-breaker fenced; it will never auto-resume.
    WatcherFenced,
    /// The file_watcher loop heartbeat went stale (hung/dead watch task).
    WatcherStale,
}

/// D7 (S511): pure combined recovery decision. Fires on ANY of:
/// * a push stall (`pending > 0` and no progress within `progress_threshold`), OR
/// * the watcher storm-fence tripped (`watcher_fenced`), OR
/// * the watcher heartbeat stale (`secs_since_watcher_alive >= watcher_threshold`),
///
/// the last two REGARDLESS of pending count (a fenced/dead watcher accepts no
/// local edits, so there may be zero pending and the pending-only check would
/// never fire). Returns the first matching trigger, push-stall first so the
/// existing dormancy semantics are unchanged.
#[allow(clippy::too_many_arguments)]
pub fn recovery_trigger(
    pending: usize,
    secs_since_progress: u64,
    progress_threshold: u64,
    watcher_fenced: bool,
    secs_since_watcher_alive: u64,
    watcher_threshold: u64,
) -> Option<RecoveryTrigger> {
    if is_stalled(pending, secs_since_progress, progress_threshold) {
        return Some(RecoveryTrigger::PushStall);
    }
    if watcher_fenced {
        return Some(RecoveryTrigger::WatcherFenced);
    }
    if secs_since_watcher_alive >= watcher_threshold {
        return Some(RecoveryTrigger::WatcherStale);
    }
    None
}

/// Read the stall threshold from env, falling back to the default. Treats
/// malformed and zero values as "use default" so a misconfigured env var
/// doesn't disable the watchdog by setting it to 0.
pub fn read_threshold(env: &dyn EnvReader) -> Duration {
    let raw = env.get(ENV_STALL_THRESHOLD);
    let secs = raw
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_STALL_THRESHOLD_SECS);
    Duration::from_secs(secs)
}

/// True iff the recovery kill switch is set to ANY non-empty value. Matches
/// the [`crate::reconciliation::is_disabled`] convention.
pub fn is_recovery_disabled(env: &dyn EnvReader) -> bool {
    env.get(ENV_DISABLE_RECOVERY).is_some_and(|v| !v.is_empty())
}

/// Spawn the watchdog task. Polls once per `tick` (default 60s), reads the
/// current journal depth via `pending_fn` (async -- the production wiring is
/// a `tokio::sync::Mutex` lock + `PushJournal::len()`), and on a fired stall
/// calls `on_stall` which is expected to log+notify+restart.
///
/// The watchdog is itself stateless -- all state lives in the `SyncHealth`
/// Arc and the closures passed in. This keeps the spawned future testable
/// in isolation: production wires `pending_fn` to the async journal lock +
/// `len()`, and `on_stall` to the notify+restart closure; tests pass
/// synthetic closures.
///
/// The pending closure is async because the production journal sits behind
/// a `tokio::sync::Mutex`. Calling `blocking_lock()` from a tokio worker
/// (which is what `tauri::async_runtime::spawn` produces) panics -- so we
/// hand the watchdog an async lock path.
pub fn spawn_progress_stall_watchdog<P, Fut, S>(
    health: Arc<SyncHealth>,
    tick: Duration,
    threshold: Duration,
    recovery_disabled: bool,
    mut pending_fn: P,
    mut on_stall: S,
) -> tauri::async_runtime::JoinHandle<crate::supervise::TaskEnd>
where
    P: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = usize> + Send,
    S: FnMut(StallEvent) + Send + 'static,
{
    tauri::async_runtime::spawn(async move {
        tracing::info!(
            tick_secs = tick.as_secs(),
            threshold_secs = threshold.as_secs(),
            recovery_disabled,
            "sync_health: progress-stall watchdog armed"
        );
        let mut ticker = tokio::time::interval(tick);
        // First tick fires immediately -- consume it to avoid a stall trip
        // during the brief startup window before the push pipeline has run
        // its first drain_once.
        ticker.tick().await;
        // D7 (S511): the watcher-staleness window. Read once at arm time; env
        // override shares the threshold reader convention.
        let watcher_threshold = DEFAULT_WATCHER_STALE_SECS;
        loop {
            ticker.tick().await;
            #[cfg(test)]
            crate::faults::point("stall_watchdog");
            let pending = pending_fn().await;
            let elapsed = health.secs_since_progress();
            // D7: combined decision, fires on push-stall OR watcher-fenced OR
            // watcher-heartbeat-stale (the latter two regardless of pending).
            // CS-3 gate C4 / E2: for `WatcherFenced` the recovery callback
            // neither restarts nor notifies (the supervisor owns the fence's
            // one restart or one notice); the watchdog then ends.
            let fenced = health.is_watcher_fenced();
            let watcher_idle = health.secs_since_watcher_alive();
            if let Some(trigger) = recovery_trigger(
                pending,
                elapsed,
                threshold.as_secs(),
                fenced,
                watcher_idle,
                watcher_threshold,
            ) {
                let event = StallEvent {
                    pending,
                    secs_since_progress: elapsed,
                    recovery_will_restart: !recovery_disabled,
                    trigger,
                };
                tracing::error!(
                    pending,
                    secs_since_progress = elapsed,
                    watcher_fenced = fenced,
                    secs_since_watcher_alive = watcher_idle,
                    ?trigger,
                    recovery_disabled,
                    "sync_health: RECOVERY triggered (push stall, watcher fenced, or watcher heartbeat stale)"
                );
                on_stall(event);
                // After a recovery action the process is going down (or
                // we've at least notified the owner). Exit the loop: a
                // restarted process spawns a fresh watchdog; a kill-switched
                // host shouldn't re-fire the same alert every minute.
                return crate::supervise::TaskEnd::Completed;
            }
        }
    })
}

/// What the watchdog hands to the recovery callback. Carries everything
/// the callback needs to log + notify + decide whether to restart.
#[derive(Debug, Clone, Copy)]
pub struct StallEvent {
    pub pending: usize,
    pub secs_since_progress: u64,
    /// `true` when the watchdog has NOT been kill-switched and the recovery
    /// callback is expected to call `app.restart()` after notifying. `false`
    /// means notify + log only (kill-switched host).
    pub recovery_will_restart: bool,
    /// D7 (S511): which signal triggered recovery (push stall vs watcher
    /// fenced vs watcher stale). Lets the recovery callback log a precise cause.
    pub trigger: RecoveryTrigger,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Unit CS-2 (TKT-23091e72): process-wide state-I/O health events.
///
/// `state_io` raises these BEFORE any [`SyncHealth`] instance exists (the
/// bootstrap runs in `.setup()`), so they live in a process-global bounded
/// log rather than on the instance. Each raise also emits one structured
/// log line (`sync_health_event = <name>`) so journald carries it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateHealthEvent {
    /// A holder lost custody of a state dir and is exiting 74 (CS-2 §3.3).
    OwnershipLost { reason: String },
    /// Bootstrap created the leaf state dir this boot (CS-2 §3.2 step 2).
    StateDirCreated { sub: String },
    /// The state dir sits on a filesystem outside the supported set
    /// (observe-only in CS-2, enforced in CS-4; §3.2 step 4).
    StateFsUnsupported { fs_type: String },
    /// A state replace committed but its directory sync failed (§3.4 W5-W7).
    DurableWriteUncertain { file: String },
    /// The configured sync-state leaf is a symlink (TKT-98d5f42d F2).
    StateDirSymlinked { sub: String },
    /// CS-3 §3.1 (AR-1C-005): `config.toml` on disk no longer hashes to the
    /// snapshot this process runs on. Raised once per distinct disk hash;
    /// nothing reloads (restart-not-reload). `disk_sha8` is `"absent"` when
    /// the file is gone.
    ConfigPendingRestart {
        snapshot_sha8: String,
        disk_sha8: String,
    },
    /// CS-3 §3.1: the bytes on disk hash to the snapshot again.
    ConfigPendingRestartCleared { snapshot_sha8: String },
    /// CS-3 §3.5: a supervised task ended (`cause`: panic, returned,
    /// storm_fence).
    TaskEnded { name: String, cause: String },
    /// CS-3 §3.5: a supervised task ended by its kill switch (by design).
    TaskDisabled { name: String },
    /// CS-3 §3.3: a root's pipeline failed at `stage`; V&R refuses the root.
    PipelineFailed { root: usize, stage: String },
    /// CS-3 §3.5 (gate C6): the server rejected this device's token on the
    /// SSE stream; pull and push stopped for `sub` (Terminal, no exit).
    SseAuthFailed { sub: String, status: u16 },
    /// CS-3 §3.5 B1: the boot task stopped before publishing handles.
    BootAborted { stage: String },
    /// CS-3 §3.6 (G-6, DIAGNOSE ONLY): a rootless sub's journal holds lines
    /// nothing will drain. Counts are by action; the file is untouched.
    StrandedJournal {
        sub: String,
        bytes: u64,
        create: usize,
        modify: usize,
        delete: usize,
        unparsed: usize,
    },
    /// TKT-457a5073: the materializer's content-shrink guard fired - a pull
    /// would have overwritten `path` (`local_len` bytes) with a much smaller
    /// server head (`server_len` bytes). The local bytes were preserved at
    /// `preserved` BEFORE the overwrite, then local was aligned to the server.
    /// Raised as an `error!` page carrying the stable marker
    /// `SHRINK GUARD (TKT-457a5073)`.
    ShrinkGuardFired {
        path: String,
        local_len: usize,
        server_len: usize,
        change_seq: u64,
        preserved: String,
    },
    /// TKT-dfbd1580 A04-9.2: the rollout asks this host to observe but no
    /// valid effective filter is held. The text lane is unaffected.
    BlobFilterFailedClosed { sub: String, check: String },
    /// TKT-dfbd1580 A04-9.4: the server's rollout epoch went backwards; every
    /// role is `off` until the operator accepts the epoch.
    RolloutEpochRegressed {
        sub: String,
        last_seen: u64,
        served: u64,
    },
}

impl StateHealthEvent {
    pub fn name(&self) -> &'static str {
        match self {
            StateHealthEvent::OwnershipLost { .. } => "ownership_lost",
            StateHealthEvent::StateDirCreated { .. } => "state_dir_created",
            StateHealthEvent::StateFsUnsupported { .. } => "state_fs_unsupported",
            StateHealthEvent::DurableWriteUncertain { .. } => "durable_write_uncertain",
            StateHealthEvent::StateDirSymlinked { .. } => "state_dir_symlinked",
            StateHealthEvent::ConfigPendingRestart { .. } => "config_pending_restart",
            StateHealthEvent::ConfigPendingRestartCleared { .. } => {
                "config_pending_restart_cleared"
            }
            StateHealthEvent::TaskEnded { .. } => "task_ended",
            StateHealthEvent::TaskDisabled { .. } => "task_disabled",
            StateHealthEvent::PipelineFailed { .. } => "pipeline_failed",
            StateHealthEvent::SseAuthFailed { .. } => "sse_auth_failed",
            StateHealthEvent::BootAborted { .. } => "boot_aborted",
            StateHealthEvent::BlobFilterFailedClosed { .. } => "blob_filter_failed_closed",
            StateHealthEvent::RolloutEpochRegressed { .. } => "rollout_epoch_regressed",
            StateHealthEvent::StrandedJournal { .. } => "stranded_journal",
            StateHealthEvent::ShrinkGuardFired { .. } => "shrink_guard_fired",
        }
    }
}

const STATE_EVENT_CAP: usize = 256;
/// `durable_write_uncertain{file}` is rate-limited to one per file per hour.
const UNCERTAIN_RATE_LIMIT: Duration = Duration::from_secs(3600);

struct StateEvents {
    log: std::collections::VecDeque<StateHealthEvent>,
    last_uncertain: std::collections::HashMap<String, Instant>,
}

fn state_events_store() -> &'static std::sync::Mutex<StateEvents> {
    static S: std::sync::OnceLock<std::sync::Mutex<StateEvents>> = std::sync::OnceLock::new();
    S.get_or_init(|| {
        std::sync::Mutex::new(StateEvents {
            log: std::collections::VecDeque::new(),
            last_uncertain: std::collections::HashMap::new(),
        })
    })
}

/// Raise a CS-2 state health event. Returns `false` when it was suppressed
/// by the `durable_write_uncertain` rate limit.
pub fn raise_state_event(e: StateHealthEvent) -> bool {
    let mut g = state_events_store()
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if let StateHealthEvent::DurableWriteUncertain { file } = &e {
        let now = Instant::now();
        if let Some(prev) = g.last_uncertain.get(file) {
            if now.duration_since(*prev) < UNCERTAIN_RATE_LIMIT {
                return false;
            }
        }
        g.last_uncertain.insert(file.clone(), now);
    }
    match &e {
        StateHealthEvent::OwnershipLost { reason } => {
            tracing::error!(sync_health_event = e.name(), reason = %reason, "sync_health: ownership_lost")
        }
        StateHealthEvent::StateDirCreated { sub } => {
            tracing::warn!(sync_health_event = e.name(), sub = %sub, "sync_health: state_dir_created")
        }
        StateHealthEvent::StateFsUnsupported { fs_type } => {
            tracing::warn!(sync_health_event = e.name(), fs_type = %fs_type, "sync_health: state_fs_unsupported")
        }
        StateHealthEvent::StateDirSymlinked { sub } => {
            tracing::warn!(sync_health_event = e.name(), sub = %sub, "sync_health: state_dir_symlinked")
        }
        StateHealthEvent::DurableWriteUncertain { file } => {
            tracing::warn!(sync_health_event = e.name(), file = %file, "sync_health: durable_write_uncertain")
        }
        StateHealthEvent::ConfigPendingRestart {
            snapshot_sha8,
            disk_sha8,
        } => tracing::warn!(
            sync_health_event = e.name(),
            snapshot_sha8 = %snapshot_sha8,
            disk_sha8 = %disk_sha8,
            "sync_health: config.toml changed on disk; this daemon keeps running on its startup snapshot until a restart (nothing reloads)"
        ),
        StateHealthEvent::ConfigPendingRestartCleared { snapshot_sha8 } => tracing::info!(
            sync_health_event = e.name(),
            snapshot_sha8 = %snapshot_sha8,
            "sync_health: config.toml matches the running snapshot again"
        ),
        StateHealthEvent::TaskEnded { name, cause } => tracing::warn!(
            sync_health_event = e.name(),
            task = %name,
            cause = %cause,
            "sync_health: task_ended"
        ),
        StateHealthEvent::TaskDisabled { name } => tracing::info!(
            sync_health_event = e.name(),
            task = %name,
            "sync_health: task_disabled (kill switch)"
        ),
        StateHealthEvent::PipelineFailed { root, stage } => tracing::warn!(
            sync_health_event = e.name(),
            root = *root,
            stage = %stage,
            "sync_health: pipeline_failed; Verify and repair refuses this root"
        ),
        StateHealthEvent::SseAuthFailed { sub, status } => tracing::warn!(
            sync_health_event = e.name(),
            sub = %sub,
            status = *status,
            "sync_health: sse_auth_failed; the server rejects this device's token - pull and push are not being delivered for this subscriber; the daemon keeps the cursor and retries with backoff, awaiting credential recovery (the server accepting the token again, or a re-pair)"
        ),
        StateHealthEvent::BootAborted { stage } => tracing::warn!(
            sync_health_event = e.name(),
            stage = %stage,
            "sync_health: boot_aborted; sync not started"
        ),
        StateHealthEvent::StrandedJournal {
            sub,
            bytes,
            create,
            modify,
            delete,
            unparsed,
        } => tracing::warn!(
            sync_health_event = e.name(),
            sub = %sub,
            bytes = *bytes,
            create = *create,
            modify = *modify,
            delete = *delete,
            unparsed = *unparsed,
            "sync_health: stranded_journal (diagnose only; the file is left byte-identical)"
        ),
        StateHealthEvent::BlobFilterFailedClosed { sub, check } => tracing::error!(
            sync_health_event = e.name(),
            sub = %sub,
            check = %check,
            "sync_health: blob_filter_failed_closed (no blob-lane action; notes keep syncing)"
        ),
        StateHealthEvent::RolloutEpochRegressed {
            sub,
            last_seen,
            served,
        } => tracing::error!(
            sync_health_event = e.name(),
            sub = %sub,
            last_seen = *last_seen,
            served = *served,
            "sync_health: rollout_epoch_regressed (every rollout role is off until the operator accepts the epoch)"
        ),
        StateHealthEvent::ShrinkGuardFired {
            path,
            local_len,
            server_len,
            change_seq,
            preserved,
        } => tracing::error!(
            sync_health_event = e.name(),
            path = %path,
            local_len = *local_len,
            server_len = *server_len,
            change_seq = *change_seq,
            stash = %preserved,
            "SHRINK GUARD (TKT-457a5073): pull would TRUNCATE this note (server head much smaller than local) - local bytes PRESERVED at the stash path BEFORE aligning to the server; verify the server version is intentional"
        ),
    }
    if g.log.len() >= STATE_EVENT_CAP {
        g.log.pop_front();
    }
    g.log.push_back(e);
    true
}

/// Snapshot of the raised CS-2 state health events (bounded, oldest first).
pub fn state_events() -> Vec<StateHealthEvent> {
    state_events_store()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .log
        .iter()
        .cloned()
        .collect()
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::Mutex;
    use std::time::Duration;

    use crate::reconciliation::MapEnv;

    fn env_with(pairs: &[(&str, &str)]) -> MapEnv {
        let mut m = HashMap::new();
        for (k, v) in pairs {
            m.insert((*k).to_string(), (*v).to_string());
        }
        MapEnv(m)
    }

    // ------------- is_stalled pure-decision tests -------------

    /// Incident 2026-06-13 reproduction (the regression test for R1+R3):
    /// pending diffs exist, no push progress in 14 hours -- MUST be stalled.
    /// This was the exact shape of the silent-dormancy bug. Pre-fix code has
    /// no `is_stalled` function at all, so this test is structurally
    /// red-on-old-code (the file does not compile against the pre-fix tree).
    #[test]
    fn regression_2026_06_13_pending_with_14h_no_progress_is_stalled() {
        let fourteen_hours = 14 * 3600;
        let threshold = DEFAULT_STALL_THRESHOLD_SECS; // 900s
        assert!(
            is_stalled(80, fourteen_hours, threshold),
            "80 pending pushes with no progress for 14h MUST trip the stall \
             detector (incident 2026-06-13)"
        );
    }

    /// R1 boundary: zero pending diffs means there CAN be no stall, even
    /// if the daemon has been idle for days. An idle daemon is not a
    /// dormant daemon.
    #[test]
    fn is_stalled_false_when_zero_pending_no_matter_the_idle_window() {
        let week = 7 * 24 * 3600;
        assert!(
            !is_stalled(0, week, DEFAULT_STALL_THRESHOLD_SECS),
            "zero pending = no diffs to push = not a stall"
        );
    }

    /// R1 boundary: pending exists but progress was made within the window.
    /// The pipeline is healthy; do NOT trip.
    #[test]
    fn is_stalled_false_when_recent_progress_with_pending() {
        let recent = DEFAULT_STALL_THRESHOLD_SECS / 2;
        assert!(
            !is_stalled(5, recent, DEFAULT_STALL_THRESHOLD_SECS),
            "pending + recent progress = healthy"
        );
    }

    /// Exact-threshold boundary: at `elapsed == threshold` the watchdog
    /// MUST fire. Using `>=` not `>` is deliberate -- a `>` boundary lets
    /// a perfectly-synchronized 15-minute-flat stall slip through.
    #[test]
    fn is_stalled_true_at_exact_threshold() {
        assert!(
            is_stalled(
                1,
                DEFAULT_STALL_THRESHOLD_SECS,
                DEFAULT_STALL_THRESHOLD_SECS
            ),
            "elapsed == threshold MUST trip (>= boundary, not >)"
        );
    }

    /// Just under the threshold -- still healthy.
    #[test]
    fn is_stalled_false_just_below_threshold() {
        assert!(
            !is_stalled(
                1,
                DEFAULT_STALL_THRESHOLD_SECS - 1,
                DEFAULT_STALL_THRESHOLD_SECS
            ),
            "elapsed = threshold - 1 must NOT trip"
        );
    }

    // ------------- D7 recovery_trigger pure-decision tests -------------

    /// D7 (S511, TKT-2dc9a17e): a fenced watcher MUST trigger recovery even with
    /// ZERO pending diffs (a fenced watcher accepts no edits, so pending stays
    /// 0, and the pending-only check would never fire). This is the regression
    /// that previously logged "restart the daemon" and nothing restarted.
    #[test]
    fn recovery_trigger_fires_on_watcher_fenced_with_zero_pending() {
        let t = recovery_trigger(
            0, // no pending
            0, // recent progress
            DEFAULT_STALL_THRESHOLD_SECS,
            true, // watcher FENCED
            0,    // watcher heartbeat fresh
            DEFAULT_WATCHER_STALE_SECS,
        );
        assert_eq!(t, Some(RecoveryTrigger::WatcherFenced));
    }

    /// D7: a stale watcher heartbeat MUST trigger recovery regardless of pending.
    #[test]
    fn recovery_trigger_fires_on_watcher_stale_with_zero_pending() {
        let t = recovery_trigger(
            0,
            0,
            DEFAULT_STALL_THRESHOLD_SECS,
            false,
            DEFAULT_WATCHER_STALE_SECS, // heartbeat exactly at the stale window
            DEFAULT_WATCHER_STALE_SECS,
        );
        assert_eq!(t, Some(RecoveryTrigger::WatcherStale));
    }

    /// D7: the push-stall path is preserved and reported with its own trigger.
    #[test]
    fn recovery_trigger_push_stall_takes_priority() {
        let t = recovery_trigger(
            5,                            // pending diffs
            DEFAULT_STALL_THRESHOLD_SECS, // no progress past threshold
            DEFAULT_STALL_THRESHOLD_SECS,
            true, // even with fenced also true
            DEFAULT_WATCHER_STALE_SECS,
            DEFAULT_WATCHER_STALE_SECS,
        );
        assert_eq!(
            t,
            Some(RecoveryTrigger::PushStall),
            "push stall is reported first"
        );
    }

    /// D7: a healthy daemon (no pending, fresh progress, watcher alive, not
    /// fenced) MUST NOT trigger recovery.
    #[test]
    fn recovery_trigger_none_when_healthy() {
        let t = recovery_trigger(
            0,
            0,
            DEFAULT_STALL_THRESHOLD_SECS,
            false,
            0,
            DEFAULT_WATCHER_STALE_SECS,
        );
        assert_eq!(t, None);
    }

    /// D7: SyncHealth watcher heartbeat + fence state-machine round-trips.
    #[test]
    fn sync_health_watcher_heartbeat_and_fence() {
        let h = SyncHealth::new();
        // Before any heartbeat, staleness reads 0 (watcher not started).
        assert_eq!(h.secs_since_watcher_alive(), 0);
        assert!(!h.is_watcher_fenced());
        h.mark_watcher_alive();
        assert!(
            h.secs_since_watcher_alive() < 5,
            "fresh heartbeat is near-zero"
        );
        h.set_watcher_fenced();
        assert!(h.is_watcher_fenced());
    }

    /// RC-1 client half (TKT-a38b7c26): last_sync starts absent (never a fake
    /// time), records a real wall-clock stamp, and reads it back. This is the
    /// value the subscriber-registry heartbeat reports as `last_sync`.
    #[test]
    fn sync_health_last_sync_epoch_absent_until_stamped() {
        let h = SyncHealth::new();
        // No sync landed yet => None (heartbeat omits last_sync, never fakes it).
        assert_eq!(h.last_sync_epoch(), None);
        // Deterministic pure setter (no clock) for the round-trip assertion.
        h.mark_synced_at(1_785_000_000);
        assert_eq!(h.last_sync_epoch(), Some(1_785_000_000));
        // The real-clock wrapper lands a plausible, positive, non-zero stamp.
        h.mark_synced_now();
        assert!(
            h.last_sync_epoch().is_some_and(|e| e > 1_700_000_000),
            "mark_synced_now stamps a real unix timestamp"
        );
    }

    // ------------- SyncHealth state-machine tests -------------

    /// `mark_progress` advances the in-process clock so `secs_since_progress`
    /// reads near-zero again. This is the cheap-atomic happy path the
    /// push_client invokes on every drain.
    #[test]
    fn mark_progress_resets_secs_since_progress() {
        let h = SyncHealth::new();
        // Force the underlying counter to look "old" by manually setting it
        // to 0 (start time). Then mark_progress and confirm the gap closes.
        h.last_progress_secs.store(0, Ordering::Relaxed);
        // Sleep is unnecessary -- the test only checks the mark_progress
        // path stamps a fresh value.
        h.mark_progress();
        let elapsed = h.secs_since_progress();
        assert!(
            elapsed < 5,
            "mark_progress must reset elapsed to near-zero, got {elapsed}s"
        );
    }

    // ------------- env-reader tests -------------

    #[test]
    fn read_threshold_defaults_when_env_missing() {
        let env = env_with(&[]);
        assert_eq!(
            read_threshold(&env),
            Duration::from_secs(DEFAULT_STALL_THRESHOLD_SECS)
        );
    }

    #[test]
    fn read_threshold_uses_env_when_valid() {
        let env = env_with(&[(ENV_STALL_THRESHOLD, "120")]);
        assert_eq!(read_threshold(&env), Duration::from_secs(120));
    }

    #[test]
    fn read_threshold_falls_back_on_zero() {
        let env = env_with(&[(ENV_STALL_THRESHOLD, "0")]);
        assert_eq!(
            read_threshold(&env),
            Duration::from_secs(DEFAULT_STALL_THRESHOLD_SECS),
            "zero must not disable the watchdog"
        );
    }

    #[test]
    fn read_threshold_falls_back_on_malformed() {
        let env = env_with(&[(ENV_STALL_THRESHOLD, "fifteen-min")]);
        assert_eq!(
            read_threshold(&env),
            Duration::from_secs(DEFAULT_STALL_THRESHOLD_SECS)
        );
    }

    #[test]
    fn is_recovery_disabled_false_when_unset_or_empty() {
        assert!(!is_recovery_disabled(&env_with(&[])));
        assert!(!is_recovery_disabled(&env_with(&[(
            ENV_DISABLE_RECOVERY,
            ""
        )])));
    }

    #[test]
    fn is_recovery_disabled_true_when_set() {
        assert!(is_recovery_disabled(&env_with(&[(
            ENV_DISABLE_RECOVERY,
            "1"
        )])));
    }

    // ------------- watchdog end-to-end test (no tokio time wait) -------------

    /// End-to-end shape: spawn the watchdog with a 10ms tick + 0s threshold,
    /// a pending_fn that always returns 5 (pending exists), and a SyncHealth
    /// whose `last_progress_secs` is forced to zero (i.e. progress is
    /// "elapsed since process start" old). The first tick MUST fire the
    /// on_stall callback.
    ///
    /// This is the regression test that fails on the pre-fix tree: pre-fix
    /// there is no `spawn_progress_stall_watchdog` to call, so the test won't
    /// even compile against HEAD.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn watchdog_fires_on_stall() {
        let health = SyncHealth::new();
        // Make sure the elapsed since progress is "old" relative to a 0s
        // threshold: stamp the counter at 0, then advance virtual time.
        health.last_progress_secs.store(0, Ordering::Relaxed);

        let fired = Arc::new(AtomicUsize::new(0));
        let captured: Arc<Mutex<Option<StallEvent>>> = Arc::new(Mutex::new(None));

        let fired_clone = fired.clone();
        let captured_clone = captured.clone();

        let handle = spawn_progress_stall_watchdog(
            health.clone(),
            Duration::from_millis(10),
            Duration::from_secs(0),    // threshold = 0 -> any pending trips
            false,                     // recovery enabled
            move || async { 5_usize }, // pending_fn -- always 5 diffs
            move |evt| {
                fired_clone.fetch_add(1, Ordering::Relaxed);
                if let Ok(mut g) = captured_clone.lock() {
                    *g = Some(evt);
                }
            },
        );

        // Advance virtual time past the first tick.
        tokio::time::advance(Duration::from_millis(30)).await;
        // Let the task observe the time advance.
        let _ = handle.await;

        assert_eq!(
            fired.load(Ordering::Relaxed),
            1,
            "on_stall must fire exactly once on the first observed stall"
        );
        let evt = captured.lock().unwrap().expect("event captured");
        assert_eq!(evt.pending, 5);
        assert!(
            evt.recovery_will_restart,
            "recovery_disabled=false must propagate as recovery_will_restart=true"
        );
    }

    /// Counter-test: with pending == 0 the watchdog MUST NOT fire even with
    /// a long elapsed window. Idle != dormant (R1 boundary).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn watchdog_does_not_fire_when_no_pending() {
        let health = SyncHealth::new();
        health.last_progress_secs.store(0, Ordering::Relaxed);

        let fired = Arc::new(AtomicUsize::new(0));
        let fired_clone = fired.clone();

        let handle = spawn_progress_stall_watchdog(
            health.clone(),
            Duration::from_millis(10),
            Duration::from_secs(0),
            false,
            move || async { 0_usize }, // ZERO pending -- no stall possible
            move |_| {
                fired_clone.fetch_add(1, Ordering::Relaxed);
            },
        );

        // Run several ticks worth of virtual time.
        for _ in 0..5 {
            tokio::time::advance(Duration::from_millis(20)).await;
        }
        // The watchdog is in a never-trip loop; abort it so the test ends.
        handle.abort();
        let _ = handle.await;

        assert_eq!(
            fired.load(Ordering::Relaxed),
            0,
            "on_stall must NOT fire when pending == 0 (idle != dormant)"
        );
    }
}
