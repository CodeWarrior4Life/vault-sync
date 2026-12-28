//! v0.3 push client. Drains `PushJournal`, applies pre-HTTP guards
//! (substrate fence + extension gate + idempotency hash-compare with
//! frontmatter normalization), POSTs via `api_client::push()` with
//! exponential-backoff retry, then ack/nack journal entries based on
//! outcome.
//!
//! References:
//! * Mandate §4.1 (push_client module + api_client.push() method)
//! * Mandate §5 (push endpoint contract, 4-state response envelope, R20 UA)
//! * Mandate §1 row 4 (idempotency / toast-loop guard)
//! * Mandate §1 row 6 + R11 (substrate fence on push — never POST substrate)
//! * Mandate §1 row 10 + R16 (frontmatter race / normalize `updated:` rewrites)
//! * Mandate §1 row 11 (extension-gate outbound: only allowed exts pushed)
//! * Mandate §2 R2 (CAS / base_hash mismatch → caller refetches+merges+replays)
//!
//! Concurrency (CS-3): the journal is the subscriber's one
//! [`JournalOwner`](crate::journal_owner::JournalOwner), borrowed; it holds
//! no guard, so nothing is held across an `.await`. R12 single-instance
//! guarantees no cross-process contention.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::api_client::{
    ApiClient, ApiError, NotePayload, PushApiAction, PushRequest, PushResponse, PushStatus,
};
use crate::auth_backoff::{
    auth_retry_delay, clock_jitter_unit, AUTH_BACKOFF_BASE, AUTH_BACKOFF_CAP, AUTH_ERROR_REPEAT,
};
use crate::journal_owner::JournalOwner;
use crate::push_journal::{
    new_event_id, JournalCursor, PushAction, PushBase, PushEvent, CURRENT_SCHEMA,
};
use crate::rasp_fence::{classify_path, PathClassification};
use crate::read_receipt::verify_receipt;
use crate::tray_state::SharedTrayState;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use sha2::{Digest, Sha256};

/// S5 (v0.4.28): how long `drain_once` stands down after the server's
/// min-daemon-version gate answers 426. Long enough to avoid a retry-loop
/// against a gate only an upgrade can pass; short enough that a fleet-wide
/// gate flip-back is picked up without a restart.
const GATE_COOLDOWN_SECS: u64 = 900;

/// Static configuration for the push client. Cheap to clone; cloned into
/// each retry-loop spawn.
#[derive(Debug, Clone)]
pub struct PushClientConfig {
    /// Extensions (with leading dot) the daemon is allowed to push.
    /// Anything outside this list is `Skipped(ExtensionFiltered)`.
    /// Mandate §1 row 11.
    pub allowed_extensions: Vec<String>,
    /// Frontmatter fields stripped before computing the diff-hash.
    /// E.g. `["updated"]` so Obsidian's automatic `updated:` rewrites
    /// don't trigger a spurious push (mandate §1 row 10 / R16).
    pub strip_frontmatter_fields_for_diff: Vec<String>,
    /// Max retry attempts on transient errors (5xx / network) before
    /// giving up with `FailureReason::NetworkExhausted`.
    pub max_retry_attempts: usize,
    /// First backoff sleep in ms. Doubles each attempt, capped at
    /// `max_backoff_ms`.
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    /// How many events to pull per `drain_once()`.
    pub batch_size: usize,
    /// Sleep between drain ticks in `run_loop` when the journal is CAUGHT UP
    /// (idle). Long is fine — nothing to do.
    pub loop_interval_ms: u64,
    /// Max concurrent in-flight push CHAINS per drain. The batch is grouped by
    /// path; each path is a sequential chain (so the server's per-path CAS never
    /// races and per-path order + version history are preserved), and up to this
    /// many DISTINCT-path chains run concurrently. Bounds server load / 429 risk.
    pub push_concurrency: usize,
    /// Sleep between drain ticks when the journal STILL has work (backlog) —
    /// short so the loop drains a deep backlog fast instead of waiting a full
    /// `loop_interval_ms` between each batch.
    pub busy_loop_interval_ms: u64,
    /// Managed-instance mode (spec §5, 2026-08-08): additionally refuse ANY
    /// `*.conflict-from-*` basename and the conflict-stash manifest
    /// (`.sync-conflict-stash-manifest.jsonl`) at BOTH the pre-journal gate
    /// and the drain gate — defense-in-depth behind the file_watcher's
    /// classify exclude (reconciliation/verify_repair can enqueue directly).
    /// `false` (vault mode) keeps behavior byte-identical to pre-0.4.38.
    pub managed_payload_excludes: bool,
}

impl Default for PushClientConfig {
    fn default() -> Self {
        Self {
            allowed_extensions: vec![".md".into(), ".canvas".into()],
            strip_frontmatter_fields_for_diff: vec!["updated".into()],
            max_retry_attempts: 5,
            initial_backoff_ms: 500,
            max_backoff_ms: 60_000,
            batch_size: 32,
            loop_interval_ms: 5_000,
            push_concurrency: 6,
            busy_loop_interval_ms: 250,
            managed_payload_excludes: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkipReason {
    /// TKT-a3e3ceb1: `<name>.md#chunk_N` is a search-index pseudo-row, never
    /// a note; never hashed, journaled or pushed.
    ChunkPseudoPath,
    SubstrateRefused {
        rule: &'static str,
    },
    ExtensionFiltered {
        ext: String,
    },
    IdenticalToServer {
        hash: String,
    },
    EmptyContent,
    /// A lazy (content_bytes: None) event whose file no longer exists at
    /// drain time — deleted since enqueue. No-op; ack so it doesn't wedge.
    FileVanished,
    /// Server rejected the push with HTTP 400 (e.g. path excluded by the V9
    /// baseline scope filter). A 400 is a PERMANENT reject — skip + ack, never
    /// retry (S481: previously retry-stormed). Defense-in-depth: the fence
    /// (`is_junk_path`) should already keep these from being enqueued.
    /// v0.4.28 (D4/M5a): HTTP 422 (non-UTF-8 / NUL content) is the same
    /// permanent-reject class and carries `status: 422`.
    /// R1 (gate-11 on PR #46, TKT-2eb6f5bf): HTTP 403 whose body names a
    /// server POLICY ("subscriber is read-only", "subscriber is shadow-mode")
    /// is this class too, with `status: 403` — the token is VALID, so it is
    /// never an auth episode (`api_client::forbidden_is_permanent_policy`).
    ServerRejected {
        status: u16,
        /// WS-A A1 (TKT-17fc22e5, TKT-8fc0b2a4): the server's own reason
        /// (its FastAPI `detail`, or the raw body), capped at 512 chars by
        /// `api_client::rejection_detail`. Never note content.
        detail: String,
    },
    /// WS-A A2 (TKT-17fc22e5 / TKT-8fc0b2a4): Sync Contract obligation I3,
    /// enforced CLIENT-SIDE before any byte leaves the host. The text lane
    /// (.md / .canvas) must be valid UTF-8 with no NUL byte; the server 422s
    /// anything else, and re-sending the same bytes can never succeed. `kind`
    /// is `"nul"` or `"utf8"`; `offset` is the byte index of the first
    /// violation. Nothing was sent.
    LocalContractViolation {
        kind: &'static str,
        offset: usize,
    },
    /// Managed-instance mode (spec §5, 2026-08-08): a `*.conflict-from-*`
    /// sibling or the conflict-stash manifest reached the push path — refused
    /// so conflict artifacts written INSIDE a managed root never become
    /// payload. Never produced in vault mode.
    ManagedConflictArtifact,
    /// TKT-8aeb9ef1 C2: the push lost the CAS (409), the refetch then wrote
    /// the server head to the canonical file, and no copy was minted: a clean
    /// pull, an alignment, or a head that contains every local byte.
    ConvergedToServer,
    /// TKT-8aeb9ef1 C2: the push lost the CAS (409) and the refetched head is
    /// byte-identical to the local file: the server already holds our bytes
    /// (typically a lost ack).
    AlreadyOnServer,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailureReason {
    /// CS-2 §3.3: the push gate found a state dir out of custody. Nothing
    /// was sent; the event stays journaled (the process is exiting 74).
    StateOwnershipLost,
    NetworkExhausted {
        last_error: String,
    },
    ConflictUnrecoverable {
        expected_hash: Option<String>,
    },
    Unauthorized,
    Forbidden,
    /// S5 (v0.4.28): the server's min-daemon-version gate answered HTTP 426.
    /// Permanent until the daemon binary is upgraded. NOT acked (the edit
    /// stays journaled); the push client enters a drain cooldown so it never
    /// retry-loops against a gate that cannot pass.
    UpgradeRequired {
        detail: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushOutcome {
    Sent {
        seq: u64,
        content_hash: String,
    },
    Merged {
        merged_content: String,
    },
    ConflictMarkers {
        merged_content: String,
    },
    Skipped(SkipReason),
    /// TKT-8aeb9ef1 C2: the push lost the CAS (409) and a materializer arm
    /// resolved it without minting a copy: local content is preserved and a
    /// compensating push is queued. Acked, and not a failure.
    Resolved(ResolvedArm),
    Failed(FailureReason),
}

/// TKT-8aeb9ef1 C2: the materializer arm that resolved a push-side 409.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedArm {
    /// The head is a line-prefix of local: local kept, superset pushed up.
    AppendArmA,
    /// Both sides appended after a verified base: merged locally, pushed up.
    AppendArmB,
    /// The head only dropped the frontmatter: local kept, pushed up.
    AntiStripArm1,
}

/// TKT-8aeb9ef1 C1: what the 409 handler does with the pushed bytes before the
/// refetch may write the canonical file.
#[derive(Debug, Clone, PartialEq, Eq)]
enum PreStashDecision {
    /// Nothing to preserve: no content, or the canonical file is identical.
    NotNeeded,
    /// The pushed bytes are a strict raw byte-prefix of the canonical file.
    PrefixOfCanonical { on_disk_len: usize },
    /// The bytes may exist nowhere else: mint the copy.
    Preserve,
}

/// TKT-8aeb9ef1 C2: everything one push-side 409 did, for its accounting.
#[derive(Debug, Clone, Default)]
struct ConflictResolution {
    /// What the materializer did with the refetched head. `None`: refetch or
    /// materialize error, terminal 409+404, or no materializer wired.
    outcome: Option<crate::materializer::MaterializeOutcome>,
    /// The copy minted from the pushed bytes, if any.
    pre_stash: Option<PathBuf>,
    /// A copy was needed but could not be written. Never reported as resolved.
    pre_stash_failed: bool,
    /// C1 suppressed the copy: `(pushed_len, pushed_sha256)`.
    pre_stash_suppressed: Option<(usize, String)>,
}

/// TKT-8fc0b2a4 (A5): the push drain's auth-failure cooldown - fail loud,
/// stand down, await credential recovery. One 401/403 arms it for the next
/// delay of the shared schedule (30 s doubling to 10 min, jittered); while
/// armed, `drain_once` makes NO network call and touches NO journal entry.
/// At expiry ONE cheap probe (`api.health()`) decides: 200 clears the gate
/// and the drain proceeds; 401/403 re-arms at the next step; a transient
/// error re-arms at the same step. The journal entry that hit the 401 was
/// ACKED per Sync Contract I47 (ack on every terminal outcome incl.
/// Unauthorized/Forbidden; I48: no retry inside a drain); the edit is NOT
/// lost IF it was an upsert (create/modify): the file-vs-shadow divergence is
/// re-derived by the next reconciliation pass once the server accepts the
/// token again. A DELETE, or the old path of a RENAME (journaled as a delete),
/// acked under 401/403 is NOT replayed by this daemon version: reconciliation
/// has no delete concept (see verify_repair.rs) and nothing re-queues it. A hard
/// revoke is never recovered by retrying: recovery is the server
/// un-revoking or a re-pair; this gate only keeps the daemon alive, bounded
/// and visible until then.
#[derive(Debug)]
pub struct AuthGate {
    /// `Some(t)` while armed: no drain before `t`.
    until: Option<std::time::Instant>,
    /// 0-based retry number driving the schedule; reset on recovery.
    attempt: u32,
    /// When the episode opened (`None` = auth healthy).
    since: Option<std::time::Instant>,
    /// When the ERROR line was last emitted (once per hour while persisting).
    last_error_log: Option<std::time::Instant>,
    /// The schedule (production: 30 s / 10 min; tests pass milliseconds).
    base: Duration,
    cap: Duration,
}

impl Default for AuthGate {
    fn default() -> Self {
        Self {
            until: None,
            attempt: 0,
            since: None,
            last_error_log: None,
            base: AUTH_BACKOFF_BASE,
            cap: AUTH_BACKOFF_CAP,
        }
    }
}

pub struct PushClient {
    api: Arc<ApiClient>,
    /// CS-3 (J2): the subscriber's one journal owner, borrowed.
    journal: Arc<JournalOwner>,
    device_id: String,
    config: PushClientConfig,
    /// Absolute path to the configured `vaults_root`. Used to resolve a
    /// `PushEvent.path` (forward-slash, relative to vaults_root with the
    /// vault folder as its first segment per S477) to an on-disk file so
    /// `content_bytes: None` (lazy) events can be read at drain time.
    vault_root: PathBuf,
    /// Optional tray telemetry sink (mandate §9 AG13). If set, the client
    /// increments `uploads_sent` / `uploads_failed` and updates
    /// `uploads_pending` after each `drain_once`.
    tray_state: Option<SharedTrayState>,
    /// Persistent per-file shadow-hash store (fix/reconcile-server-wins-shadow).
    /// After a push the server accepts (`Accepted`) the pushed local hash is
    /// now the server's canonical; on `Merged` the server's returned canonical
    /// hash is. Recording it keeps the reconcile backstop from later mistaking
    /// a freshly-pushed file for a stale-pull candidate. `None` = no recording.
    shadow_store: Option<Arc<crate::sync_shadow::ShadowStore>>,
    /// R7b (THESEUS AR-002, TKT-166e1c07): per-note observed-base_seq store.
    /// Read to populate `PushRequest.base_seq` on EVERY push/delete (R1); the
    /// server-returned `server_seq` is recorded here ONLY after the pushed bytes
    /// are confirmed on the local FS (R3). `None` = no lineage tracking (unit
    /// tests / degraded wiring); the push then declares `base_seq: null` which
    /// the server (flag on) fails closed, exactly the unknown-lineage path (R4).
    base_seq_store: Option<Arc<crate::base_seq_store::BaseSeqStore>>,
    /// R1 (Vault Sync Convergence P2b, TKT-f74edf99): durable verified
    /// read-receipt store. On a typed 409 the client fetches the exact server
    /// revision body, byte-verifies its hash via
    /// [`read_receipt::verify_receipt`](crate::read_receipt::verify_receipt),
    /// and records a receipt here BEFORE it may declare that revision's seq as a
    /// push baseline. A receipt is the ONLY thing that authorises a baseline for
    /// a divergent, baseline-absent note — recording a baseline from a bare
    /// number is forbidden. `None` = no receipt recovery (unit tests / degraded
    /// wiring); the 409 path then only surfaces the conflict and pull converges.
    read_receipt_store: Option<Arc<crate::read_receipt::ReadReceiptStore>>,
    /// opfix-vaultsync-dormancy: shared progress-tracking handle. When set,
    /// every `drain_once` that processed at least one event stamps a fresh
    /// progress marker so the watchdog can distinguish "pipeline healthy"
    /// from "pipeline silent with pending diffs" (R1+R3).
    sync_health: Option<Arc<crate::sync_health::SyncHealth>>,
    /// S5 (v0.4.28): when Some(t) and now < t, drain_once returns immediately
    /// without touching the journal or the network - the server's
    /// min-daemon-version gate rejected us and only an upgrade (or gate
    /// change) can help. Std mutex: held only for a read/write of an Option.
    gate_cooldown_until: Arc<std::sync::Mutex<Option<std::time::Instant>>>,
    /// TKT-8fc0b2a4 (A5): the auth-failure drain cooldown (see [`AuthGate`]).
    auth_gate: Arc<std::sync::Mutex<AuthGate>>,
    /// D2 (v0.4.28): write machinery for ack-materialize-back. The rewrite
    /// MUST ride `Materializer::write_aligned_bytes` (per-path lock, echo
    /// guard, atomic tmp+rename) - a bespoke write path would miss echo
    /// suppression and re-trigger the watcher (the S492 feedback loop).
    /// `None` = no rewrite (unit tests / degraded wiring); the shadow then
    /// records the server hash so the next reconcile pass pulls (D1 aligns).
    materializer: Option<crate::materializer::Materializer>,
    /// D2/B2'd (v0.4.28): the file_watcher's enqueue-dedup map, SHARED (see
    /// lib.rs spawn_push_pipeline). After an ack-materialize rewrite we set
    /// `map[path] = canonical sha` so a later touch event past the echo TTL
    /// is suppressed by the watcher's layer-2 dedup instead of emitting an
    /// idempotent echo push.
    enqueued_hashes: Option<Arc<std::sync::Mutex<std::collections::HashMap<String, String>>>>,
    /// CS-3 §3.3 readiness: called after every `drain_once` in `run_loop`
    /// (the root's `FIRST_DRAIN_DONE` bit is a latch).
    drain_hook: Option<Arc<dyn Fn() + Send + Sync>>,
    /// R2(a) (TKT-406f6cb3): out-of-vault quarantine for the CAS-409 stash of
    /// an append-only flight recorder (see
    /// [`crate::conflict_stash::is_append_only_flight_recorder`]). `None` keeps
    /// the in-vault `.conflict-from-*` sibling for every path.
    stash_quarantine_dir: Option<PathBuf>,
    /// WS-A A3 (TKT-17fc22e5 / TKT-8fc0b2a4): the durable rejected ledger.
    /// A `ServerRejected` / `LocalContractViolation` outcome records the
    /// path + the sha of the bytes it tried to send; `Sent` / `Merged` clears
    /// the path. Reconciliation consults it before re-queueing. `None` = no
    /// recording (unit tests / degraded wiring).
    rejected_ledger: Option<Arc<crate::rejected_ledger::RejectedLedger>>,
    /// TKT-8aeb9ef1: every 409 resolution, so tests assert the C1 decision
    /// from the struct instead of from captured logs.
    #[cfg(test)]
    conflict_resolutions: std::sync::Mutex<Vec<ConflictResolution>>,
}

impl PushClient {
    pub fn new(
        api: Arc<ApiClient>,
        journal: Arc<JournalOwner>,
        device_id: String,
        config: PushClientConfig,
        vault_root: PathBuf,
    ) -> Self {
        Self {
            api,
            journal,
            device_id,
            config,
            vault_root,
            tray_state: None,
            shadow_store: None,
            base_seq_store: None,
            read_receipt_store: None,
            sync_health: None,
            gate_cooldown_until: Arc::new(std::sync::Mutex::new(None)),
            auth_gate: Arc::new(std::sync::Mutex::new(AuthGate::default())),
            materializer: None,
            enqueued_hashes: None,
            drain_hook: None,
            stash_quarantine_dir: None,
            rejected_ledger: None,
            #[cfg(test)]
            conflict_resolutions: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// WS-A A3: attach the shared rejected ledger (production: the one
    /// instance `boot` also hands to the reconciliation backstop).
    pub fn with_rejected_ledger(
        mut self,
        ledger: Arc<crate::rejected_ledger::RejectedLedger>,
    ) -> Self {
        self.rejected_ledger = Some(ledger);
        self
    }

    /// S5 (v0.4.28): arm the min-version gate cooldown for `duration` from
    /// now. Production always passes `Duration::from_secs(GATE_COOLDOWN_SECS)`;
    /// tests can pass a short duration to prove expiry without a real sleep
    /// through the 900s window. Write side of the poisoning-recovery pair
    /// with the drain_once read check — both sides recover the same way so a
    /// panic while holding this lock can never wedge the gate open or closed.
    fn arm_gate_cooldown(&self, duration: Duration) {
        let mut g = self
            .gate_cooldown_until
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        *g = Some(std::time::Instant::now() + duration);
    }

    /// TKT-8fc0b2a4 (A5): override the auth cooldown schedule (tests use
    /// milliseconds; production keeps 30 s doubling to 10 min).
    pub fn with_auth_backoff(self, base: Duration, cap: Duration) -> Self {
        {
            let mut g = self.auth_gate.lock().unwrap_or_else(|p| p.into_inner());
            g.base = base;
            g.cap = cap.max(base);
        }
        self
    }

    /// TKT-8fc0b2a4 (A5): true while the auth cooldown is armed or an
    /// auth-failure episode is open.
    pub fn auth_failed(&self) -> bool {
        self.auth_gate
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .since
            .is_some()
    }

    /// TKT-8fc0b2a4 (A5): one 401/403 (from a push, or from the cooldown
    /// probe). Arms the drain cooldown for the next delay of the shared
    /// schedule (idempotent while already armed, so N chains failing in one
    /// tick arm it once), opens the episode on the first rejection (ERROR
    /// once, tray `auth_failed_since`), repeats the ERROR once per hour while
    /// it persists, DEBUG otherwise. `advance` moves the schedule one step
    /// (a 401/403); `false` re-arms at the current step (a transient probe
    /// error says nothing about the credential).
    fn arm_auth_cooldown(&self, status: u16, context: &str, advance: bool) {
        let now = std::time::Instant::now();
        let mut g = self.auth_gate.lock().unwrap_or_else(|p| p.into_inner());
        if g.until.is_some_and(|t| now < t) {
            return;
        }
        let attempt = g.attempt;
        let wait = auth_retry_delay(attempt, g.base, g.cap, clock_jitter_unit());
        g.until = Some(now + wait);
        if advance {
            g.attempt = g.attempt.saturating_add(1);
        }
        let first = g.since.is_none();
        if first {
            g.since = Some(now);
            g.last_error_log = Some(now);
        }
        let failed_for_secs = g.since.map(|t| now.duration_since(t).as_secs());
        let repeat = !first
            && g.last_error_log
                .is_none_or(|t| now.duration_since(t) >= AUTH_ERROR_REPEAT);
        if repeat {
            g.last_error_log = Some(now);
        }
        let (base_secs, cap_secs) = (g.base.as_secs(), g.cap.as_secs());
        drop(g);
        if first {
            tracing::error!(
                status,
                context = %context,
                cooldown_secs = wait.as_secs(),
                "PUSH AUTH FAILURE: the server rejected this device's token (HTTP {status}). The drain stands down (no network) with backoff ({base_secs}s doubling to {cap_secs}s, +/-10% jitter) and probes /api/sync/health at each step; the rejected entry is acked per Sync Contract I47; an upsert is re-derived from the file by reconciliation once the server accepts the token again, but a delete or a rename's old path acked here is NOT replayed by this daemon version (each such path is logged at WARN). A revoked token is NOT recovered by retrying: un-revoke on the server or re-pair the device."
            );
            if let Some(tray) = &self.tray_state {
                if let Ok(mut w) = tray.write() {
                    w.mark_auth_failed(chrono::Utc::now().timestamp());
                }
            }
        } else if repeat {
            tracing::error!(
                status,
                context = %context,
                attempt,
                failed_for_secs = failed_for_secs.unwrap_or(0),
                cooldown_secs = wait.as_secs(),
                "PUSH AUTH FAILURE persists: the server still rejects this device's token (HTTP {status}); drain still standing down and probing; un-revoke on the server or re-pair the device to resume"
            );
        } else {
            tracing::debug!(
                status,
                context = %context,
                attempt,
                cooldown_secs = wait.as_secs(),
                "push auth failure persists; drain cooldown re-armed"
            );
        }
    }

    /// TKT-8fc0b2a4 (A5): the cooldown expired; ONE cheap authenticated
    /// probe decides whether the drain may proceed. Returns true iff it may.
    async fn auth_probe_allows_drain(&self) -> bool {
        match self.api.health().await {
            Ok(_) => {
                self.clear_auth_cooldown();
                true
            }
            Err(ApiError::Unauthorized) => {
                self.arm_auth_cooldown(401, "probe:/api/sync/health", true);
                false
            }
            Err(ApiError::Forbidden) => {
                self.arm_auth_cooldown(403, "probe:/api/sync/health", true);
                false
            }
            Err(e) => {
                // Transient (network / 5xx): says nothing about the
                // credential. Hold the same step; do not inflate the schedule.
                tracing::debug!(error = %e, "push auth probe failed transiently; holding the cooldown step");
                self.arm_auth_cooldown(0, "probe:/api/sync/health", false);
                false
            }
        }
    }

    /// TKT-8fc0b2a4 (A5): an authenticated push succeeded; close the episode
    /// (idempotent, silent while healthy).
    fn clear_auth_cooldown(&self) {
        let mut g = self.auth_gate.lock().unwrap_or_else(|p| p.into_inner());
        if g.since.is_none() && g.until.is_none() {
            return;
        }
        let failed_for_secs = g.since.map(|t| t.elapsed().as_secs()).unwrap_or(0);
        g.until = None;
        g.attempt = 0;
        g.since = None;
        g.last_error_log = None;
        drop(g);
        tracing::info!(
            failed_for_secs,
            "push auth RECOVERED: the server accepted this device's token again; the drain resumes and the next reconciliation pass re-queues any edit acked during the episode"
        );
        if let Some(tray) = &self.tray_state {
            if let Ok(mut w) = tray.write() {
                w.clear_auth_failed();
            }
        }
    }

    /// Builder-style: attach a SharedTrayState so push outcomes update the
    /// tray menu / tooltip in near-real-time. Backwards-compatible.
    pub fn with_tray_state(mut self, state: SharedTrayState) -> Self {
        self.tray_state = Some(state);
        self
    }

    /// Builder-style: attach the shared persistent
    /// [`ShadowStore`](crate::sync_shadow::ShadowStore). After this, an
    /// `Accepted`/`Merged` push records the now-canonical server hash for the
    /// pushed path. Backwards-compatible — without it, no recording.
    pub fn with_shadow_store(mut self, store: Arc<crate::sync_shadow::ShadowStore>) -> Self {
        self.shadow_store = Some(store);
        self
    }

    /// R2(a) (TKT-406f6cb3): route the CAS-409 stash of append-only flight
    /// recorders to `dir`, OUTSIDE the vault (production:
    /// [`crate::conflict_stash::StashQuarantine::default_dir`]).
    pub fn with_stash_quarantine(mut self, dir: PathBuf) -> Self {
        self.stash_quarantine_dir = Some(dir);
        self
    }

    /// R7b (TKT-166e1c07): attach the per-note observed-base_seq store. After
    /// this, every push/delete declares the note's last-observed `change_seq`
    /// as proof-of-observation (R1), and an accepted push records the server's
    /// new `server_seq` once the bytes are confirmed local (R3).
    /// Backwards-compatible - without it, pushes declare `base_seq: null`.
    pub fn with_base_seq_store(mut self, store: Arc<crate::base_seq_store::BaseSeqStore>) -> Self {
        self.base_seq_store = Some(store);
        self
    }

    /// R1 (TKT-f74edf99): attach the durable verified read-receipt store. After
    /// this, a typed 409 fetches the exact server revision body, byte-verifies
    /// its hash, records a receipt, and (only then) records the revision's seq
    /// as the note's observed base_seq — the verified-recovery leg that lets a
    /// divergent, baseline-absent note escape the deadlock. Backwards-compatible;
    /// without it the 409 path only surfaces the conflict (pull converges).
    pub fn with_read_receipt_store(
        mut self,
        store: Arc<crate::read_receipt::ReadReceiptStore>,
    ) -> Self {
        self.read_receipt_store = Some(store);
        self
    }

    /// opfix-vaultsync-dormancy: attach the shared
    /// [`SyncHealth`](crate::sync_health::SyncHealth) handle. After this,
    /// every `drain_once` that processed at least one event stamps a fresh
    /// progress marker. Backwards-compatible; without it, no stamping
    /// (which would defeat the watchdog, so the production wire-up sets it).
    pub fn with_sync_health(mut self, health: Arc<crate::sync_health::SyncHealth>) -> Self {
        self.sync_health = Some(health);
        self
    }

    /// D2 (v0.4.28): attach the materializer whose write machinery
    /// ack-materialize-back rides. Backwards-compatible - without it, no
    /// local rewrite happens (the shadow still records the server hash, so
    /// convergence falls to the next reconcile pull).
    pub fn with_materializer(mut self, m: crate::materializer::Materializer) -> Self {
        self.materializer = Some(m);
        self
    }

    /// D2/B2'd (v0.4.28): attach the enqueue-dedup map SHARED with the
    /// file_watcher (see `FileWatcher::with_enqueued_hashes`).
    pub fn with_enqueued_hashes(
        mut self,
        map: Arc<std::sync::Mutex<std::collections::HashMap<String, String>>>,
    ) -> Self {
        self.enqueued_hashes = Some(map);
        self
    }

    /// Public pre-journal gate. The file_watcher calls this BEFORE writing
    /// to the journal so we never queue events we'd just skip later.
    /// Returns `Some(reason)` to drop the event, `None` to journal it.
    pub fn pre_journal_filter(
        &self,
        path: &str,
        content_bytes: &[u8],
        last_server_hash: Option<&str>,
    ) -> Option<SkipReason> {
        // 0. TKT-a3e3ceb1: chunk pseudo-paths are never notes.
        if crate::path_policy::is_chunk_pseudo_path(path) {
            return Some(SkipReason::ChunkPseudoPath);
        }
        // 1. Substrate fence (R11).
        if let PathClassification::Substrate { rule } = classify_path(path) {
            return Some(SkipReason::SubstrateRefused { rule });
        }
        // 1b. Managed-instance conflict-artifact exclude (spec §5).
        if self.config.managed_payload_excludes
            && crate::file_watcher::is_managed_conflict_artifact(path)
        {
            return Some(SkipReason::ManagedConflictArtifact);
        }
        // 2. Extension gate (§1 row 11).
        if let Some(ext_skip) = check_extension(path, &self.config.allowed_extensions) {
            return Some(ext_skip);
        }
        // 3. Empty-content guard.
        if content_bytes.is_empty() {
            return Some(SkipReason::EmptyContent);
        }
        // 4. Idempotency via normalized SHA (§1 row 4 + R16).
        if let Some(server) = last_server_hash {
            let normalized = self.normalize_for_diff(content_bytes);
            let local = sha256_hex(&normalized);
            if local == server {
                return Some(SkipReason::IdenticalToServer { hash: local });
            }
        }
        None
    }

    /// Strip designated frontmatter fields before hashing-for-diff. If the
    /// content has no leading `---\n` frontmatter, return it unchanged. If
    /// the closing `---` is missing, also return unchanged (don't risk
    /// corrupting non-frontmatter content). R16.
    pub fn normalize_for_diff(&self, content: &[u8]) -> Vec<u8> {
        // We treat content as UTF-8; non-UTF-8 binary just passes through.
        let s = match std::str::from_utf8(content) {
            Ok(s) => s,
            Err(_) => return content.to_vec(),
        };
        if !s.starts_with("---\n") && !s.starts_with("---\r\n") {
            return content.to_vec();
        }
        // Locate end of frontmatter: a line of just `---` (with optional \r).
        let body_start = match find_frontmatter_end(s) {
            Some(i) => i,
            None => return content.to_vec(),
        };
        let fm_block = &s[4..body_start.fm_inner_end];
        let body = &s[body_start.body_start..];

        let stripped_fm =
            strip_yaml_fields(fm_block, &self.config.strip_frontmatter_fields_for_diff);

        let mut out = String::with_capacity(content.len());
        out.push_str("---\n");
        out.push_str(&stripped_fm);
        if !stripped_fm.ends_with('\n') {
            out.push('\n');
        }
        out.push_str("---\n");
        out.push_str(body);
        out.into_bytes()
    }

    /// Drain up to `batch_size` events, process them through retry+backoff,
    /// ack/nack each in the journal. Returns the (event, outcome) pairs in
    /// drain order for the caller's tray/log layer.
    pub async fn drain_once(&self) -> Vec<(PushEvent, PushOutcome)> {
        // R7 (TKT-166e1c07): empty-vault_folders guard, defense-in-depth. The
        // pipeline spawn already parks on this state (lib.rs), so in production
        // drain_once is never reached while suspect; this is the belt-and-braces
        // chokepoint (and the unit-test seam). PARK: refuse to drain rather than
        // mass-mis-key and re-push the vault (2026-07-18 trinity incident).
        if let Some(sh) = &self.shadow_store {
            if sh.vault_scope_suspect() {
                tracing::debug!(
                    "push_client: PARKED (R7) - vault scope suspect (empty vault_folders + prefixed keys); refusing drain"
                );
                return Vec::new();
            }
        }
        // S5 (v0.4.28): min-daemon-version gate cooldown. After a 426 we stand
        // down entirely - no journal drain, no HTTP - until the window passes.
        {
            let until = *self
                .gate_cooldown_until
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if let Some(until) = until {
                if std::time::Instant::now() < until {
                    tracing::debug!(
                        "push_client: min-version gate cooldown active - skipping drain tick"
                    );
                    return Vec::new();
                }
            }
        }
        // TKT-8fc0b2a4 (A5): auth-failure cooldown. After a 401/403 we stand
        // down - no journal drain, no network - until the scheduled time; then
        // ONE health probe decides (200: proceed; 401/403: re-arm next step).
        {
            let until = self
                .auth_gate
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .until;
            if let Some(until) = until {
                if std::time::Instant::now() < until {
                    tracing::debug!(
                        "push_client: auth-failure cooldown active - skipping drain tick (no network)"
                    );
                    return Vec::new();
                }
                if !self.auth_probe_allows_drain().await {
                    return Vec::new();
                }
            }
        }

        let batch: Vec<(PushEvent, JournalCursor)> =
            match self.journal.drain(self.config.batch_size) {
                Ok(v) => v,
                Err(e) => {
                    tracing::error!("push_journal drain failed: {e}");
                    return Vec::new();
                }
            };

        // Router-by-path concurrency: group the drained batch by path so each
        // path becomes a SEQUENTIAL chain — the server's per-path CAS never
        // races, and per-path order + version-history granularity are preserved
        // (we push every event, never collapse). Up to `push_concurrency`
        // DISTINCT-path chains then run CONCURRENTLY. Grouping preserves drain
        // order within each path's chain (HashMap insertion appends in order).
        use futures::stream::{self, StreamExt};
        let mut groups: std::collections::HashMap<String, Vec<(PushEvent, JournalCursor)>> =
            std::collections::HashMap::new();
        for (evt, cur) in batch {
            groups.entry(evt.path.clone()).or_default().push((evt, cur));
        }
        let chain_results: Vec<Vec<(PushEvent, JournalCursor, PushOutcome)>> =
            stream::iter(groups.into_values())
                .map(|chain| async move {
                    let mut chain_out = Vec::with_capacity(chain.len());
                    for (evt, cur) in chain {
                        // Sequential within a path → no same-path CAS race.
                        let outcome = self.process_event(&evt).await;
                        chain_out.push((evt, cur, outcome));
                    }
                    chain_out
                })
                .buffer_unordered(self.config.push_concurrency.max(1))
                .collect()
                .await;

        // Fold results: ack terminal-success cursors (batched under one lock),
        // leave failures in the journal (nack is a no-op → retried next tick),
        // and update tray telemetry. `out` is in chain-completion order.
        let mut to_ack: Vec<JournalCursor> = Vec::new();
        let mut out = Vec::new();
        for (evt, cur, outcome) in chain_results.into_iter().flatten() {
            let should_ack = matches!(
                outcome,
                PushOutcome::Sent { .. }
                    | PushOutcome::Merged { .. }
                    | PushOutcome::ConflictMarkers { .. }
                    | PushOutcome::Skipped(_)
                    | PushOutcome::Resolved(_)
                    // Sync Contract v1 [I47]: ACK on every terminal outcome
                    // INCLUDING Unauthorized and Forbidden (NACK only on
                    // NetworkExhausted); [I48]: no retry/backoff on
                    // 401/403/409/400 within a drain. Acking here does NOT
                    // lose an UPSERT: the file's hash still differs from the
                    // shadow, so the next reconciliation pass re-derives the
                    // push ("hash-mismatch -> Push") once the server accepts
                    // the token again. A DELETE (or a rename's old path,
                    // journaled as a delete) acked here is NOT replayed by
                    // this daemon version; it is WARN-logged per path below. TKT-8fc0b2a4 (A5) adds the auth
                    // cooldown (armed in process_event) so the drain stands
                    // down between attempts instead of storming.
                    | PushOutcome::Failed(FailureReason::Unauthorized)
                    | PushOutcome::Failed(FailureReason::Forbidden)
                    | PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
            );
            if should_ack {
                to_ack.push(cur);
                // gate-11 M1: an acked 401/403 delete / rename-old-path is
                // never replayed (reconciliation has no delete concept).
                if matches!(evt.action, PushAction::Delete)
                    && matches!(
                        outcome,
                        PushOutcome::Failed(FailureReason::Unauthorized)
                            | PushOutcome::Failed(FailureReason::Forbidden)
                    )
                {
                    tracing::warn!(
                        path = %evt.path,
                        "PUSH delete/rename-old-path ACKED under 401/403 and NOT replayed by this daemon version: the server may still hold this path"
                    );
                }
            }
            // WS-A A3: the server took bytes for this path — it is no longer
            // a rejected path (whatever it was rejected for, the content that
            // reached the server now differs).
            if let Some(l) = &self.rejected_ledger {
                if matches!(
                    outcome,
                    PushOutcome::Sent { .. } | PushOutcome::Merged { .. }
                ) {
                    l.clear(&evt.path);
                }
            }
            // v0.3 tray telemetry — increment on Sent (success) or Failed
            // (NetworkExhausted only; auth/conflict outcomes are explicit
            // skip-class, not "failure" for the dashboard's purposes).
            if let Some(tray) = &self.tray_state {
                if let Ok(mut w) = tray.write() {
                    match &outcome {
                        PushOutcome::Sent { .. } => w.inc_uploads_sent(),
                        PushOutcome::Failed(FailureReason::NetworkExhausted { .. })
                        | PushOutcome::Failed(FailureReason::UpgradeRequired { .. }) => {
                            w.inc_uploads_failed()
                        }
                        // WS-A A2: every local I3 refusal is counted.
                        PushOutcome::Skipped(SkipReason::LocalContractViolation { .. }) => {
                            w.inc_pushes_refused_local_i3()
                        }
                        // WS-A A6: every permanent server rejection is counted.
                        PushOutcome::Skipped(SkipReason::ServerRejected { .. }) => {
                            w.inc_pushes_rejected_permanent()
                        }
                        _ => {}
                    }
                }
            }
            out.push((evt, outcome));
        }
        if !to_ack.is_empty() {
            let _ = self.journal.ack_batch(to_ack);
        }

        // Snapshot the journal depth so the tray's "Pending uploads" item
        // reflects what's still queued.
        let pending_after = self.journal.len();
        if let Some(tray) = &self.tray_state {
            if let Ok(mut w) = tray.write() {
                w.set_uploads_pending(pending_after);
                if let Some(l) = &self.rejected_ledger {
                    w.set_rejected_paths(l.len());
                }
            }
        }
        // opfix-vaultsync-dormancy (R1+R3): stamp progress whenever the
        // pipeline DID work this tick: either it processed events, OR the
        // journal is now empty (which means a prior drain caught up). The
        // stamp is a never-failing test that the loop is actually pumping.
        // Stamping on `out.is_empty() && pending_after > 0` would lie about
        // progress on a hung-but-pending pipeline; we deliberately mark only
        // when we observed forward motion this tick OR the backlog is gone.
        if let Some(health) = &self.sync_health {
            if !out.is_empty() || pending_after == 0 {
                health.mark_progress();
            }
            // RC-1 client half (TKT-a38b7c26): stamp the WALL-CLOCK last_sync
            // only when the server actually took bytes this tick (Accepted =>
            // Sent, or Merged). Skips/failures/idle-catch-up are NOT a sync, so
            // the registry heartbeat never reports a fake `last_sync`. This is
            // the honest "last time this subscriber pushed a change upstream".
            let synced = out
                .iter()
                .any(|(_, o)| matches!(o, PushOutcome::Sent { .. } | PushOutcome::Merged { .. }));
            if synced {
                health.mark_synced_now();
            }
        }
        out
    }

    /// Run drain_once on an ADAPTIVE interval until shutdown signal flips to
    /// `true`. When a drain did work (a backlog is being chewed through) the
    /// next tick fires after the short `busy_loop_interval_ms`; when caught up
    /// (no outcomes) it waits the full `loop_interval_ms`. This drains a deep
    /// backlog quickly without busy-spinning while idle.
    /// CS-3 §3.3: run `f` after every drain in `run_loop`.
    pub fn with_drain_hook(mut self, f: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.drain_hook = Some(f);
        self
    }

    pub async fn run_loop(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        loop {
            #[cfg(test)]
            crate::faults::point("drain_loop");
            #[cfg(test)]
            if crate::faults::armed("drain_loop.return") {
                return;
            }
            // Drain one batch.
            let outcomes = self.drain_once().await;
            if let Some(h) = &self.drain_hook {
                h();
            }
            // Backlog present (we did work) → short interval; idle → full interval.
            let interval = if outcomes.is_empty() {
                Duration::from_millis(self.config.loop_interval_ms)
            } else {
                Duration::from_millis(self.config.busy_loop_interval_ms)
            };
            for (evt, outcome) in &outcomes {
                match outcome {
                    PushOutcome::Sent { seq, content_hash } => {
                        tracing::info!(path = %evt.path, seq, hash=%content_hash, "push accepted");
                    }
                    PushOutcome::Merged { .. } => {
                        tracing::info!(path = %evt.path, "push merged");
                    }
                    PushOutcome::ConflictMarkers { .. } => {
                        tracing::warn!(path = %evt.path, "push produced conflict markers");
                    }
                    PushOutcome::Skipped(r) => {
                        tracing::debug!(path = %evt.path, reason=?r, "push skipped");
                    }
                    PushOutcome::Resolved(arm) => {
                        tracing::info!(path = %evt.path, ?arm, "push 409 resolved without a copy; compensating push queued");
                    }
                    PushOutcome::Failed(r) => {
                        tracing::warn!(path = %evt.path, reason=?r, "push failed");
                    }
                }
            }
            // Sleep with cancel.
            tokio::select! {
                _ = tokio::time::sleep(interval) => {},
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        tracing::info!("push_client.run_loop received shutdown");
                        return;
                    }
                }
            }
        }
    }

    async fn process_event(&self, evt: &PushEvent) -> PushOutcome {
        // Pre-HTTP guards (defense-in-depth — also applied at pre-journal).
        // TKT-a3e3ceb1: a chunk pseudo-path that reached the journal is acked
        // as Skipped (never POSTed, never read from disk, never hashed).
        if crate::path_policy::is_chunk_pseudo_path(&evt.path) {
            return PushOutcome::Skipped(SkipReason::ChunkPseudoPath);
        }
        if let PathClassification::Substrate { rule } = classify_path(&evt.path) {
            tracing::warn!(path = %evt.path, rule, "substrate path reached journal — refusing to POST");
            return PushOutcome::Skipped(SkipReason::SubstrateRefused { rule });
        }
        if self.config.managed_payload_excludes
            && crate::file_watcher::is_managed_conflict_artifact(&evt.path)
        {
            tracing::warn!(path = %evt.path, "managed-instance conflict artifact reached journal — refusing to POST");
            return PushOutcome::Skipped(SkipReason::ManagedConflictArtifact);
        }
        if let Some(ext_skip) = check_extension(&evt.path, &self.config.allowed_extensions) {
            return PushOutcome::Skipped(ext_skip);
        }

        let action = match evt.action {
            PushAction::Create => PushApiAction::Create,
            PushAction::Modify => PushApiAction::Modify,
            PushAction::Delete => PushApiAction::Delete,
        };

        // Resolve content. `Some` → use the embedded bytes. `None` (lazy,
        // e.g. enqueued by verify_repair) → read from disk NOW. This read
        // happens AFTER the substrate + extension gates above so we never
        // touch a file we'd only skip. A Delete carries no body. If the file
        // vanished since enqueue (deleted concurrently), skip + ack.
        let content_bytes: Vec<u8> = match &evt.content_bytes {
            Some(bytes) => bytes.clone(),
            None => {
                if matches!(evt.action, PushAction::Delete) {
                    Vec::new()
                } else {
                    let abs = self.vault_root.join(forward_slash_to_path(&evt.path));
                    match std::fs::read(&abs) {
                        Ok(b) => b,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            tracing::info!(
                                path = %evt.path,
                                "push_client: lazy file vanished before push — skip + ack"
                            );
                            return PushOutcome::Skipped(SkipReason::FileVanished);
                        }
                        Err(e) => {
                            tracing::warn!(path = %evt.path, error = %e, "push_client: lazy read failed");
                            return PushOutcome::Failed(FailureReason::NetworkExhausted {
                                last_error: format!("lazy read failed: {e}"),
                            });
                        }
                    }
                }
            }
        };
        // WS-A A2: pre-push I3 check. A NUL byte or invalid UTF-8 in the text
        // lane is refused HERE, with the offset, before any byte is sent: the
        // server would 422 it, and every re-send of the same bytes would 422
        // again. Deletes carry no body.
        if !matches!(evt.action, PushAction::Delete) {
            if let Some(v) = find_text_contract_violation(&content_bytes) {
                tracing::warn!(
                    path = %evt.path,
                    kind = v.kind,
                    offset = v.offset,
                    len = content_bytes.len(),
                    "push refused locally: content violates the text-lane contract (I3) - not sent, skip + ack"
                );
                if let Some(l) = &self.rejected_ledger {
                    if let Err(e) = l.record(
                        &evt.path,
                        &sha256_hex(&content_bytes),
                        crate::rejected_ledger::STATUS_LOCAL_I3,
                        &format!("local I3: {} at byte offset {}", v.kind, v.offset),
                    ) {
                        tracing::error!(path = %evt.path, error = %e, "rejected_ledger: durable write FAILED - acking anyway (I47); the path is re-queued next pass");
                    }
                }
                return PushOutcome::Skipped(SkipReason::LocalContractViolation {
                    kind: v.kind,
                    offset: v.offset,
                });
            }
        }
        let content_b64 = B64.encode(&content_bytes);

        // D2/D3 (v0.4.28): the sha of the bytes we ACTUALLY drained and will
        // POST. NOT `evt.content_sha` - that is ENQUEUE-time, and pushes are
        // lazy (file_watcher sets content_bytes: None; we read at drain time
        // above), so the two can differ if the file changed in between.
        // Deletes carry no body; keep the enqueue-time value ("") so delete
        // shadow semantics are unchanged.
        let drained_sha: String = if matches!(evt.action, PushAction::Delete) {
            evt.content_sha.clone()
        } else {
            sha256_hex(&content_bytes)
        };

        // R2 (TKT-406f6cb3): DRAIN-TIME echo gate. The client never sends bytes
        // whose hash equals the RECEIVED-HASH LEDGER entry for the path
        // (`ShadowStore::received`): the materializer marks it right after it
        // wrote / verified the server's exact bytes, and it is forgotten the
        // moment anything may make "local == server" untrue (just below, before
        // any request leaves the host; on any delete; on soft-delete). Watcher
        // pushes are lazy, so this compares the bytes ACTUALLY drained,
        // independent of how many FS events an inbound write produced or when
        // (one-shot echo guard, TTL, macOS FSEvents flag fan-out, a materialize
        // landing between enqueue and drain). Such a push is at best an
        // idempotent no-op and at worst a stale-base CAS-409 whose "losing"
        // bytes are a stale copy of the RECEIVED file (the 7 MB recorder forks).
        //
        // Not the shadow: the shadow lags the server on purpose (failed align
        // rewrite, non-accepted delete), so a shadow-keyed gate swallowed real
        // reverts (review H1/H2). The ledger is in-memory: after a restart it is
        // empty and the gate fails OPEN. Per-path drain is sequential, so an
        // earlier push of the same path has already forgotten/re-noted the
        // entry before a later event is checked.
        //
        // Scoped to `PushBase::Unknown` (watcher events): reconcile `KnownBase`
        // pushes and the R5 `NoRow` re-create are explicit decisions and are
        // honored verbatim. Deletes carry no body.
        if matches!(evt.base_hash, PushBase::Unknown)
            && !matches!(evt.action, PushAction::Delete)
            && self
                .shadow_store
                .as_ref()
                .and_then(|s| s.received(&evt.path))
                .is_some_and(|got| got == drained_sha)
        {
            tracing::debug!(
                path = %evt.path,
                hash = %drained_sha,
                "push_client: drained bytes == bytes just received from the server - echo, not sent (R2)"
            );
            return PushOutcome::Skipped(SkipReason::IdenticalToServer { hash: drained_sha });
        }
        // R2: this push (or delete) is about to change what the server holds;
        // until a response proves otherwise, local == server is unknown. Keep
        // the generation: the Accepted handler may re-note only if nothing
        // (an SSE soft_delete, a materialize) touched the path meanwhile.
        let push_gen: Option<u64> = self
            .shadow_store
            .as_ref()
            .and_then(|sh| sh.forget_received(&evt.path));

        // I29 (S513, TKT-2dc9a17e): backfill the CAS base from the shadow store.
        //
        // file_watcher emits real-time Create/Modify pushes with base_hash=None —
        // it explicitly delegates base-sourcing to THIS layer (see
        // file_watcher::to_push_event: "the push_client backfills base_hash by
        // reading the materializer index before sending"). That backfill was never
        // implemented: we sent "" for None. The server treats base "" + an
        // existing row as a CAS conflict (sync_routes_p1 _cas_write_note_and_state:
        // `if base_hash == "" && current is not None -> conflict`). So every
        // real-time push of an already-synced note that genuinely diverged 409'd →
        // D4 stash → conflict-copy avalanche on live start, AND a conflict copy on
        // every steady-state local edit to an existing note.
        //
        // The shadow store holds our last-known server hash for the path (D9 seeds
        // it = server on startup for `match` ONLY — never `drift`, S531 fail-closed;
        // we record() it on every accepted push/pull below), so it IS the correct
        // CAS base. Sending it makes the
        // server see base == current → WRITE (operator-ratified local-wins-push-up
        // for a genuine edit); identical content is already a server-side
        // idempotent no-op; and a stale shadow (server truly moved since we synced)
        // still 409s → correctly stashed as a REAL conflict. Pushes that already
        // carry an explicit base (verify_repair::build_modify_push passes the
        // reconcile delta's server_hash) are honored verbatim. A DELETE ALSO has a
        // meaningful base — the last-synced hash of the file being removed — so we
        // shadow-backfill it too (S520, TKT-2c2e9d0f): the prior `Delete => None`
        // sent base_hash="" which the server's delete-CAS refuses whenever a
        // reconcile-state row exists (`base=="" && current!=None → 409`), so EVERY
        // delete of an already-synced note 409'd as ConflictUnrecoverable and was
        // dropped — deletes never propagated. With the shadow base: base==current →
        // server deletes (tombstones); base!=current (server edited since we synced)
        // → 409 → edit-beats-delete, no silent wipe; a never-synced file has no
        // shadow → "" → server no-op. A genuine new file's CREATE still has no
        // shadow → "" → CREATE, unchanged.
        // R4 / F-B3.2 (TKT-989ad5f2): three-state scoping of the I29 backfill.
        // `KnownBase(h)` (reconcile drift) is honored verbatim. `NoRow`
        // (reconcile determined the server has no row) forces a CREATE (base
        // "") and is NEVER shadow-backfilled — the pre-fix code conflated it
        // with `Unknown` under `None` and backfilled a stale shadow hash, which
        // 409'd forever against a row the server does not hold (the perpetual
        // CAS-409 push loop). Only `Unknown` (a real-time watcher event) sources
        // the base from the shadow store.
        let backfilled_base: Option<String> = resolve_backfilled_base(
            &evt.base_hash,
            self.shadow_store.as_ref().and_then(|s| s.get(&evt.path)),
        );

        // R1 (THESEUS AR-002, TKT-166e1c07): declare our last-observed base_seq
        // (proof-of-observation) on EVERY push and delete. `None` when we have
        // no recorded lineage for this path (a create, or a note we never
        // byte-verified) - the fail-closed unknown-lineage signal (R4). We NEVER
        // fabricate or default a seq; the server (flag on) fails the causal gate
        // closed on `None`-against-a-tracked-version and we refetch/merge (R2).
        // Push and delete share this one request path, so both carry it.
        let base_seq: Option<i64> = self.base_seq_store.as_ref().and_then(|s| s.get(&evt.path));

        let req = PushRequest {
            device_id: &self.device_id,
            path: &evt.path,
            content_b64: &content_b64,
            // The server-side CAS base (checked against
            // vault_reconcile_state.fs_hash). Prefer the event's explicit base
            // (reconcile pushes), else the shadow-backfilled base (file_watcher
            // pushes); "" only when we truly have no known base → server CREATEs.
            base_hash: backfilled_base.as_deref().unwrap_or(""),
            base_seq,
            action,
        };

        let mut last_err: Option<String> = None;
        for attempt in 0..self.config.max_retry_attempts {
            // CS-2 §3.3 push gate: custody of every registered state dir,
            // immediately before the ONE call that sends a push or delete.
            // A lost custody sends nothing (the process exits 74).
            if crate::state_io::custody_all().is_err() {
                return PushOutcome::Failed(FailureReason::StateOwnershipLost);
            }
            match self.api.push(&req).await {
                Ok(resp) => {
                    // TKT-8fc0b2a4 (A5): any accepted authenticated response
                    // closes an open auth-failure episode.
                    self.clear_auth_cooldown();
                    // D2 trigger (v0.4.28, B2'): the server ACCEPTED but its
                    // canonical hash differs from what we sent - it
                    // canonicalized (or region-defended) our bytes. NOT keyed
                    // off Merged (M2: PushOutcome::Merged has no materialize
                    // consumer; ack-materialize is a NEW accepted-keyed
                    // behavior). Compat note (corrected, final-review fix
                    // wave): a server that never rewrites bytes on accept
                    // echoes our hash (or omits server_hash), so this stays
                    // false against it - but that is NOT "any real server
                    // today". Today's server legitimately returns
                    // effective_hash != pushed on REGION-DEFENDED accepts
                    // (splices bytes into a protected region we don't have
                    // locally), so needs_align DOES fire there in normal
                    // operation: local-canonicalize-and-verify fails (we
                    // never had the spliced bytes to canonicalize), falls to
                    // the /note fetch fallback, then a GUARDED rewrite
                    // (write_aligned_bytes, including the anti-strip guard
                    // above). That converges the file to the exact state the
                    // pre-D2 daemon only reached indirectly, on its NEXT pull
                    // pass. Deletes have no local file to align.
                    // R3 (TKT-166e1c07): the server's new authoritative version
                    // token for this accepted push. Recorded as our observed
                    // base_seq ONLY on the branches where the local FS is
                    // confirmed to hold the exact accepted bytes (below); never
                    // a local assumption (it comes straight from the response).
                    // The wire field is u64; base_seq is i64 fleet-wide (matches
                    // the server change_seq / NotePayload.change_seq), so cast at
                    // this single boundary (server seqs are well within i64).
                    let server_seq = resp.server_seq.map(|s| s as i64);
                    let needs_align = matches!(resp.status, PushStatus::Accepted)
                        && !matches!(evt.action, PushAction::Delete)
                        && resp
                            .server_hash
                            .as_deref()
                            .is_some_and(|h| h != drained_sha);
                    if needs_align {
                        let server_hash = resp
                            .server_hash
                            .clone()
                            .expect("needs_align checked is_some");
                        self.ack_materialize_back(
                            &evt.path,
                            &content_bytes,
                            &drained_sha,
                            &server_hash,
                            server_seq,
                        )
                        .await;
                    } else if let Some(sh) = &self.shadow_store {
                        // fix/reconcile-server-wins-shadow + D3 (v0.4.28): a
                        // push the server accepts means the canonical server
                        // hash is now known - record it so the reconcile
                        // backstop won't later mistake this just-pushed file
                        // for a stale-pull candidate. D2/D3 reality (this is
                        // the else-of-needs_align branch): Accepted with
                        // server_hash == drained_sha means our pushed bytes
                        // WERE already canonical, so the drained hash IS the
                        // canonical to record; Merged records the server's
                        // returned canonical instead. When needs_align is
                        // true the D2 branch above owns recording (via
                        // ack_materialize_back / write_aligned_bytes), not
                        // this fallback.
                        if let Some(h) = shadow_hash_for_ack(
                            &resp.status,
                            &drained_sha,
                            resp.server_hash.as_deref(),
                            resp.content_hash.as_deref(),
                        ) {
                            sh.record(&evt.path, &h);
                            // R2 (TKT-406f6cb3): an ACCEPTED create/modify whose
                            // canonical is exactly the bytes we sent means the
                            // server now holds them: re-note the ledger so a
                            // later FS event for these same bytes is not
                            // re-sent. Merged / canonicalized / deletes: the
                            // entry stays forgotten. Review M-B: only if the
                            // path's generation is unchanged since this push's
                            // own clear - an SSE soft_delete (or materialize)
                            // that landed while our response was in flight
                            // wins, so a gone file is never re-armed.
                            if matches!(resp.status, PushStatus::Accepted)
                                && !matches!(evt.action, PushAction::Delete)
                                && h == drained_sha
                            {
                                if let Some(g) = push_gen {
                                    sh.note_received_if_unchanged(&evt.path, &drained_sha, g);
                                }
                            }
                        }
                    }
                    // R3 (TKT-166e1c07): record the observed base_seq for the
                    // non-align accept path. The `needs_align` branch records
                    // inside ack_materialize_back AFTER its own byte-verify, so
                    // it is excluded here to avoid recording before the aligned
                    // bytes land.
                    if !needs_align {
                        if let Some(bs) = &self.base_seq_store {
                            match (&resp.status, evt.action) {
                                // Accepted delete: the note is tombstoned; drop
                                // its lineage so a later re-create starts from
                                // unknown lineage (fail-closed), not a stale seq.
                                (PushStatus::Accepted, PushAction::Delete) => bs.remove(&evt.path),
                                // Accepted create/modify on the non-align branch:
                                // the local FS holds EXACTLY the accepted bytes
                                // (== server canonical), so the version is
                                // confirmed materialized (R3). Record the server's
                                // returned token as observed - never a local
                                // assumption. Merged is deliberately excluded: the
                                // server-merged bytes are not on our FS yet, so
                                // recording would violate R3 (converges via pull).
                                (PushStatus::Accepted, _) => {
                                    if let Some(seq) = server_seq {
                                        // ADOPTED: the local FS holds exactly
                                        // the accepted bytes (Finding 1).
                                        bs.record_adopted(&evt.path, seq);
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    return map_response(resp);
                }
                // TKT-8fc0b2a4 (A5): arm the bounded auth cooldown (the
                // drain stands down, probes, resumes); the caller acks the
                // entry per I47 and reconciliation re-derives the edit.
                Err(ApiError::Unauthorized) => {
                    self.arm_auth_cooldown(401, &evt.path, true);
                    return PushOutcome::Failed(FailureReason::Unauthorized);
                }
                // R1: ONLY a 403 the api_client could not classify as a
                // policy reaches here (a policy 403 arrives as `Rejected`
                // below). This arm is the credential path: revoked token.
                Err(ApiError::Forbidden) => {
                    self.arm_auth_cooldown(403, &evt.path, true);
                    return PushOutcome::Failed(FailureReason::Forbidden);
                }
                Err(ApiError::Conflict { expected_hash }) => {
                    // D4 (S511, TKT-2dc9a17e): the local push lost the server CAS
                    // race (409). Before we consume/ack this journal entry (the
                    // caller acks ConflictUnrecoverable), PRESERVE the local bytes
                    // we tried to push as a `.conflict-from-*` sibling, so a local
                    // edit that loses the race is never silently dropped (the
                    // stash floor used to be pull-path-only). Best-effort: a stash
                    // failure is logged and the conflict still surfaces, but we
                    // never block on it. Only stash real content (a Delete carries
                    // none).
                    // R1/R3 (TKT-372e31b2) + C1 (TKT-8aeb9ef1): stash ONLY when
                    // the stash would actually preserve something. See
                    // `pre_stash_decision` - the unconditional form was the
                    // dominant false-conflict generator fleet-wide.
                    let mut resolution =
                        self.pre_stash_on_conflict(&evt.path, &content_bytes, &drained_sha);
                    // R2/R4 (causal gate, TKT-166e1c07): under
                    // NEXUS_FF_SYNC_CONVERGENCE a 409 means our declared base_seq
                    // was unknown (None -> fail-closed, R4) or stale/forged vs the
                    // current head; flag-off it is the base_hash CAS losing. The
                    // contract is the same either way: refetch the current server
                    // version and MERGE, never blind-retry or overwrite. The
                    // losing local bytes are stashed above or still on disk;
                    // now converge the canonical file to the server head
                    // (byte-verified) and learn the fresh observed base_seq (R3).
                    // R1 (TKT-f74edf99): pass the head hash the 409 named so the
                    // refetch can bind the verified receipt to the exact revision
                    // (a body that hashes to some OTHER head is refused).
                    resolution.outcome = self
                        .refetch_and_merge_on_conflict(
                            &evt.path,
                            expected_hash.as_deref(),
                            evt.action,
                        )
                        .await;
                    #[cfg(test)]
                    self.conflict_resolutions
                        .lock()
                        .unwrap()
                        .push(resolution.clone());
                    // C2 (TKT-8aeb9ef1): account the 409 by what happened. Every
                    // value returned here is acked: the content survives at the
                    // canonical path, in the merge or in a copy, so there is no
                    // blind retry.
                    return self.account_conflict(&evt.path, &resolution, expected_hash);
                }
                // S5 (v0.4.28): the server's min-daemon-version gate rejected
                // this daemon (HTTP 426). Fail LOUDLY, arm the drain cooldown,
                // do NOT retry, do NOT ack (the caller leaves UpgradeRequired
                // in the journal so the edit survives the upgrade).
                Err(ApiError::UpgradeRequired { detail }) => {
                    tracing::error!(
                        path = %evt.path,
                        detail = %detail,
                        cooldown_secs = GATE_COOLDOWN_SECS,
                        "SERVER MIN-DAEMON-VERSION GATE rejected this daemon (HTTP 426). \
                         This daemon is below the server's NEXUS_SYNC_MIN_DAEMON_VERSION. \
                         Standing down all pushes for the cooldown window; upgrade the daemon binary."
                    );
                    self.arm_gate_cooldown(Duration::from_secs(GATE_COOLDOWN_SECS));
                    return PushOutcome::Failed(FailureReason::UpgradeRequired { detail });
                }
                // HTTP 400 = permanent reject (e.g. path excluded by V9 baseline
                // scope filter). Skip + ack so it never retry-storms (S481).
                // HTTP 422 = permanent reject too (D4/M5a, v0.4.28): the Piece 1
                // server 422s non-UTF-8 / NUL content; re-sending the same bytes
                // can never succeed. Before this arm, 422 fell into the generic
                // transient arm -> 5 retries -> NetworkExhausted -> NOT acked ->
                // journal-wedged, retried every drain tick forever.
                // WS-A A1 (TKT-17fc22e5 / TKT-8fc0b2a4): the server names the
                // cause in its body on every 400/422; it is carried here as
                // `reason=` so a permanent rejection is never silent again
                // (Trinity: 215 reason-less lines/day for 3 paths).
                // R1: a POLICY 403 (read-only / shadow-mode subscriber) lands
                // here with status 403: WARN with the server's reason, ledger
                // the bytes, skip + ack. The auth cooldown is NOT touched.
                Err(ApiError::Rejected { status, detail }) => {
                    tracing::warn!(
                        path = %evt.path,
                        status,
                        reason = %detail,
                        "push rejected permanently (HTTP {status}) - skip + ack, no retry"
                    );
                    // WS-A A3: bind the rejection to the exact bytes so the
                    // reconciliation backstop stops re-queueing them. ORDER
                    // (AR-015): server response -> ledger row written DURABLY
                    // (this call persists atomically before returning) -> the
                    // caller (drain_once) acks the journal cursor. A failed
                    // write is an ERROR and the entry is still acked: I47
                    // requires the ack, and the path simply re-queues next
                    // pass (the pre-existing behaviour, not a storm).
                    if let Some(l) = &self.rejected_ledger {
                        if let Err(e) = l.record(&evt.path, &drained_sha, status, &detail) {
                            tracing::error!(path = %evt.path, status, error = %e, "rejected_ledger: durable write FAILED - acking anyway (I47); the path is re-queued next pass");
                        }
                    }
                    return PushOutcome::Skipped(SkipReason::ServerRejected { status, detail });
                }
                Err(e) => {
                    last_err = Some(e.to_string());
                    let backoff = compute_backoff(
                        attempt,
                        self.config.initial_backoff_ms,
                        self.config.max_backoff_ms,
                    );
                    tracing::debug!(
                        path = %evt.path,
                        attempt,
                        backoff_ms = backoff,
                        err = %last_err.as_deref().unwrap_or(""),
                        "push retry"
                    );
                    tokio::time::sleep(Duration::from_millis(backoff)).await;
                }
            }
        }
        PushOutcome::Failed(FailureReason::NetworkExhausted {
            last_error: last_err.unwrap_or_else(|| "unknown".to_string()),
        })
    }

    /// R1/R3 (TKT-372e31b2): would a `.conflict-from-*` stash of `pushed_bytes`
    /// actually PRESERVE anything?
    ///
    /// The D4 pre-stash above used to be unconditional, and that made it the
    /// dominant false-conflict generator in the fleet (16,086 forks measured
    /// 2026-07-29; ~430 on link alone, all from one device uuid). The reason is
    /// structural, not incidental:
    ///
    /// * file_watcher pushes are LAZY - it hashes the body but embeds nothing
    ///   (`to_push_event`: `content_bytes: None`), so `process_event` reads the
    ///   bytes off disk at DRAIN time.
    /// * Therefore, on a 409, `pushed_bytes` is normally byte-for-byte the live
    ///   canonical file. The "losing revision" we preserved was the winning
    ///   revision, still sitting at its own path. The fork preserved nothing and
    ///   the operator got one junk sibling per local-bytes-change - which for a
    ///   nonce-per-rewrite file like `_sync/canary-<host>.md` is one per session.
    /// * Field corroboration (2026-07-29 Convergence operation): "the 'losing'
    ///   bytes stashed to `conflict-from-*` are byte-identical to local".
    ///
    /// So: stash iff the canonical path does not PRESERVE the pushed bytes (or
    /// the file is gone / unreadable, in which case the bytes exist nowhere else
    /// and MUST be preserved - that is the genuine D4 case).
    ///
    /// C1 (TKT-8aeb9ef1): "preserved" is wider than "identical". An append-only
    /// file usually grows while its multi-megabyte upload is in flight; the
    /// pushed bytes are then an exact beginning of the live file and a copy is
    /// redundant. The test is raw `starts_with`: no newline or encoding
    /// tolerance, so any other difference still mints the copy. It applies only
    /// where the append arms run (`Materializer::append_arms_active`) and only
    /// if the materializer writes the very file read here; otherwise the test
    /// is plain inequality, as before.
    ///
    /// Accepted race (spec 4.1): a local rewrite that lands between this read
    /// and the materializer's locked read supersedes the snapshot uncopied. It
    /// is the same host's newer edit of the same file.
    ///
    /// Why skipping is safe (no silent loss, I-83 holds). With L the on-disk
    /// bytes, the pushed bytes are L or a prefix of L.
    /// The only thing that can destroy those bytes afterwards is the
    /// `refetch_and_merge_on_conflict` materialize below, and every branch of it
    /// preserves them (re-verified against the v0.4.36 rewrite of that path —
    /// receipt recording, TKT-f74edf99, writes stores, never the FS):
    ///
    /// | materializer decision | outcome for the bytes |
    /// | --- | --- |
    /// | `Conflict` (R4/R5) | stashes the CURRENT local bytes L BEFORE overwriting |
    /// | `PreserveLocalEdit` (R2, incl. the causal arm) | no overwrite at all |
    /// | `PullClean` (R3) | local == last-synced shadow, so the bytes were never a local edit |
    /// | `Noop` / `AlignedToCanonical` (R1/D1) | content-identical by definition |
    /// | `Wrote` over a local line-prefix of the head (TKT-ddff1877) | the head contains every byte of L |
    /// | `GuardPreserveLocalPushUp` (anti-strip ARM 1, TKT-989ad5f2) | local preserved + compensating push |
    /// | `AppendPreservedPushUp` (append ARM A, TKT-ddff1877) | local preserved (head is a line-prefix of it) + compensating push |
    /// | `Merged` (append ARM B, TKT-ddff1877) | local rewritten to base+server_tail+local_tail (superset of both) + compensating push |
    /// | `ShadowScopeSuspect` / `ConflictStormBreakerOpen` | whole write refused, local untouched |
    /// | terminal 409+404 (R5 F-B3.3, TKT-989ad5f2) | no local write; stores cleared + CREATE re-enqueued, bytes stay at the canonical path |
    /// | no materializer wired, or the refetch failed | returns before any write |
    ///
    /// i.e. the overwrite-time stash inside the materializer is the real floor;
    /// this pre-stash is only needed for bytes that are NOT at their canonical
    /// path, and that is exactly the condition tested here.
    fn pre_stash_decision(&self, wire_path: &str, pushed_bytes: &[u8]) -> PreStashDecision {
        // A Delete carries no content.
        if pushed_bytes.is_empty() {
            return PreStashDecision::NotNeeded;
        }
        let abs = self.vault_root.join(forward_slash_to_path(wire_path));
        match std::fs::read(&abs) {
            Ok(on_disk) if on_disk == pushed_bytes => PreStashDecision::NotNeeded,
            Ok(on_disk)
                if self.append_arms_active_for(wire_path) && on_disk.starts_with(pushed_bytes) =>
            {
                PreStashDecision::PrefixOfCanonical {
                    on_disk_len: on_disk.len(),
                }
            }
            // Different bytes, or missing / unreadable: these bytes may exist
            // ONLY in the journal event (the genuine S511 D4 case).
            Ok(_) | Err(_) => PreStashDecision::Preserve,
        }
    }

    /// The materializer, if its Live target for `wire_path` is the file this
    /// client pushes. The daemon hands ONE materializer, rooted at the primary
    /// root, to every root's client; for a secondary root its outcomes describe
    /// another file, so neither C1 nor C2 may rely on them.
    fn materializer_for(&self, wire_path: &str) -> Option<&crate::materializer::Materializer> {
        let abs = self.vault_root.join(forward_slash_to_path(wire_path));
        self.materializer
            .as_ref()
            .filter(|m| m.live_path_for(wire_path) == abs)
    }

    /// C1 gate: exactly the gate under which the materializer's append arms run.
    fn append_arms_active_for(&self, wire_path: &str) -> bool {
        self.materializer_for(wire_path)
            .is_some_and(|m| m.append_arms_active())
    }

    /// Preserve the pushed bytes of a 409 unless the canonical file already
    /// does, and report which of the two happened.
    fn pre_stash_on_conflict(
        &self,
        wire_path: &str,
        pushed_bytes: &[u8],
        pushed_sha256: &str,
    ) -> ConflictResolution {
        let mut resolution = ConflictResolution::default();
        match self.pre_stash_decision(wire_path, pushed_bytes) {
            PreStashDecision::NotNeeded => {}
            PreStashDecision::PrefixOfCanonical { on_disk_len } => {
                // The ONLY record of the suppressed snapshot (lazy events
                // journal no body): acceptance check AC-2 re-derives
                // preservation from these fields.
                tracing::info!(
                    path = %wire_path,
                    pushed_len = pushed_bytes.len(),
                    pushed_sha256 = %pushed_sha256,
                    on_disk_len,
                    "CAS-409: pushed bytes are a prefix of the canonical file — no pre-stash (TKT-8aeb9ef1 C1)"
                );
                resolution.pre_stash_suppressed =
                    Some((pushed_bytes.len(), pushed_sha256.to_string()));
            }
            PreStashDecision::Preserve => {
                resolution.pre_stash = self.stash_local_on_conflict(wire_path, pushed_bytes);
                resolution.pre_stash_failed = resolution.pre_stash.is_none();
            }
        }
        resolution
    }

    /// C2 (TKT-8aeb9ef1): the push outcome of a 409. Gated on Live mode alone,
    /// NOT on `VAULT_SYNC_APPEND_ARMS`: this is accounting, and in Live mode a
    /// `Wrote` is a genuine vault outcome whatever the switch says. So the
    /// switch restores the pre-C1 WRITE behaviour but keeps these outcome names;
    /// only a binary rollback restores the old names.
    fn account_conflict(
        &self,
        wire_path: &str,
        resolution: &ConflictResolution,
        expected_hash: Option<String>,
    ) -> PushOutcome {
        use crate::materializer::{MaterializeOutcome as M, SkipReason as S};
        let live = self
            .materializer_for(wire_path)
            .is_some_and(|m| m.is_live());
        if live
            && matches!(
                &resolution.outcome,
                Some(
                    M::IntegrityFailed { .. }
                        | M::Merged {
                            enqueued_push: false,
                            ..
                        }
                        | M::Skipped(
                            S::AppendPreservedPushUp {
                                enqueued_push: false
                            } | S::GuardPreserveLocalPushUp {
                                enqueued_push: false
                            }
                        )
                )
            )
        {
            tracing::warn!(
                path = %wire_path,
                outcome = ?resolution.outcome,
                "push 409 NOT resolved: integrity check failed or the compensating push could not be queued"
            );
        }
        let out = conflict_push_outcome(live, resolution, expected_hash);
        tracing::debug!(
            path = %wire_path,
            live,
            outcome = ?out,
            pre_stash_minted = resolution.pre_stash.is_some(),
            pre_stash_suppressed = resolution.pre_stash_suppressed.is_some(),
            "push 409 accounted (TKT-8aeb9ef1 C2)"
        );
        out
    }

    /// D4 (S511, TKT-2dc9a17e): preserve the local bytes that lost a server
    /// CAS-409 race as a `<stem>.conflict-from-<device>-<seq>.md` sibling,
    /// BEFORE the journal entry is acked/consumed, so a losing local edit is
    /// never silently dropped. `change_seq` is unknown on a bare 409 (we only
    /// get `expected_hash`), so the stash uses `0`; the conflict copy is then
    /// excluded from sync by name (D5) and surfaced in the tray count.
    /// Best-effort: any stash error is logged, never fatal (the conflict is
    /// still surfaced to the caller).
    /// Returns the copy's path, or `None` if it could not be written.
    fn stash_local_on_conflict(&self, wire_path: &str, local_bytes: &[u8]) -> Option<PathBuf> {
        let stasher = crate::conflict_stash::ConflictStash::new(
            self.vault_root.clone(),
            crate::conflict_stash::ConflictPolicy::NewerWins,
        )
        .with_quarantine(self.stash_quarantine_dir.clone());
        // R2(a): the quarantine manifest records the server seq we last
        // observed for the path; the in-vault name keeps lsn 0 (unchanged).
        let observed_seq = self.base_seq_store.as_ref().and_then(|s| s.get(wire_path));
        match stasher.write_stash_with_server_seq(
            wire_path,
            local_bytes,
            &self.device_id,
            0,
            observed_seq,
        ) {
            Ok(stash) => {
                tracing::warn!(
                    path = %wire_path,
                    stash = %stash.display(),
                    "push_client: CAS-409 conflict, stashed losing local bytes before ack (S511 D4)"
                );
                Some(stash)
            }
            Err(e) => {
                tracing::warn!(
                    path = %wire_path,
                    error = ?e,
                    "push_client: CAS-409 conflict stash FAILED, local bytes may be at risk"
                );
                None
            }
        }
    }

    /// D2 (v0.4.28, B2'): ack-materialize-back. The server accepted our push
    /// but stored DIFFERENT canonical bytes (server_hash != sha of the
    /// drained bytes). Rewrite the local file to the canonical form so the
    /// next pass is a byte-exact no-op instead of a one-pass drift.
    ///
    /// * Byte source (B2'b, option i - chosen): canonicalize the drained
    ///   bytes locally and VERIFY sha256(local_canonical) == server_hash.
    ///   Unverified local canonicalization is banned - it would itself be a
    ///   new unstable-hash family member. On mismatch (dual-implementation
    ///   drift, or a region-defense splice added bytes we don't have) fetch
    ///   GET /note and use the served bytes, whose sha is verified against
    ///   the payload's advertised hash (self-consistent by server S3).
    /// * Guard + ordering live in `Materializer::write_aligned_bytes` (B2'a
    ///   pre-rewrite re-read; B2'c rewrite-first-shadow-second).
    /// * On SkippedConcurrentEdit we STILL record server_hash: it is
    ///   factually the server's current canonical, it classifies the local
    ///   edit as PUSH on the next reconcile pass, and it is the CAS base the
    ///   already-pending push of that edit needs to be accepted (without it,
    ///   push2 backfills a stale base and 409-stashes the user's edit).
    /// * On rewrite FAILURE we record NOTHING: shadow stays stale -> next
    ///   pass classifies PULL - the fail-closed direction (recording would
    ///   arm the shadow==server phantom-push-per-pass trap).
    /// * Never returns an error: every failure degrades to "converge on the
    ///   next reconcile pass" and the push outcome stays what the server said.
    async fn ack_materialize_back(
        &self,
        path: &str,
        drained_bytes: &[u8],
        drained_sha: &str,
        server_hash: &str,
        server_seq: Option<i64>,
    ) {
        let Some(mat) = &self.materializer else {
            // No write machinery wired: record NOTHING. Recording server_hash
            // here would be the INVERSE of what it looks like at first glance:
            // the local file still holds the drained (pre-canonicalization)
            // bytes, which diverge from server_hash. If we set
            // shadow == server_hash while local != server_hash, the next
            // reconcile pass's decide() sees shadow_eq_server == true and
            // local_eq_server == false -> Decision::PreserveLocalEdit, i.e. it
            // classifies this as a genuine LOCAL EDIT and pushes the stale
            // drained bytes back UP - the opposite of convergence. Leaving the
            // shadow at its prior (stale, pre-push) value means the next pass
            // instead sees shadow_present with shadow != server (server moved)
            // and, per R3/R5, resolves to a PULL (or conflict-then-pull),
            // which is what actually converges the local file to the server's
            // canonical bytes. Production always wires the materializer (see
            // lib.rs); this arm is unreachable there but must not mislead.
            tracing::info!(
                path,
                "D2: server canonicalized push but no materializer wired - shadow left stale (fail-closed), pull converges next pass"
            );
            return;
        };

        // B2'b: local canonicalize + verify, else /note fetch fallback.
        let canonical: Vec<u8> = match crate::canonical_form::canonicalize_bytes(drained_bytes) {
            Ok(local_canon) if sha256_hex(local_canon.as_bytes()) == server_hash => {
                local_canon.into_bytes()
            }
            _ => {
                match self.api.fetch_note(path).await {
                    Ok(payload) => {
                        let bytes = payload.enriched_body.unwrap_or(payload.body).into_bytes();
                        let fetched_sha = sha256_hex(&bytes);
                        if fetched_sha != payload.sha256 {
                            tracing::warn!(
                                path,
                                advertised = %payload.sha256,
                                actual = %fetched_sha,
                                "D2: /note served bytes do not hash to the advertised sha - skipping ack-materialize (pull converges next pass)"
                            );
                            return; // shadow stays stale -> PULL (fail-closed)
                        }
                        if fetched_sha != server_hash {
                            // The server moved again since our push; its
                            // CURRENT canonical is authoritative.
                            tracing::debug!(
                                path,
                                "D2: server advanced past our push - aligning to its current canonical"
                            );
                        }
                        bytes
                    }
                    Err(e) => {
                        tracing::warn!(
                            path,
                            error = %e,
                            "D2: /note fetch fallback failed - skipping ack-materialize (shadow stays stale, pull converges next pass)"
                        );
                        return;
                    }
                }
            }
        };
        let canonical_sha = sha256_hex(&canonical);

        match mat.write_aligned_bytes(path, &canonical, &canonical_sha, drained_sha) {
            Ok(crate::materializer::AlignOutcome::Rewrote { .. }) => {
                // Rewrite happened FIRST; write_aligned_bytes recorded the
                // shadow SECOND (B2'c). B2'd: update the shared enqueue-dedup
                // so a later touch event past the echo TTL is suppressed by
                // the watcher's layer-2 dedup.
                if let Some(map) = &self.enqueued_hashes {
                    if let Ok(mut m) = map.lock() {
                        // Key-scheme note: the watcher's own enqueued_hashes
                        // keys are already NFC+forward-slash (normalize_event
                        // -> normalize_path -> canonical_sync_path). Re-applying
                        // canonical_sync_path here is therefore idempotent — it
                        // does not double-canonicalize, it just guarantees this
                        // writer (push_client, not the watcher) agrees on the
                        // same key form so the two producers never diverge.
                        m.insert(
                            crate::sync_shadow::canonical_sync_path(path),
                            canonical_sha.clone(),
                        );
                    }
                }
                // R3 (TKT-166e1c07): the server-canonical bytes (pre-verified to
                // hash to server_hash) were atomically materialized on the local
                // FS by write_aligned_bytes, so the exact version is now confirmed
                // present. Record the server's returned token as observed. This is
                // the ONLY align-path arm that records base_seq: SkippedConcurrentEdit
                // leaves a NEWER local edit on the FS (server bytes NOT materialized),
                // and the error/other arms did not write, so both stay unobserved
                // (fail-closed - the next push declares base_seq=null and refetches).
                if let (Some(bs), Some(seq)) = (&self.base_seq_store, server_seq) {
                    // ADOPTED: write_aligned_bytes byte-verified the canonical
                    // bytes onto the local FS (Finding 1).
                    bs.record_adopted(path, seq);
                }
                tracing::info!(
                    path,
                    sha = %canonical_sha,
                    "D2: ack-materialize-back rewrote local to server canonical"
                );
            }
            Ok(crate::materializer::AlignOutcome::SkippedConcurrentEdit { current_sha }) => {
                // Ambiguity-resolution #1 (T6 deliberately does NOT record on
                // skip; the caller must): the shadow MUST advance to the
                // server's current canonical here even though the rewrite
                // was skipped. It is load-bearing for the already-pending
                // push of the user's mid-flight edit - that push backfills
                // its CAS base from this shadow entry (I29), so leaving it
                // stale would 409-stash the user's own edit against itself.
                if let Some(sh) = &self.shadow_store {
                    sh.record(path, server_hash);
                }
                tracing::info!(
                    path,
                    current = %current_sha,
                    "D2: concurrent edit detected (B2'a) - rewrite SKIPPED, shadow=server, pending push converges"
                );
            }
            Ok(other) => {
                tracing::info!(path, outcome = ?other, "D2: ack-materialize skipped");
            }
            Err(e) => {
                tracing::warn!(
                    path,
                    error = %e,
                    "D2: ack-materialize rewrite FAILED - shadow left stale (pull converges next pass, B2'c fail-closed)"
                );
            }
        }
    }

    /// R2/R4 (TKT-166e1c07): on a causal-gate / CAS 409, refetch the current
    /// server version and materialize it locally (byte-verified) so the daemon
    /// converges to the server head AND learns the fresh observed base_seq. The
    /// observed seq is recorded by the materializer ONLY after the exact bytes
    /// land + verify (R3), and only from the server response's `change_seq`
    /// (never a local assumption). Never blind-retries and never overwrites an
    /// unobserved local edit: the losing local bytes are stashed by the caller
    /// BEFORE this runs, unless the canonical file preserves them (C1).
    /// Best-effort and fail-honest: with no materializer wired, or on a
    /// fetch/materialize error, convergence falls to the next reconcile pull and
    /// the conflict is still surfaced to the accounting layer (R6). Returns the
    /// materializer's outcome, `None` when it produced none.
    async fn refetch_and_merge_on_conflict(
        &self,
        path: &str,
        expected_head_hash: Option<&str>,
        action: PushAction,
    ) -> Option<crate::materializer::MaterializeOutcome> {
        let Some(mat) = &self.materializer else {
            tracing::info!(
                path,
                "409 refetch/merge: no materializer wired - conflict surfaced, pull converges next pass"
            );
            return None;
        };
        match self.api.fetch_note(path).await {
            Ok(payload) => {
                // R1 (TKT-f74edf99): verify the refetched body and record the
                // baseline ONLY via a verified receipt. This runs INDEPENDENTLY
                // of the merge direction below, so a divergent note whose local
                // edit is PRESERVED (R2) still earns its baseline from the
                // verified server OBSERVATION — the client half of the certified
                // deadlock. The baseline never comes from the preserve branch
                // firing (R2) nor from a bare number (forbidden): only from a
                // body whose hash matched the revision the server named.
                let receipt = self.record_verified_receipt(path, &payload, expected_head_hash);
                // R5 (TKT-f74edf99): thread the REAL server change_seq so any
                // conflict stash minted during the merge is named
                // deterministically (never the -0-NN hardwire).
                let change_seq = payload.change_seq.unwrap_or(0).max(0) as u64;
                match mat.write_with_change_seq(&payload, change_seq) {
                    // R3 (TKT-f74edf99): state what ACTUALLY happened. The prior
                    // line claimed "observed base_seq recorded post-verify"
                    // UNCONDITIONALLY, including on Skipped(LocalEditPreserved)
                    // where nothing was recorded — a false all-clear. Report the
                    // receipt result and the materialize outcome, truthfully.
                    Ok(outcome) => {
                        match &receipt {
                            ReceiptOutcome::Recorded { seq } => tracing::info!(
                                path,
                                ?outcome,
                                base_seq = seq,
                                "409 refetch/merge: VERIFIED read-receipt recorded (retry authorised); merge outcome as shown (R1/R3)"
                            ),
                            ReceiptOutcome::VerifyFailed => tracing::warn!(
                                path,
                                ?outcome,
                                "409 refetch/merge: refetched body FAILED hash verification - NO baseline recorded (fail-closed); pull converges next pass (R1/R3)"
                            ),
                            ReceiptOutcome::Unverifiable => tracing::warn!(
                                path,
                                ?outcome,
                                "409 refetch/merge: server omitted revision seq / enriched body - NO baseline recorded (fail-closed) (R1/R3)"
                            ),
                        }
                        Some(outcome)
                    }
                    Err(e) => {
                        tracing::warn!(
                            path,
                            error = %e,
                            "409 refetch/merge: materialize failed - pull converges next reconcile pass"
                        );
                        None
                    }
                }
            }
            Err(ApiError::NotFound(_)) => {
                // R5 / F-B3.3 terminal 409+404 (TKT-989ad5f2): our push lost the
                // CAS (409) AND the refetch shows the server has NO row (404).
                // The losing local bytes are stashed by the caller or still at
                // the canonical path (never dropped). Resolve EXPLICITLY —
                // never a silent drop-and-requeue that re-drifts and re-409s
                // every pass:
                //   1. Clear the stale shadow + lineage (fail-closed, R4).
                //   2. Per tombstone: a DELETE that 404s is already gone
                //      server-side -> accept-delete. A CREATE/MODIFY has NO
                //      local delete intent (no tombstone) + no server row -> a
                //      CREATE (content preserved, re-created on the server),
                //      NEVER a local delete.
                if let Some(sh) = &self.shadow_store {
                    sh.remove(path);
                }
                if let Some(bs) = &self.base_seq_store {
                    bs.remove(path);
                }
                // R1 (TKT-f74edf99): drop any stale verified receipt too, so a
                // later re-create earns a fresh baseline from a verified
                // observation rather than a stale seq (fail-closed, R4).
                if let Some(rs) = &self.read_receipt_store {
                    rs.remove(path);
                }
                match action {
                    PushAction::Delete => {
                        tracing::info!(
                            path,
                            "terminal 409+404 (R5 F-B3.3): DELETE accepted - server already has no row; shadow+lineage cleared"
                        );
                    }
                    PushAction::Create | PushAction::Modify => {
                        let enqueued = self.enqueue_recreate_after_terminal_404(path).await;
                        tracing::info!(
                            path,
                            enqueued,
                            "terminal 409+404 (R5 F-B3.3): no server row + no tombstone -> enqueued CREATE (content preserved, never a local delete)"
                        );
                    }
                }
                None
            }
            Err(e) => {
                tracing::warn!(
                    path,
                    error = %e,
                    "409 refetch/merge: refetch failed - pull converges next reconcile pass"
                );
                None
            }
        }
    }

    /// R1 (TKT-f74edf99): the single verified-receipt choke point. Given a
    /// refetched server `payload` and the hash the 409 named as the expected
    /// head, byte-verify the body via [`verify_receipt`] and — ONLY on a match —
    /// record the durable receipt AND the wire baseline (`base_seq`). Returns
    /// what happened so the caller logs truthfully (R3) and tests assert without
    /// capturing logs. On any verification failure NOTHING is recorded: a
    /// baseline is never minted from a bare number or an unverified body.
    fn record_verified_receipt(
        &self,
        path: &str,
        payload: &NotePayload,
        expected_head_hash: Option<&str>,
    ) -> ReceiptOutcome {
        // The server sends the EXACT bytes it hashed as `enriched_body` (S486);
        // that is the only thing we can verify the declared sha against. A server
        // that omits it cannot authorise a baseline (fail-closed).
        let Some(body) = payload.enriched_body.as_deref() else {
            return ReceiptOutcome::Unverifiable;
        };
        match verify_receipt(
            body.as_bytes(),
            &payload.sha256,
            expected_head_hash,
            payload.change_seq,
        ) {
            Some(receipt) => {
                let seq = receipt.revision_seq;
                // Durable proof of HOW this baseline was earned.
                if let Some(rs) = &self.read_receipt_store {
                    rs.record_verified(path, receipt);
                }
                // The verified receipt is the ONLY thing that authorises the
                // wire baseline (R1). Recorded here, off the preserve branch.
                // OBSERVED provenance (TKT-372e31b2 Finding 1): the receipt
                // proves we SAW this server version, not that the local file
                // ever held its bytes — so it feeds the wire declaration but
                // must never enable the materializer's causal-preserve arm
                // (which would otherwise see incoming == observed on the very
                // merge this 409 triggers and swallow true conflicts).
                if let Some(bs) = &self.base_seq_store {
                    bs.record_observed(path, seq);
                }
                ReceiptOutcome::Recorded { seq }
            }
            None if payload.change_seq.is_none() => ReceiptOutcome::Unverifiable,
            None => ReceiptOutcome::VerifyFailed,
        }
    }

    /// R5 / F-B3.3 (TKT-989ad5f2): after a terminal 409+404 on a create/modify
    /// with no server row and no local delete intent, enqueue an explicit CREATE
    /// so the locally-preserved content is re-created on the server rather than
    /// silently dropped-and-requeued. Base `NoRow` -> the server CREATEs (never
    /// backfilled). A LAZY ref (`content_bytes: None`) — push_client reads the
    /// local file at drain time, so the content is exactly what is on disk.
    /// Returns true iff the append succeeded. Best-effort: a failure is logged,
    /// the conflict is still surfaced, and the next reconcile pass retries.
    async fn enqueue_recreate_after_terminal_404(&self, path: &str) -> bool {
        // Only re-create if the file is still on disk (it usually is: a push
        // never deletes local). If it is gone, there is nothing to re-create.
        let abs = self.vault_root.join(forward_slash_to_path(path));
        let local_sha = match std::fs::read(&abs) {
            Ok(bytes) => sha256_hex(&bytes),
            Err(_) => {
                tracing::info!(
                    path,
                    "terminal 409+404 (R5): local file absent - nothing to re-create"
                );
                return false;
            }
        };
        let evt = PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: new_event_id(),
            path: path.to_string(),
            action: PushAction::Create,
            base_hash: PushBase::NoRow,
            content_sha: local_sha,
            content_bytes: None,
            queued_at: chrono::Utc::now(),
            device_id: self.device_id.clone(),
        };
        match self.journal.append(evt) {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(path, error = %e, "terminal 409+404 (R5): re-create append failed");
                false
            }
        }
    }
}

/// R1/R3 (TKT-f74edf99): outcome of the verified read-receipt step, returned so
/// the caller can log TRUTHFULLY (R3) and tests can assert without capturing
/// tracing output.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ReceiptOutcome {
    /// The refetched body byte-verified against the revision the server named;
    /// a durable receipt + the wire baseline were recorded. The retry is now
    /// authorised to declare `seq`.
    Recorded { seq: i64 },
    /// The refetched body FAILED hash verification (or the server named a
    /// different head): NOTHING recorded (fail-closed). Never a forged baseline.
    VerifyFailed,
    /// The server omitted a revision seq (pre-R7b) or an enriched body, so no
    /// baseline can be authorised: NOTHING recorded (fail-closed).
    Unverifiable,
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

/// C2 (TKT-8aeb9ef1): map one 409 resolution to its push outcome. PURE and
/// exhaustive on purpose: a new materializer outcome must be classified here.
///
/// A minted copy, or a needed copy that could not be written, is always a
/// conflict, whatever the materializer did next. Outside Live mode every row
/// keeps the old name: a `Wrote` there converged the shadow tree, not the vault.
fn conflict_push_outcome(
    live: bool,
    resolution: &ConflictResolution,
    expected_hash: Option<String>,
) -> PushOutcome {
    use crate::materializer::{MaterializeOutcome as M, SkipReason as S};
    let unrecoverable = PushOutcome::Failed(FailureReason::ConflictUnrecoverable { expected_hash });
    if !live || resolution.pre_stash.is_some() || resolution.pre_stash_failed {
        return unrecoverable;
    }
    let Some(outcome) = &resolution.outcome else {
        return unrecoverable;
    };
    match outcome {
        M::Wrote { .. } | M::AlignedToCanonical { .. } => {
            PushOutcome::Skipped(SkipReason::ConvergedToServer)
        }
        M::Merged {
            enqueued_push: true,
            ..
        } => PushOutcome::Resolved(ResolvedArm::AppendArmB),
        M::Merged {
            enqueued_push: false,
            ..
        }
        | M::Stashed { .. }
        | M::IntegrityFailed { .. } => unrecoverable,
        M::Skipped(reason) => match reason {
            S::IdenticalToLocal => PushOutcome::Skipped(SkipReason::AlreadyOnServer),
            S::AppendPreservedPushUp {
                enqueued_push: true,
            } => PushOutcome::Resolved(ResolvedArm::AppendArmA),
            S::GuardPreserveLocalPushUp {
                enqueued_push: true,
            } => PushOutcome::Resolved(ResolvedArm::AntiStripArm1),
            S::AppendPreservedPushUp {
                enqueued_push: false,
            }
            | S::GuardPreserveLocalPushUp {
                enqueued_push: false,
            }
            | S::LocalEditPreserved
            | S::ConflictStormBreakerOpen
            | S::ShadowScopeSuspect
            | S::DisabledMode
            | S::SubstrateRefused { .. }
            | S::ChunkPseudoPath => unrecoverable,
        },
    }
}

/// R4 / F-B3.2 (TKT-989ad5f2): resolve the wire CAS base for a push from its
/// three-state `PushBase` and the shadow-store hash for the path. PURE +
/// table-tested. The I29 shadow backfill applies ONLY to `Unknown` (watcher
/// events); `KnownBase` is honored verbatim and `NoRow` forces a CREATE (base
/// "") and is NEVER backfilled — the pre-fix code conflated `NoRow` and
/// `Unknown` under `None` and backfilled a stale shadow hash onto a path the
/// server has no row for (the perpetual CAS-409 push loop). `None` return means
/// "no known base" -> the caller sends "".
fn resolve_backfilled_base(base: &PushBase, shadow: Option<String>) -> Option<String> {
    match base {
        PushBase::KnownBase(b) => Some(b.clone()),
        PushBase::NoRow => Some(String::new()),
        PushBase::Unknown => shadow,
    }
}

/// Decide which hash (if any) to record into the ShadowStore for a push the
/// server acked. Pure + table-tested.
///
/// * `Accepted` (D3, v0.4.28) → record the SERVER's canonical hash
///   (`server_hash`, falling back to `content_hash`, then `local_sha` for
///   pre-Piece-1 servers that omit both). The Piece 1 server may have
///   CANONICALIZED (or region-defended) what we sent, so the local sha is no
///   longer guaranteed to be the canonical; recording it unconditionally was
///   step 3 of the B1' eternal push/pull alternation (push_client.rs:656 in
///   v0.4.27). With this change an idempotent accept of raw CRLF bytes
///   records the canonical hash, so the next reconcile pass classifies the
///   file as PULL (→ the D1 alignment rewrite) instead of ping-ponging.
/// * `Merged` → the server merged a concurrent edit; record its returned
///   canonical (`server_hash` → `content_hash` → `local_sha`). Unchanged.
/// * `ConflictMarkers` / `Error` → no clean canonical was established →
///   record nothing. Unchanged.
fn shadow_hash_for_ack(
    status: &PushStatus,
    local_sha: &str,
    server_hash: Option<&str>,
    content_hash: Option<&str>,
) -> Option<String> {
    match status {
        PushStatus::Accepted | PushStatus::Merged => Some(
            server_hash
                .or(content_hash)
                .unwrap_or(local_sha)
                .to_string(),
        ),
        PushStatus::ConflictMarkers | PushStatus::Error => None,
    }
}

fn map_response(resp: PushResponse) -> PushOutcome {
    match resp.status {
        PushStatus::Accepted => PushOutcome::Sent {
            seq: resp.seq.unwrap_or(0),
            content_hash: resp.content_hash.unwrap_or_default(),
        },
        PushStatus::Merged => PushOutcome::Merged {
            merged_content: resp.merged_content.unwrap_or_default(),
        },
        PushStatus::ConflictMarkers => PushOutcome::ConflictMarkers {
            merged_content: resp.merged_content.unwrap_or_default(),
        },
        PushStatus::Error => PushOutcome::Failed(FailureReason::NetworkExhausted {
            last_error: resp
                .message
                .unwrap_or_else(|| "server reported error".to_string()),
        }),
    }
}

/// Resolve a forward-slash vault-relative path to a `PathBuf`. `PathBuf`
/// accepts forward slashes on every platform we target.
fn forward_slash_to_path(s: &str) -> PathBuf {
    PathBuf::from(s)
}

fn check_extension(path: &str, allowed: &[String]) -> Option<SkipReason> {
    let lower = path.to_ascii_lowercase();
    if allowed
        .iter()
        .any(|ext| lower.ends_with(&ext.to_ascii_lowercase()))
    {
        None
    } else {
        let ext = lower
            .rsplit_once('.')
            .map(|(_, e)| format!(".{e}"))
            .unwrap_or_else(|| String::from("<none>"));
        Some(SkipReason::ExtensionFiltered { ext })
    }
}

fn compute_backoff(attempt: usize, initial_ms: u64, max_ms: u64) -> u64 {
    // initial * 2^attempt, capped. Saturating shifts to avoid overflow.
    let factor = 1u64.checked_shl(attempt as u32).unwrap_or(u64::MAX);
    initial_ms.saturating_mul(factor).min(max_ms)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    hex::encode(h.finalize())
}

/// WS-A A2: the first text-lane contract (I3) violation found in `bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextContractViolation {
    /// `"nul"` (a 0x00 byte) or `"utf8"` (an invalid UTF-8 sequence).
    pub kind: &'static str,
    /// Byte offset of the violation: the NUL's index, or the index at which
    /// the UTF-8 decoder first failed (`Utf8Error::valid_up_to`).
    pub offset: usize,
}

/// WS-A A2 (TKT-17fc22e5 / TKT-8fc0b2a4): scan text-lane content for the
/// Sync Contract I3 obligations the server enforces with a 422: no NUL byte,
/// valid UTF-8. Returns the EARLIEST violation by offset (a NUL inside an
/// otherwise valid file reports as `nul`; a NUL after a bad sequence reports
/// the bad sequence). `None` means the bytes are sendable.
pub fn find_text_contract_violation(bytes: &[u8]) -> Option<TextContractViolation> {
    let nul = bytes.iter().position(|b| *b == 0);
    let utf8 = std::str::from_utf8(bytes).err().map(|e| e.valid_up_to());
    match (nul, utf8) {
        (None, None) => None,
        (Some(n), None) => Some(TextContractViolation {
            kind: "nul",
            offset: n,
        }),
        (None, Some(u)) => Some(TextContractViolation {
            kind: "utf8",
            offset: u,
        }),
        (Some(n), Some(u)) => {
            if n <= u {
                Some(TextContractViolation {
                    kind: "nul",
                    offset: n,
                })
            } else {
                Some(TextContractViolation {
                    kind: "utf8",
                    offset: u,
                })
            }
        }
    }
}

struct FrontmatterEnd {
    /// Byte offset where the inner YAML ends (exclusive — does NOT include
    /// the trailing `---` line).
    fm_inner_end: usize,
    /// Byte offset where the body starts (after the closing `---\n`).
    body_start: usize,
}

/// Locate the closing `---` of a YAML frontmatter block. Returns the
/// offsets needed to slice `[fm_inner]` and `[body]` out of the source.
/// Skips the leading `---\n`/`---\r\n` (4-5 bytes — handled by caller via
/// `s[4..]` slice when calling).
fn find_frontmatter_end(s: &str) -> Option<FrontmatterEnd> {
    // Start search after the opening `---\n` or `---\r\n`.
    let after_open = if s.starts_with("---\r\n") { 5 } else { 4 };
    let mut cursor = after_open;
    let bytes = s.as_bytes();
    while cursor < bytes.len() {
        // Find the next line start.
        let line_end = cursor + bytes[cursor..].iter().position(|&b| b == b'\n')?;
        let mut line = &s[cursor..line_end];
        // Trim trailing \r.
        if line.ends_with('\r') {
            line = &line[..line.len() - 1];
        }
        if line == "---" {
            return Some(FrontmatterEnd {
                fm_inner_end: cursor,
                body_start: line_end + 1,
            });
        }
        cursor = line_end + 1;
    }
    None
}

/// Cheap line-oriented strip of top-level YAML keys. We deliberately
/// avoid round-tripping through serde_yaml because (a) it would reorder
/// keys (unstable diff!), (b) it would normalize whitespace / quoting,
/// and (c) frontmatter often contains tag arrays or anchors that aren't
/// round-trip safe. A line-strip is sufficient for the diff-stability
/// goal (R16) — we only need DETERMINISTIC removal of the `updated:`
/// field, not full YAML rewrite.
fn strip_yaml_fields(fm_block: &str, fields: &[String]) -> String {
    if fields.is_empty() {
        return fm_block.to_string();
    }
    let mut out = String::with_capacity(fm_block.len());
    let mut skipping = false;
    for line in fm_block.lines() {
        // Determine if this is a top-level key line: starts at column 0
        // with `key:` and no leading whitespace.
        let is_top_level = !line.starts_with(' ') && !line.starts_with('\t');
        if is_top_level {
            let key = line.split_once(':').map(|(k, _)| k.trim()).unwrap_or("");
            if fields.iter().any(|f| f == key) {
                skipping = true;
                continue;
            }
            skipping = false;
        }
        if skipping {
            // Continuation of a stripped multi-line value.
            continue;
        }
        out.push_str(line);
        out.push('\n');
    }
    out
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::api_client::ApiClient;
    use crate::journal_owner::JournalOwner;
    use crate::push_journal::{PushAction, PushEvent, CURRENT_SCHEMA};
    use chrono::Utc;
    use mockito::Server;
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn config_for_test() -> PushClientConfig {
        PushClientConfig {
            allowed_extensions: vec![".md".into(), ".canvas".into()],
            strip_frontmatter_fields_for_diff: vec!["updated".into()],
            max_retry_attempts: 3,
            initial_backoff_ms: 1,
            max_backoff_ms: 10,
            batch_size: 8,
            loop_interval_ms: 50,
            push_concurrency: 4,
            busy_loop_interval_ms: 5,
            managed_payload_excludes: false,
        }
    }

    fn evt(path: &str, body: &[u8]) -> PushEvent {
        PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: crate::push_journal::new_event_id(),
            path: path.to_string(),
            action: PushAction::Modify,
            base_hash: PushBase::KnownBase("0".repeat(64)),
            content_sha: sha256_hex(body),
            content_bytes: Some(body.to_vec()),
            queued_at: Utc::now(),
            device_id: "dev-test".into(),
        }
    }

    fn make_journal_with(events: Vec<PushEvent>) -> (TempDir, Arc<JournalOwner>) {
        let dir = TempDir::new().unwrap();
        let j = crate::journal_owner::test_owner(&crate::state_io::StateDir::for_test(dir.path()));
        for e in events {
            j.append(e).unwrap();
        }
        (dir, j)
    }

    async fn make_client(base_url: &str, journal: Arc<JournalOwner>) -> PushClient {
        let api = Arc::new(ApiClient::new(base_url, "vsk_test").unwrap());
        PushClient::new(
            api,
            journal,
            "dev-test".into(),
            config_for_test(),
            PathBuf::from("/nonexistent-vault-root"),
        )
    }

    const TCS2_3_CHILD: &str = "CS2_T3_CHILD";

    /// T-CS2-3 helper, NOT a test on its own: the "daemon" subprocess. It
    /// bootstraps the real state_io registry, journals 3 edits, and drains
    /// them through the real push path; with `CS2_T3_RENAME=1` a hook renames
    /// the state dir just before the push gate. Without the env var it
    /// returns immediately.
    #[tokio::test(flavor = "current_thread")]
    #[ignore = "T-CS2-3 subprocess helper; spawned by t_cs2_3_exit_74_with_zero_pushes"]
    async fn t_cs2_3_child_daemon() {
        let Ok(url) = std::env::var(TCS2_3_CHILD) else {
            return;
        };
        let _ = tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .try_init();
        let ws = PathBuf::from(std::env::var("CS2_T3_WS").unwrap());
        let cfg = ws.join("cfg");
        std::fs::create_dir_all(&cfg).unwrap();
        let reg = crate::state_io::bootstrap(&ws, &["sub-t3".to_string()], &cfg).unwrap();
        let reg = crate::state_io::install(reg, &ws);
        let sd = reg.get("sub-t3").unwrap();
        let journal = crate::journal_owner::JournalOwner::open(&sd, "sub-t3").unwrap();
        for i in 0..3 {
            journal
                .append(evt(&format!("notes/{i}.md"), b"body\n"))
                .unwrap();
        }
        if std::env::var("CS2_T3_RENAME").as_deref() == Ok("1") {
            let leaf = PathBuf::from(sd.display(None).to_string());
            crate::state_io::test_hooks::set_before_push_gate(Some(Box::new(move || {
                let _ = std::fs::rename(&leaf, leaf.with_file_name("sync-state.moved"));
            })));
        }
        let client = make_client(&url, journal).await;
        let outcomes = client.drain_once().await;
        println!("CHILD_NO_EXIT outcomes={}", outcomes.len());
    }

    /// T-CS2-3 (T-S2): a daemon subprocess with 3 journaled edits; the state
    /// dir is renamed just before the push gate: the process exits 74, the
    /// mock receives 0 pushes, and exactly one ERROR line and one
    /// `ownership_lost` SyncHealth event are emitted. Positive control: the
    /// same subprocess without the rename pushes and exits 0.
    #[cfg(unix)]
    #[tokio::test]
    async fn t_cs2_3_exit_74_with_zero_pushes() {
        async fn run(rename: bool, expect_pushes: usize) -> std::process::Output {
            let mut srv = Server::new_async().await;
            let m = srv
                .mock("POST", "/api/sync/push")
                .with_status(200)
                .with_body(accepted_body(&sha256_hex(b"body\n")))
                .expect(expect_pushes)
                .create_async()
                .await;
            let ws = TempDir::new().unwrap();
            let out = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "push_client::tests::t_cs2_3_child_daemon",
                    "--ignored",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env(TCS2_3_CHILD, srv.url())
                .env("CS2_T3_WS", ws.path())
                .env("CS2_T3_RENAME", if rename { "1" } else { "0" })
                .env("STATE_IO_REAL_EXIT", "1")
                .output()
                .unwrap();
            m.assert_async().await;
            out
        }
        // Positive control: no rename, the three edits are pushed.
        let ctl = run(false, 3).await;
        assert_eq!(ctl.status.code(), Some(0), "control child failed: {ctl:?}");
        assert!(String::from_utf8_lossy(&ctl.stdout).contains("CHILD_NO_EXIT outcomes=3"));

        let out = run(true, 0).await;
        assert_eq!(out.status.code(), Some(74), "exit 74 expected: {out:?}");
        let err = String::from_utf8_lossy(&out.stderr);
        let errors: Vec<&str> = err.lines().filter(|l| l.contains(" ERROR ")).collect();
        assert_eq!(
            errors
                .iter()
                .filter(|l| l.contains("OWNERSHIP LOST"))
                .count(),
            1,
            "{err}"
        );
        assert_eq!(
            err.matches("sync_health_event=\"ownership_lost\"").count()
                + err.matches("sync_health_event=ownership_lost").count(),
            1,
            "{err}"
        );
        assert!(!String::from_utf8_lossy(&out.stdout).contains("CHILD_NO_EXIT"));
    }

    async fn make_client_with_root(
        base_url: &str,
        journal: Arc<JournalOwner>,
        vault_root: PathBuf,
    ) -> PushClient {
        let api = Arc::new(ApiClient::new(base_url, "vsk_test").unwrap());
        PushClient::new(
            api,
            journal,
            "dev-test".into(),
            config_for_test(),
            vault_root,
        )
    }

    // --- D2 (v0.4.28): ack-materialize-back fixtures ---

    use crate::echo_guard::EchoGuard;
    use crate::materializer::{Materializer, MaterializerConfig, MaterializerMode};
    use crate::sync_shadow::ShadowStore;
    use std::collections::HashMap;
    use std::sync::Mutex as StdMutex;

    struct AlignFx {
        _vault: TempDir,
        _ws: TempDir,
        _sdir: TempDir,
        vault_root: PathBuf,
        shadow: Arc<ShadowStore>,
        enq: Arc<StdMutex<HashMap<String, String>>>,
    }

    /// PushClient wired exactly like production (spawn_push_pipeline):
    /// materializer (Live, echo-guarded, shadow-backed) + shared shadow +
    /// shared enqueued_hashes map.
    async fn make_align_client(
        base_url: &str,
        journal: Arc<JournalOwner>,
    ) -> (PushClient, AlignFx) {
        let vault = TempDir::new().unwrap();
        let ws = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let shadow = ShadowStore::load(&crate::state_io::StateDir::for_test_file(
            &sdir.path().join("shadow_hashes.json"),
        ));
        let enq: Arc<StdMutex<HashMap<String, String>>> = Arc::new(StdMutex::new(HashMap::new()));
        let mat = Materializer::new(
            vault.path().to_path_buf(),
            None,
            MaterializerMode::Live,
            ws.path().to_path_buf(),
            "sub-test".into(),
            MaterializerConfig {
                device_id: "dev-test".into(),
                ..Default::default()
            },
        )
        .with_shadow_store(shadow.clone())
        .with_echo_guard(Arc::new(EchoGuard::new()));
        let api = Arc::new(ApiClient::new(base_url, "vsk_test").unwrap());
        let client = PushClient::new(
            api,
            journal,
            "dev-test".into(),
            config_for_test(),
            vault.path().to_path_buf(),
        )
        .with_shadow_store(shadow.clone())
        .with_materializer(mat)
        .with_enqueued_hashes(enq.clone());
        let vault_root = vault.path().to_path_buf();
        (
            client,
            AlignFx {
                _vault: vault,
                _ws: ws,
                _sdir: sdir,
                vault_root,
                shadow,
                enq,
            },
        )
    }

    fn accepted_body(server_hash: &str) -> String {
        format!(
            r#"{{"status":"accepted","seq":1,"content_hash":"{server_hash}","server_hash":"{server_hash}","server_seq":1,"merged_content":null,"message":null}}"#
        )
    }

    /// Lazy event (content_bytes: None) like the real file_watcher emits - the
    /// push client reads the file from disk at drain time.
    fn lazy_evt(path: &str, enqueue_sha_of: &[u8]) -> PushEvent {
        PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: crate::push_journal::new_event_id(),
            path: path.to_string(),
            action: PushAction::Modify,
            base_hash: PushBase::KnownBase("0".repeat(64)),
            content_sha: sha256_hex(enqueue_sha_of),
            content_bytes: None,
            queued_at: Utc::now(),
            device_id: "dev-test".into(),
        }
    }

    /// Steady state: server_hash == sha of the drained bytes -> NO rewrite, NO
    /// /note fetch, shadow records the server hash (D3 path).
    #[tokio::test]
    async fn test_no_ack_materialize_when_hashes_equal() {
        let body = b"already canonical\n";
        let sha = sha256_hex(body);
        let mut srv = Server::new_async().await;
        let m_push = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(accepted_body(&sha))
            .create_async()
            .await;
        let m_note = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .expect(0)
            .create_async()
            .await;

        let rel = "notes/a.md";
        let (_d, journal) = make_journal_with(vec![lazy_evt(rel, body)]);
        let (client, fx) = make_align_client(&srv.url(), journal).await;
        let abs = fx.vault_root.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, body).unwrap();
        let mtime_before = std::fs::metadata(&abs).unwrap().modified().unwrap();

        let outcomes = client.drain_once().await;
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        assert_eq!(std::fs::read(&abs).unwrap(), body, "file untouched");
        assert_eq!(
            std::fs::metadata(&abs).unwrap().modified().unwrap(),
            mtime_before,
            "steady state stays zero-write"
        );
        assert_eq!(fx.shadow.get(rel).as_deref(), Some(sha.as_str()));
        m_push.assert_async().await;
        m_note.assert_async().await;
    }

    /// Pre-Piece-1 compat (T7 review fold): a server that predates the D2
    /// canonicalization contract omits `server_hash` from its Accepted
    /// response entirely (JSON `null`), same as it always has. `needs_align`
    /// must short-circuit false on `resp.server_hash.as_deref().is_some_and`
    /// (None never satisfies is_some_and) - so process_event must NEVER call
    /// ack_materialize_back / attempt a rewrite / fetch /note against such a
    /// server. The shadow still advances via shadow_hash_for_ack's
    /// content_hash fallback, so reconcile does not misclassify the file as
    /// stale on the next pass.
    #[tokio::test]
    async fn test_pre_piece1_server_omits_server_hash_no_align() {
        let body = b"local bytes, non-canonicalizing server\n";
        let local_sha = sha256_hex(body);
        let mut srv = Server::new_async().await;
        // Pre-Piece-1 accepted body: server_hash is JSON null (field omitted
        // by an old server would deserialize the same way via Option<String>).
        let body_json = format!(
            r#"{{"status":"accepted","seq":1,"content_hash":"{local_sha}","server_hash":null,"server_seq":1,"merged_content":null,"message":null}}"#
        );
        let m_push = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(body_json)
            .create_async()
            .await;
        let m_note = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .expect(0)
            .create_async()
            .await;

        let rel = "notes/a.md";
        let (_d, journal) = make_journal_with(vec![lazy_evt(rel, body)]);
        let (client, fx) = make_align_client(&srv.url(), journal).await;
        let abs = fx.vault_root.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, body).unwrap();
        let mtime_before = std::fs::metadata(&abs).unwrap().modified().unwrap();

        let outcomes = client.drain_once().await;
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        assert_eq!(
            std::fs::read(&abs).unwrap(),
            body,
            "file untouched - no align attempted"
        );
        assert_eq!(
            std::fs::metadata(&abs).unwrap().modified().unwrap(),
            mtime_before,
            "pre-Piece-1 compat path must be zero-write"
        );
        // shadow_hash_for_ack falls back to content_hash when server_hash is None.
        assert_eq!(
            fx.shadow.get(rel).as_deref(),
            Some(local_sha.as_str()),
            "shadow still advances via the content_hash fallback"
        );
        m_push.assert_async().await;
        m_note.assert_async().await;
    }

    /// Final-review fix wave (piece1): the no-materializer fallback arm of
    /// `ack_materialize_back` (`self.materializer` is `None` — never true in
    /// production, see lib.rs, but must not mislead) must record NOTHING in
    /// the shadow store, not `server_hash`. Recording `server_hash` while the
    /// local file still holds the pre-canonicalization drained bytes would set
    /// shadow == server with local != server, which decide() classifies as
    /// R2 PreserveLocalEdit (a "genuine local edit" to push back UP) — the
    /// inverse of convergence. Leaving the shadow at its prior value lets the
    /// next reconcile pass fall to a PULL, which actually converges the file.
    #[tokio::test]
    async fn test_no_materializer_fallback_records_nothing_in_shadow() {
        let body = b"drained pre-canonicalization bytes\n";
        let drained_sha = sha256_hex(body);
        let server_hash = sha256_hex(b"different canonical bytes the server stored\n");
        let mut srv = Server::new_async().await;
        let m_push = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(accepted_body(&server_hash))
            .create_async()
            .await;

        let rel = "notes/a.md";
        let (_d, journal) = make_journal_with(vec![lazy_evt(rel, body)]);

        // No materializer wired (default PushClient::new) but a shadow store
        // IS attached, so the fallback arm's (non-)recording is observable.
        let sdir = TempDir::new().unwrap();
        let shadow = crate::sync_shadow::ShadowStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("shadow_hashes.json")),
        );
        let vault = TempDir::new().unwrap();
        let abs = vault.path().join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, body).unwrap();

        let client = make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf())
            .await
            .with_shadow_store(shadow.clone());

        let outcomes = client.drain_once().await;
        assert!(
            matches!(outcomes[0].1, PushOutcome::Sent { .. }),
            "server still ACCEPTED the push; got {:?}",
            outcomes[0].1
        );
        assert!(
            shadow.get(rel).is_none(),
            "no-materializer fallback must record NOTHING (fail-closed -> PULL next pass), \
             got {:?}",
            shadow.get(rel)
        );
        // Sanity: drained_sha is genuinely not the server's canonical, i.e.
        // this exercises needs_align == true, not the steady-state branch.
        assert_ne!(drained_sha, server_hash);
        m_push.assert_async().await;
    }

    /// D2 core (B2'b option i + B2'c + B2'd): server canonicalized our CRLF
    /// push. Local canonicalize verifies against server_hash -> rewrite from
    /// LOCAL bytes (zero /note fetches), file becomes canonical, shadow ==
    /// server_hash, enqueued_hashes[path] == canonical sha.
    #[tokio::test]
    async fn test_ack_materialize_rewrite_then_shadow() {
        let drained = b"line one\r\nline two\r\n";
        let canonical = b"line one\nline two\n";
        let canon_sha = sha256_hex(canonical);
        let mut srv = Server::new_async().await;
        let m_push = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(accepted_body(&canon_sha))
            .create_async()
            .await;
        let m_note = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .expect(0) // local canonicalization verified - no fetch needed
            .create_async()
            .await;

        let rel = "notes/crlf.md";
        let (_d, journal) = make_journal_with(vec![lazy_evt(rel, drained)]);
        let (client, fx) = make_align_client(&srv.url(), journal).await;
        let abs = fx.vault_root.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, drained).unwrap();

        let outcomes = client.drain_once().await;
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        assert_eq!(
            std::fs::read(&abs).unwrap(),
            canonical,
            "local must be rewritten to the server canonical bytes"
        );
        assert_eq!(fx.shadow.get(rel).as_deref(), Some(canon_sha.as_str()));
        // B2'd: the shared enqueue-dedup map now holds the canonical sha so a
        // later touch event (past the echo TTL) is layer-2 deduped.
        assert_eq!(
            fx.enq.lock().unwrap().get(rel).map(String::as_str),
            Some(canon_sha.as_str()),
            "enqueued_hashes must be updated to the canonical sha"
        );
        m_push.assert_async().await;
        m_note.assert_async().await;
    }

    /// B2'c failing-rewrite half: the rewrite fails (read-only dir) -> the
    /// shadow must stay UNRECORDED at the server hash (stale -> next pass
    /// classifies PULL, fail-closed), and enqueued_hashes must not advance.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_ack_materialize_failed_rewrite_leaves_shadow_stale() {
        use std::os::unix::fs::PermissionsExt;
        let drained = b"x\r\n";
        let canon_sha = sha256_hex(b"x\n");
        let mut srv = Server::new_async().await;
        let _m_push = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(accepted_body(&canon_sha))
            .create_async()
            .await;

        let rel = "notes/ro/g.md";
        let (_d, journal) = make_journal_with(vec![lazy_evt(rel, drained)]);
        let (client, fx) = make_align_client(&srv.url(), journal).await;
        let abs = fx.vault_root.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, drained).unwrap();
        let parent = abs.parent().unwrap().to_path_buf();
        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o555)).unwrap();

        let outcomes = client.drain_once().await;

        std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o755)).unwrap();

        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        assert_ne!(
            fx.shadow.get(rel).as_deref(),
            Some(canon_sha.as_str()),
            "B2'c: failed rewrite must NOT record shadow == server (phantom-push trap)"
        );
        assert!(
            fx.enq.lock().unwrap().get(rel).is_none(),
            "enqueued_hashes must not advance on a failed rewrite"
        );
        assert_eq!(std::fs::read(&abs).unwrap(), drained);
    }

    /// B2'a (the concurrent-edit guard test, spec-mandated): the file is
    /// edited between drain and ack -> rewrite SKIPPED, the edit's bytes
    /// survive, and the shadow records the SERVER hash (so the pending push2
    /// backfills the correct CAS base and the drift classifies PUSH, never a
    /// spurious 409-stash of the user's edit).
    #[tokio::test]
    async fn test_ack_materialize_concurrent_edit_guard() {
        let drained = b"first version\r\n";
        let edited = b"the user edited this mid-flight\n";
        let canon_sha = sha256_hex(b"first version\n");
        let mut srv = Server::new_async().await;
        let m_push = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(accepted_body(&canon_sha))
            .create_async()
            .await;

        let rel = "notes/edit.md";
        // EAGER event (content_bytes embedded) so "drained bytes" = drained
        // while the DISK already holds the newer edit - exactly the mid-flight
        // edit race compressed into one drain.
        let (_d, journal) = make_journal_with(vec![evt(rel, drained)]);
        let (client, fx) = make_align_client(&srv.url(), journal).await;
        let abs = fx.vault_root.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, edited).unwrap();

        let outcomes = client.drain_once().await;
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        assert_eq!(
            std::fs::read(&abs).unwrap(),
            edited,
            "B2'a: the mid-flight edit must NEVER be overwritten"
        );
        assert_eq!(
            fx.shadow.get(rel).as_deref(),
            Some(canon_sha.as_str()),
            "shadow records the server's current canonical (push2's CAS base)"
        );
        assert!(
            fx.enq.lock().unwrap().get(rel).is_none(),
            "enqueued_hashes must NOT advance past the edit (push2 must enqueue)"
        );
        m_push.assert_async().await;
    }

    /// B2'b fallback: local canonicalize does NOT reproduce server_hash (the
    /// server region-defense spliced bytes we don't have) -> fetch /note,
    /// verify served bytes hash to the advertised sha, write THOSE bytes.
    #[tokio::test]
    async fn test_ack_materialize_hash_verify_fallback() {
        let drained = b"body only\r\n";
        // The server spliced a managed region we don't have locally:
        let server_body = "<!-- nx:begin -->\nmanaged\n<!-- nx:end -->\n\nbody only\n";
        let server_sha = sha256_hex(server_body.as_bytes());
        let mut srv = Server::new_async().await;
        let m_push = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(accepted_body(&server_sha))
            .create_async()
            .await;
        let note_json = serde_json::json!({
            "path": "notes/defended.md",
            "frontmatter": null,
            "body": server_body,
            "sha256": server_sha,
            "modified": "2026-07-01T00:00:00Z",
            "file_mtime": null,
            "enriched_body": server_body,
            "created": null,
        })
        .to_string();
        let m_note = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::UrlEncoded(
                "path".into(),
                "notes/defended.md".into(),
            ))
            .expect(1)
            .with_status(200)
            .with_body(note_json)
            .create_async()
            .await;

        let rel = "notes/defended.md";
        let (_d, journal) = make_journal_with(vec![lazy_evt(rel, drained)]);
        let (client, fx) = make_align_client(&srv.url(), journal).await;
        let abs = fx.vault_root.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, drained).unwrap();

        let outcomes = client.drain_once().await;
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        assert_eq!(
            std::fs::read(&abs).unwrap(),
            server_body.as_bytes(),
            "the /note-served bytes must be written"
        );
        assert_eq!(fx.shadow.get(rel).as_deref(), Some(server_sha.as_str()));
        assert_eq!(
            fx.enq.lock().unwrap().get(rel).map(String::as_str),
            Some(server_sha.as_str())
        );
        m_push.assert_async().await;
        m_note.assert_async().await;
    }

    /// B2'd (spec: test_ack_materialize_updates_enqueued_hashes): after an
    /// ack-materialize rewrite, BOTH suppression inputs the file_watcher's
    /// layer-2 dedup checks (enqueued_hashes[p] == sha AND shadow.get(p) ==
    /// sha, file_watcher.rs:941-960) hold for the canonical sha, so a touch
    /// event past the echo TTL with unchanged bytes cannot enqueue a push.
    /// (The watcher-level end-to-end assertion is Task 8's
    /// b2d_touch_after_ack_materialize_is_deduped.)
    #[tokio::test]
    async fn test_ack_materialize_updates_enqueued_hashes() {
        let drained = b"t\r\n";
        let canonical = b"t\n";
        let canon_sha = sha256_hex(canonical);
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(accepted_body(&canon_sha))
            .create_async()
            .await;

        let rel = "notes/touch.md";
        let (_d, journal) = make_journal_with(vec![lazy_evt(rel, drained)]);
        let (client, fx) = make_align_client(&srv.url(), journal).await;
        let abs = fx.vault_root.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, drained).unwrap();

        client.drain_once().await;

        let enqueued = fx.enq.lock().unwrap().get(rel).cloned();
        let shadowed = fx.shadow.get(rel);
        assert_eq!(enqueued.as_deref(), Some(canon_sha.as_str()));
        assert_eq!(shadowed.as_deref(), Some(canon_sha.as_str()));
        assert_eq!(std::fs::read(&abs).unwrap(), canonical);
    }

    /// Regression (T4 review): the event's ENQUEUE-time `content_sha` is a
    /// snapshot of whatever the file held when the watcher observed it -
    /// pushes are lazy (content_bytes: None), so by DRAIN time the file may
    /// hold different bytes (a second, fast edit landed before the drain
    /// tick). This proves the D2 ack-materialize path's basis is the DRAINED
    /// sha (what was actually read off disk and POSTed), never the stale
    /// enqueue-time `content_sha`:
    /// * the server response is keyed off a hash of the DRAINED bytes
    ///   (`accepted_body` echoes what `drain_once` actually sent — if the
    ///   client used the enqueue-time sha anywhere in the request/compare
    ///   path this mock's `server_hash` would not line up and the align
    ///   would never trigger correctly);
    /// * `write_aligned_bytes`'s pre-rewrite re-read (B2'a) is compared
    ///   against `drained_sha`, not `evt.content_sha` — proven here because
    ///   the on-disk bytes at drain time equal the DRAINED sha (not the
    ///   enqueue-time one), so a rewrite keyed off the wrong basis would spin
    ///   this into `SkippedConcurrentEdit` instead of `Rewrote`.
    #[tokio::test]
    async fn test_ack_materialize_uses_drained_sha_not_enqueue_time_sha() {
        let stale_content_at_enqueue = b"version at enqueue time\r\n";
        let drained = b"version at drain time\r\n"; // file changed before drain
        let canonical = b"version at drain time\n";
        let canon_sha = sha256_hex(canonical);
        let mut srv = Server::new_async().await;
        let m_push = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(accepted_body(&canon_sha))
            .create_async()
            .await;
        let m_note = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .expect(0) // local canonicalization verifies — no fetch needed
            .create_async()
            .await;

        let rel = "notes/stale-enqueue.md";
        // lazy_evt's content_sha reflects `stale_content_at_enqueue`, NOT the
        // bytes that will actually be on disk at drain time.
        let (_d, journal) = make_journal_with(vec![lazy_evt(rel, stale_content_at_enqueue)]);
        let (client, fx) = make_align_client(&srv.url(), journal).await;
        let abs = fx.vault_root.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        // The file on disk holds the NEWER (drained) content by the time
        // drain_once reads it — the enqueue-time snapshot is stale.
        std::fs::write(&abs, drained).unwrap();

        let outcomes = client.drain_once().await;
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        assert_eq!(
            std::fs::read(&abs).unwrap(),
            canonical,
            "rewrite must succeed (Rewrote, not SkippedConcurrentEdit) — proving the \
             pre-rewrite guard compared against the DRAINED sha, not the stale enqueue-time sha"
        );
        assert_eq!(fx.shadow.get(rel).as_deref(), Some(canon_sha.as_str()));
        assert_eq!(
            fx.enq.lock().unwrap().get(rel).map(String::as_str),
            Some(canon_sha.as_str())
        );
        m_push.assert_async().await;
        m_note.assert_async().await;
    }

    // opfix-vaultsync-dormancy: regression test for the progress-stamping
    // path. drain_once MUST stamp the SyncHealth progress marker whenever it
    // processed at least one event; without this stamp the watchdog cannot
    // tell a working pipeline from a dormant one. The test exercises the
    // production wiring: PushClient::with_sync_health then drain_once then
    // stamp.
    //
    // Pre-fix this file does not even compile against HEAD (no `sync_health`
    // module, no `with_sync_health` builder). Red-on-old-code is therefore
    // structural, not behavioral.
    //
    // Uses real-time sleep (not tokio paused time) because SyncHealth measures
    // wall-clock via std::time::Instant, which tokio's virtual clock does
    // NOT advance.
    #[tokio::test]
    async fn drain_once_stamps_sync_health_progress_when_events_processed() {
        use crate::sync_health::SyncHealth;

        // Substrate-refused path is the cheapest "processed an event" path:
        // no HTTP call required, and we already know the test setup for it.
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .expect(0)
            .with_status(200)
            .create_async()
            .await;
        let health = SyncHealth::new();

        // Sleep BEFORE seeding the journal so that the elapsed-since-start
        // clock advances measurably. After the sleep, secs_since_progress()
        // reads ~2s (last_progress was initialized to 0 in `new()`).
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        let before = health.secs_since_progress();
        assert!(
            before >= 1,
            "without mark_progress, elapsed should be >= 1s after sleep, got {before}s"
        );

        let (_d, journal) = make_journal_with(vec![evt("00_VAULT.md", b"x")]);
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_sync_health(health.clone());

        let outcomes = client.drain_once().await;
        assert_eq!(
            outcomes.len(),
            1,
            "drain_once must have processed the event"
        );

        let after = health.secs_since_progress();
        assert!(
            after < 1,
            "mark_progress must have stamped during drain_once \
             (elapsed before = {before}s, after = {after}s); \
             without the stamp `after` would still be ~{before}s"
        );
    }

    // opfix-vaultsync-dormancy: gate semantics. An empty journal (backlog
    // caught up) is a "progress" signal too. A daemon that finishes its
    // backlog and idles is healthy; the watchdog must not later interpret
    // that idleness as a stall. The stamp covers that case.
    #[tokio::test]
    async fn drain_once_stamps_progress_on_caught_up_empty_journal() {
        use crate::sync_health::SyncHealth;

        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .expect(0)
            .with_status(200)
            .create_async()
            .await;
        let health = SyncHealth::new();
        tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
        let before = health.secs_since_progress();
        assert!(before >= 1, "elapsed should be measurable after sleep");

        let (_d, journal) = make_journal_with(vec![]); // empty
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_sync_health(health.clone());

        let outcomes = client.drain_once().await;
        assert!(outcomes.is_empty(), "no events queued; empty outcomes");

        let after = health.secs_since_progress();
        assert!(
            after < 1,
            "empty journal at end of drain stamps progress (caught-up signal); \
             elapsed before = {before}s, after = {after}s"
        );
    }

    // --- pre-journal filter / pure-function tests (no HTTP) ---

    #[tokio::test]
    async fn former_substrate_path_now_pushes() {
        // "substrate must sync" (2026-06-20): the push fence is lifted, so a
        // former-substrate path (00_VAULT.md) is pushed like any note — one
        // HTTP call, accepted.
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":"h","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("00_VAULT.md", b"x")]);
        let client = make_client(&srv.url(), journal.clone()).await;
        let outcomes = client.drain_once().await;
        assert_eq!(outcomes.len(), 1);
        assert!(
            matches!(outcomes[0].1, PushOutcome::Sent { .. }),
            "expected Sent (substrate pushes as content), got {:?}",
            outcomes[0].1
        );
        m.assert_async().await;
    }

    #[tokio::test]
    async fn disallowed_extension_skipped() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(0)
            .with_status(200)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.exe", b"x")]);
        let client = make_client(&srv.url(), journal.clone()).await;
        let outcomes = client.drain_once().await;
        match &outcomes[0].1 {
            PushOutcome::Skipped(SkipReason::ExtensionFiltered { ext }) => {
                assert_eq!(ext, ".exe");
            }
            other => panic!("expected ExtensionFiltered, got {other:?}"),
        }
        m.assert_async().await;
    }

    #[tokio::test]
    async fn identical_hash_skipped() {
        let (_d, journal) = make_journal_with(vec![]);
        let client = make_client("http://127.0.0.1:1", journal).await;
        let bytes = b"hello world";
        let server_hash = sha256_hex(bytes);
        let skip = client.pre_journal_filter("notes/a.md", bytes, Some(&server_hash));
        match skip {
            Some(SkipReason::IdenticalToServer { hash }) => assert_eq!(hash, server_hash),
            other => panic!("expected IdenticalToServer, got {other:?}"),
        }
    }

    /// Managed-instance mode (spec §5): conflict artifacts are refused at the
    /// pre-journal gate; vault mode (flag off) keeps prior behavior (the same
    /// non-canonical name passes the gate — pinned regression fence).
    #[tokio::test]
    async fn managed_conflict_artifacts_refused_at_pre_journal_gate() {
        let (_d, journal) = make_journal_with(vec![]);
        let client = make_client("http://127.0.0.1:1", journal).await;

        // Vault mode (config_for_test: managed_payload_excludes=false):
        // a non-canonical conflict-from .md passes (current behavior).
        assert_eq!(
            client.pre_journal_filter("notes/a.conflict-from-weird.md", b"body", None),
            None,
            "vault mode must NOT specially refuse non-canonical conflict-from names"
        );

        // Managed mode: both the broad glob and the stash manifest refuse.
        let mut managed_cfg = config_for_test();
        managed_cfg.managed_payload_excludes = true;
        let managed = PushClient {
            config: managed_cfg,
            ..client
        };
        assert_eq!(
            managed.pre_journal_filter("notes/a.conflict-from-weird.md", b"body", None),
            Some(SkipReason::ManagedConflictArtifact)
        );
        assert_eq!(
            managed.pre_journal_filter("notes/a.conflict-from-h-12.md", b"body", None),
            Some(SkipReason::ManagedConflictArtifact)
        );
        assert_eq!(
            managed.pre_journal_filter(".sync-conflict-stash-manifest.jsonl", b"{}", None),
            Some(SkipReason::ManagedConflictArtifact)
        );
        // Ordinary notes still pass in managed mode.
        assert_eq!(
            managed.pre_journal_filter("notes/regular.md", b"body", None),
            None
        );
    }

    #[test]
    fn normalize_strips_updated_field() {
        let cfg = config_for_test();
        let client = PushClient {
            api: Arc::new(ApiClient::new("http://127.0.0.1:1", "x").unwrap()),
            journal: crate::journal_owner::test_owner(&crate::state_io::StateDir::for_test(
                Box::leak(Box::new(TempDir::new().unwrap())).path(),
            )),
            device_id: "d".into(),
            config: cfg,
            vault_root: PathBuf::from("/v"),
            tray_state: None,
            shadow_store: None,
            base_seq_store: None,
            read_receipt_store: None,
            sync_health: None,
            gate_cooldown_until: Arc::new(std::sync::Mutex::new(None)),
            auth_gate: Arc::new(std::sync::Mutex::new(AuthGate::default())),
            materializer: None,
            enqueued_hashes: None,
            drain_hook: None,
            stash_quarantine_dir: None,
            rejected_ledger: None,
            conflict_resolutions: Default::default(),
        };
        let raw = b"---\nupdated: 2026-05-27\ntitle: x\n---\nbody\n";
        let normalized = client.normalize_for_diff(raw);
        let s = String::from_utf8(normalized).unwrap();
        assert!(!s.contains("updated:"));
        assert!(s.contains("title: x"));
        assert!(s.contains("body"));
        // Raw hash != normalized hash.
        assert_ne!(sha256_hex(raw), sha256_hex(s.as_bytes()));
    }

    #[test]
    fn normalize_no_frontmatter_passthrough() {
        let cfg = config_for_test();
        let client = PushClient {
            api: Arc::new(ApiClient::new("http://127.0.0.1:1", "x").unwrap()),
            journal: crate::journal_owner::test_owner(&crate::state_io::StateDir::for_test(
                Box::leak(Box::new(TempDir::new().unwrap())).path(),
            )),
            device_id: "d".into(),
            config: cfg,
            vault_root: PathBuf::from("/v"),
            tray_state: None,
            shadow_store: None,
            base_seq_store: None,
            read_receipt_store: None,
            sync_health: None,
            gate_cooldown_until: Arc::new(std::sync::Mutex::new(None)),
            auth_gate: Arc::new(std::sync::Mutex::new(AuthGate::default())),
            materializer: None,
            enqueued_hashes: None,
            drain_hook: None,
            stash_quarantine_dir: None,
            rejected_ledger: None,
            conflict_resolutions: Default::default(),
        };
        let raw = b"plain markdown body, no frontmatter\n";
        let out = client.normalize_for_diff(raw);
        assert_eq!(out, raw);
    }

    #[test]
    fn normalize_unusual_frontmatter_delimiters() {
        // `---` not at start → no frontmatter, passthrough.
        let cfg = config_for_test();
        let client = PushClient {
            api: Arc::new(ApiClient::new("http://127.0.0.1:1", "x").unwrap()),
            journal: crate::journal_owner::test_owner(&crate::state_io::StateDir::for_test(
                Box::leak(Box::new(TempDir::new().unwrap())).path(),
            )),
            device_id: "d".into(),
            config: cfg,
            vault_root: PathBuf::from("/v"),
            tray_state: None,
            shadow_store: None,
            base_seq_store: None,
            read_receipt_store: None,
            sync_health: None,
            gate_cooldown_until: Arc::new(std::sync::Mutex::new(None)),
            auth_gate: Arc::new(std::sync::Mutex::new(AuthGate::default())),
            materializer: None,
            enqueued_hashes: None,
            drain_hook: None,
            stash_quarantine_dir: None,
            rejected_ledger: None,
            conflict_resolutions: Default::default(),
        };
        let raw = b"# heading\n---\nupdated: x\n---\nbody\n";
        let out = client.normalize_for_diff(raw);
        assert_eq!(out, raw);
    }

    #[test]
    fn frontmatter_only_rewrite_is_skipped() {
        let cfg = config_for_test();
        let client = PushClient {
            api: Arc::new(ApiClient::new("http://127.0.0.1:1", "x").unwrap()),
            journal: crate::journal_owner::test_owner(&crate::state_io::StateDir::for_test(
                Box::leak(Box::new(TempDir::new().unwrap())).path(),
            )),
            device_id: "d".into(),
            config: cfg,
            vault_root: PathBuf::from("/v"),
            tray_state: None,
            shadow_store: None,
            base_seq_store: None,
            read_receipt_store: None,
            sync_health: None,
            gate_cooldown_until: Arc::new(std::sync::Mutex::new(None)),
            auth_gate: Arc::new(std::sync::Mutex::new(AuthGate::default())),
            materializer: None,
            enqueued_hashes: None,
            drain_hook: None,
            stash_quarantine_dir: None,
            rejected_ledger: None,
            conflict_resolutions: Default::default(),
        };
        let yesterday = b"---\nupdated: 2026-05-26\ntitle: x\n---\nbody\n";
        let today = b"---\nupdated: 2026-05-27\ntitle: x\n---\nbody\n";
        // server has yesterday's normalized hash
        let server_hash = sha256_hex(&client.normalize_for_diff(yesterday));
        // local has today's bytes; only `updated:` differs
        let skip = client.pre_journal_filter("notes/a.md", today, Some(&server_hash));
        assert!(matches!(skip, Some(SkipReason::IdenticalToServer { .. })));
    }

    // --- HTTP-driven behaviors ---

    #[tokio::test]
    async fn accepted_event_acks_journal() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":"h","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"hello")]);
        let client = make_client(&srv.url(), journal.clone()).await;
        let outcomes = client.drain_once().await;
        assert_eq!(outcomes.len(), 1);
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        let j = journal.clone();
        assert_eq!(j.len(), 0);
    }

    /// Router-by-path drain: distinct paths run as concurrent chains while
    /// multiple events for the SAME path stay in one sequential chain. EVERY
    /// event is pushed (no collapse → version fidelity) and the journal fully
    /// drains. Regression for the parallelization redesign.
    #[tokio::test]
    async fn drain_routes_by_path_processes_all_events_and_drains() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":"h","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .create_async()
            .await;
        // 3 distinct paths + a 2nd event for one of them (same-path chain).
        let (_d, journal) = make_journal_with(vec![
            evt("notes/a.md", b"a1"),
            evt("notes/b.md", b"b1"),
            evt("notes/c.md", b"c1"),
            evt("notes/a.md", b"a2"), // same path as a1 → same sequential chain
        ]);
        let client = make_client(&srv.url(), journal.clone()).await;

        let outcomes = client.drain_once().await;
        assert_eq!(
            outcomes.len(),
            4,
            "every event is pushed (no collapse — preserves version history)"
        );
        assert!(
            outcomes
                .iter()
                .all(|(_, o)| matches!(o, PushOutcome::Sent { .. })),
            "all four accepted"
        );
        assert_eq!(journal.len(), 0, "journal fully drained (batch-acked)");
        let mut paths: Vec<&str> = outcomes.iter().map(|(e, _)| e.path.as_str()).collect();
        paths.sort();
        paths.dedup();
        assert_eq!(paths, vec!["notes/a.md", "notes/b.md", "notes/c.md"]);
    }

    #[tokio::test]
    async fn lazy_none_content_reads_from_disk_at_drain() {
        // A content_bytes: None event must read the file body from the vault
        // root at drain time and POST those bytes.
        let vault = TempDir::new().unwrap();
        let rel = "notes/lazy.md";
        let body = b"lazily-read-body";
        let abs = vault.path().join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, body).unwrap();

        let mut srv = Server::new_async().await;
        // Assert the server receives the base64 of the on-disk body.
        let expected_b64 = B64.encode(body);
        let m = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::PartialJsonString(format!(
                r#"{{"content":"{expected_b64}"}}"#
            )))
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":"h","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .expect(1)
            .create_async()
            .await;

        let lazy = PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: crate::push_journal::new_event_id(),
            path: rel.to_string(),
            action: PushAction::Modify,
            base_hash: PushBase::KnownBase("0".repeat(64)),
            content_sha: sha256_hex(body),
            content_bytes: None,
            queued_at: Utc::now(),
            device_id: "dev-test".into(),
        };
        let (_d, journal) = make_journal_with(vec![lazy]);
        let client =
            make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf()).await;
        let outcomes = client.drain_once().await;
        assert_eq!(outcomes.len(), 1);
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        m.assert_async().await;
    }

    #[tokio::test]
    async fn lazy_none_content_vanished_file_skips_and_acks() {
        // File deleted since enqueue → skip + ack (no HTTP, no wedge).
        let vault = TempDir::new().unwrap();
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(0)
            .with_status(200)
            .create_async()
            .await;
        let lazy = PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: crate::push_journal::new_event_id(),
            path: "notes/gone.md".to_string(),
            action: PushAction::Modify,
            base_hash: PushBase::KnownBase("0".repeat(64)),
            content_sha: "a".repeat(64),
            content_bytes: None,
            queued_at: Utc::now(),
            device_id: "dev-test".into(),
        };
        let (_d, journal) = make_journal_with(vec![lazy]);
        let client =
            make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf()).await;
        let outcomes = client.drain_once().await;
        assert!(matches!(
            outcomes[0].1,
            PushOutcome::Skipped(SkipReason::FileVanished)
        ));
        // Ack'd → drained out of the journal.
        let j = journal.clone();
        assert_eq!(j.len(), 0);
        m.assert_async().await;
    }

    #[tokio::test]
    async fn failed_event_nacks_journal() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(500)
            .expect_at_least(1)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"hello")]);
        let client = make_client(&srv.url(), journal.clone()).await;
        let outcomes = client.drain_once().await;
        assert!(matches!(
            outcomes[0].1,
            PushOutcome::Failed(FailureReason::NetworkExhausted { .. })
        ));
        let j = journal.clone();
        assert_eq!(j.len(), 1, "failed event must stay in journal for retry");
    }

    #[tokio::test]
    async fn http_409_yields_conflict_unrecoverable() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_body(r#"{"expected_hash":"srv_hash"}"#)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"hello")]);
        let client = make_client(&srv.url(), journal.clone()).await;
        let outcomes = client.drain_once().await;
        match &outcomes[0].1 {
            PushOutcome::Failed(FailureReason::ConflictUnrecoverable { expected_hash }) => {
                assert_eq!(expected_hash.as_deref(), Some("srv_hash"));
            }
            other => panic!("expected ConflictUnrecoverable, got {other:?}"),
        }
        // Conflict is terminal — event was ack'd (resolver handles refetch+replay).
        let j = journal.clone();
        assert_eq!(j.len(), 0);
    }

    /// D4 (v0.4.28, M5a): HTTP 422 (non-UTF-8 / NUL content the server
    /// permanently rejects) must behave exactly like 400 - permanent reject,
    /// skip + ack, exactly ONE attempt, never the transient retry arm
    /// (which wedged the journal: 5 retries -> NetworkExhausted -> not acked
    /// -> retried every drain tick forever).
    #[tokio::test]
    async fn test_422_permanent_skip_and_ack() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(422)
            .with_body(r#"{"detail":"content is not valid UTF-8"}"#)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/bad.md", b"x")]);
        let client = make_client(&srv.url(), journal.clone()).await;

        let outcomes = client.drain_once().await;
        assert_eq!(outcomes.len(), 1);
        assert_eq!(
            outcomes[0].1,
            PushOutcome::Skipped(SkipReason::ServerRejected {
                status: 422,
                detail: "content is not valid UTF-8".to_string(),
            }),
            "422 must be a permanent ServerRejected skip carrying the server's detail"
        );
        // Acked: the journal entry is consumed, never retried.
        assert_eq!(
            journal.len(),
            0,
            "422 outcome must be acked (journal drained)"
        );
        m.assert_async().await; // exactly one HTTP attempt
    }

    /// WS-A A1 (TKT-17fc22e5 / TKT-8fc0b2a4): a 400 carries the server's
    /// `detail` into the skip reason. A mutation that drops the detail (empty
    /// string, or the status-only variant) fails this assertion.
    #[tokio::test]
    async fn test_400_server_rejected_carries_detail() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(400)
            .with_header("content-type", "application/json")
            .with_body(r#"{"detail":"invalid path"}"#)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/Untitled 1.canvas", b"{}")]);
        let tray: crate::tray_state::SharedTrayState =
            Arc::new(std::sync::RwLock::new(crate::tray_state::TrayState::new(
                "sub-test".into(),
                srv.url(),
                PathBuf::from("/nonexistent-vault-root"),
            )));
        let ledger = Arc::new(crate::rejected_ledger::RejectedLedger::in_memory());
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_tray_state(tray.clone())
            .with_rejected_ledger(ledger);

        let outcomes = client.drain_once().await;
        assert_eq!(outcomes.len(), 1);
        match &outcomes[0].1 {
            PushOutcome::Skipped(SkipReason::ServerRejected { status, detail }) => {
                assert_eq!(*status, 400);
                assert_eq!(detail, "invalid path", "the server's detail must survive");
            }
            other => panic!("expected ServerRejected, got {other:?}"),
        }
        // WS-A A6: counted, and the ledger gauge reflects the one rejected path.
        let h = tray.read().unwrap().push_health();
        assert_eq!(h.pushes_rejected_permanent, 1);
        assert_eq!(h.rejected_paths, 1);
        assert_eq!(
            journal.len(),
            0,
            "400 outcome must be acked (journal drained)"
        );
        m.assert_async().await;
    }

    // ---- WS-A A2 (TKT-17fc22e5 / TKT-8fc0b2a4): pre-push I3 check ----

    /// Positive controls for the scanner: a NUL at offset 0, at the last byte,
    /// and at a known interior offset; invalid UTF-8 at its decode offset; a
    /// clean fixture is `None`.
    #[test]
    fn i3_scanner_positive_controls() {
        assert_eq!(find_text_contract_violation(b"clean text\n"), None);
        assert_eq!(find_text_contract_violation(b""), None);
        assert_eq!(
            find_text_contract_violation(b"\0abc"),
            Some(TextContractViolation {
                kind: "nul",
                offset: 0
            })
        );
        assert_eq!(
            find_text_contract_violation(b"abc\0"),
            Some(TextContractViolation {
                kind: "nul",
                offset: 3
            })
        );
        let mut fx = b"---\ntitle: x\n---\nbody ".to_vec();
        let at = fx.len();
        fx.push(0);
        fx.extend_from_slice(b" tail\n");
        assert_eq!(
            find_text_contract_violation(&fx),
            Some(TextContractViolation {
                kind: "nul",
                offset: at
            })
        );
        // Invalid UTF-8: a lone continuation byte after 5 valid bytes.
        assert_eq!(
            find_text_contract_violation(b"hello\x80world"),
            Some(TextContractViolation {
                kind: "utf8",
                offset: 5
            })
        );
        // Both present: the earliest by offset wins.
        assert_eq!(
            find_text_contract_violation(b"ab\x80cd\0"),
            Some(TextContractViolation {
                kind: "utf8",
                offset: 2
            })
        );
        assert_eq!(
            find_text_contract_violation(b"a\0b\x80"),
            Some(TextContractViolation {
                kind: "nul",
                offset: 1
            })
        );
        // Multi-byte valid UTF-8 is fine.
        assert_eq!(find_text_contract_violation("héllo — ✓".as_bytes()), None);
    }

    /// A fixture with exactly one NUL at a known offset is refused with that
    /// offset, NOTHING is sent (the push mock expects 0 calls), the journal
    /// entry is acked, and the tray counter is incremented.
    #[tokio::test]
    async fn i3_nul_fixture_is_refused_with_offset_and_nothing_sent() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(0)
            .with_status(200)
            .create_async()
            .await;
        let mut fx = b"---\ntitle: x\n---\nbody ".to_vec();
        let at = fx.len();
        fx.push(0);
        fx.extend_from_slice(b" tail\n");
        let (_d, journal) = make_journal_with(vec![evt("notes/nul.md", &fx)]);
        let tray: crate::tray_state::SharedTrayState =
            Arc::new(std::sync::RwLock::new(crate::tray_state::TrayState::new(
                "sub-test".into(),
                srv.url(),
                PathBuf::from("/nonexistent-vault-root"),
            )));
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_tray_state(tray.clone());

        let outcomes = client.drain_once().await;
        assert_eq!(outcomes.len(), 1);
        assert_eq!(
            outcomes[0].1,
            PushOutcome::Skipped(SkipReason::LocalContractViolation {
                kind: "nul",
                offset: at
            }),
            "the NUL must be refused with its exact offset"
        );
        assert_eq!(journal.len(), 0, "a refused push is acked, never retried");
        assert_eq!(tray.read().unwrap().pushes_refused_local_i3, 1);
        m.assert_async().await;
    }

    /// Invalid UTF-8 is the second I3 violation class: refused with kind
    /// `utf8` at the decoder's failure offset, nothing sent.
    #[tokio::test]
    async fn i3_invalid_utf8_fixture_is_refused() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(0)
            .with_status(200)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/bad.md", b"ok\xff\xfe")]);
        let client = make_client(&srv.url(), journal.clone()).await;
        let outcomes = client.drain_once().await;
        assert_eq!(
            outcomes[0].1,
            PushOutcome::Skipped(SkipReason::LocalContractViolation {
                kind: "utf8",
                offset: 2
            })
        );
        assert_eq!(journal.len(), 0);
        m.assert_async().await;
    }

    /// Negative control: a clean fixture goes through the check untouched and
    /// is pushed exactly once.
    #[tokio::test]
    async fn i3_clean_fixture_is_pushed() {
        let body = b"---\ntitle: x\n---\nclean body\n";
        let sha = sha256_hex(body);
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(accepted_body(&sha))
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/clean.md", body)]);
        let client = make_client(&srv.url(), journal.clone()).await;
        let outcomes = client.drain_once().await;
        assert!(
            matches!(outcomes[0].1, PushOutcome::Sent { .. }),
            "clean content must be sent, got {:?}",
            outcomes[0].1
        );
        m.assert_async().await;
    }

    // ---- WS-A A3 (TKT-17fc22e5 / TKT-8fc0b2a4): rejected ledger ----

    /// A 400 records (path, sha of the sent bytes, status, reason); a second
    /// rejection of the same bytes bumps the count.
    #[tokio::test]
    async fn server_rejected_records_rejected_ledger_entry() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .expect(2)
            .with_status(400)
            .with_body(r#"{"detail":"invalid path"}"#)
            .create_async()
            .await;
        let body = b"{}";
        let (_d, journal) = make_journal_with(vec![evt("notes/Untitled 1.canvas", body)]);
        let ledger = Arc::new(crate::rejected_ledger::RejectedLedger::in_memory());
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_rejected_ledger(Arc::clone(&ledger));
        client.drain_once().await;
        let e = ledger.get("notes/Untitled 1.canvas").expect("ledgered");
        assert_eq!(e.content_sha256, sha256_hex(body));
        assert_eq!(e.status, 400);
        assert_eq!(e.reason, "invalid path");
        assert_eq!(e.count, 1);
        journal
            .append(evt("notes/Untitled 1.canvas", body))
            .unwrap();
        client.drain_once().await;
        assert_eq!(ledger.get("notes/Untitled 1.canvas").unwrap().count, 2);
        assert_eq!(ledger.len(), 1);
    }

    /// A local I3 refusal is ledgered with status 0 and the sha of the bytes
    /// that would have been sent.
    #[tokio::test]
    async fn local_i3_refusal_records_ledger_entry_with_status_zero() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .expect(0)
            .create_async()
            .await;
        let body = b"a\0b";
        let (_d, journal) = make_journal_with(vec![evt("notes/nul.md", body)]);
        let ledger = Arc::new(crate::rejected_ledger::RejectedLedger::in_memory());
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_rejected_ledger(Arc::clone(&ledger));
        client.drain_once().await;
        let e = ledger.get("notes/nul.md").expect("ledgered");
        assert_eq!(e.status, crate::rejected_ledger::STATUS_LOCAL_I3);
        assert_eq!(e.content_sha256, sha256_hex(body));
        assert!(
            e.reason.contains("nul") && e.reason.contains("offset 1"),
            "{}",
            e.reason
        );
    }

    /// An accepted push clears the path from the ledger.
    #[tokio::test]
    async fn sent_clears_rejected_ledger_entry() {
        let body = b"fixed content\n";
        let sha = sha256_hex(body);
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(accepted_body(&sha))
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", body)]);
        let ledger = Arc::new(crate::rejected_ledger::RejectedLedger::in_memory());
        ledger
            .record("notes/a.md", "old-rejected-sha", 400, "invalid path")
            .unwrap();
        ledger.record("notes/other.md", "x", 422, "nul").unwrap();
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_rejected_ledger(Arc::clone(&ledger));
        let out = client.drain_once().await;
        assert!(
            matches!(out[0].1, PushOutcome::Sent { .. }),
            "{:?}",
            out[0].1
        );
        assert!(
            ledger.get("notes/a.md").is_none(),
            "Sent must clear the path"
        );
        assert_eq!(ledger.len(), 1, "other paths untouched");
    }

    /// AR-015 (d): a ledger persistence failure logs ERROR and the rejection
    /// is STILL acked (I47) — the path simply re-queues next pass.
    #[cfg(unix)]
    #[tokio::test]
    async fn ledger_persist_failure_still_acks_the_rejection() {
        use std::os::unix::fs::PermissionsExt;
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(400)
            .with_body(r#"{"detail":"invalid path"}"#)
            .create_async()
            .await;
        let ldir = TempDir::new().unwrap();
        let ledger = Arc::new(crate::rejected_ledger::RejectedLedger::load(
            &crate::state_io::StateDir::for_test_scoped(
                ldir.path(),
                crate::state_io::Scope::ConfigDir,
            ),
        ));
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"{}")]);
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_rejected_ledger(Arc::clone(&ledger));
        // The atomic replace cannot create its temp file in a read-only dir.
        std::fs::set_permissions(ldir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
        let out = client.drain_once().await;
        std::fs::set_permissions(ldir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            matches!(
                out[0].1,
                PushOutcome::Skipped(SkipReason::ServerRejected { status: 400, .. })
            ),
            "{:?}",
            out[0].1
        );
        assert_eq!(
            journal.len(),
            0,
            "still acked (I47) despite the ledger write failure"
        );
        assert!(ledger.get("notes/a.md").is_some(), "row kept in memory");
    }

    /// AR-015 (f): ordering is server response -> durable ledger row -> ack. A
    /// crash injected between the ledger write and the ack (the event is
    /// processed, the cursor never acked) leaves the row on disk: after a
    /// "restart" (fresh ledger loaded from the same dir) the next
    /// reconciliation pass does NOT queue the path, and the journaled event
    /// replays exactly once (no storm).
    #[tokio::test]
    async fn crash_between_ledger_write_and_ack_leaves_entry_present() {
        let mut srv = Server::new_async().await;
        let push = srv
            .mock("POST", "/api/sync/push")
            .expect(2)
            .with_status(400)
            .with_body(r#"{"detail":"invalid path"}"#)
            .create_async()
            .await;
        let rel = "notes/Untitled 1.canvas";
        let body = b"{}";
        let vault = TempDir::new().unwrap();
        std::fs::create_dir_all(vault.path().join("notes")).unwrap();
        std::fs::write(vault.path().join(rel), body).unwrap();
        let ldir = TempDir::new().unwrap();
        let ledger_sd = || {
            crate::state_io::StateDir::for_test_scoped(
                ldir.path(),
                crate::state_io::Scope::ConfigDir,
            )
        };
        let ledger = Arc::new(crate::rejected_ledger::RejectedLedger::load(&ledger_sd()));
        let (_d, journal) = make_journal_with(vec![evt(rel, body)]);
        let client = make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf())
            .await
            .with_rejected_ledger(Arc::clone(&ledger));

        // Process the event WITHOUT the drain fold => ledger written, no ack.
        let (events, _cursors): (Vec<PushEvent>, Vec<JournalCursor>) =
            journal.drain(8).unwrap().into_iter().unzip();
        let out = client.process_event(&events[0]).await;
        assert!(matches!(
            out,
            PushOutcome::Skipped(SkipReason::ServerRejected { .. })
        ));
        assert_eq!(
            journal.len(),
            1,
            "crash before ack: the cursor is still journaled"
        );
        drop(client);
        drop(ledger);

        // "Restart": the row is on disk.
        let ledger2 = Arc::new(crate::rejected_ledger::RejectedLedger::load(&ledger_sd()));
        let e = ledger2.get(rel).expect("entry survives the crash");
        assert_eq!(e.content_sha256, sha256_hex(body));
        assert_eq!(e.status, 400);

        // Next reconciliation pass does NOT queue the path.
        let _recon = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(format!(
                r#"{{"deltas":[{{"path":"{rel}","state":"missing-on-server"}}]}}"#
            ))
            .expect(1)
            .create_async()
            .await;
        let api = Arc::new(ApiClient::new(&srv.url(), "vsk_test").unwrap());
        let vr = crate::verify_repair::VerifyRepair::new(
            vault.path().to_path_buf(),
            Arc::clone(&api),
            journal.clone(),
            "dev-test".into(),
            crate::verify_repair::VerifyRepairConfig::default(),
        )
        .with_rejected_ledger(Arc::clone(&ledger2));
        let report = vr.run().await.unwrap();
        assert_eq!(
            report.modify_count, 0,
            "ledgered bytes are not re-queued after the restart"
        );
        assert_eq!(report.rejected_skipped_count, 1);
        assert_eq!(
            journal.len(),
            1,
            "only the pre-crash journaled event remains"
        );

        // The surviving journaled event replays exactly once and is acked.
        let client2 =
            make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf())
                .await
                .with_rejected_ledger(Arc::clone(&ledger2));
        let out = client2.drain_once().await;
        assert_eq!(out.len(), 1);
        assert_eq!(journal.len(), 0);
        assert_eq!(ledger2.get(rel).unwrap().count, 2);
        push.assert_async().await; // 1 pre-crash + 1 replay; no storm
    }

    /// I29 (S513, TKT-2dc9a17e): a file_watcher push enqueues base_hash=None and
    /// delegates base-sourcing to the push_client (see file_watcher::to_push_event).
    /// The push MUST backfill the CAS base from the shadow store (our last-known
    /// server hash) — NOT send "". Sending "" made the server reject every
    /// divergent already-synced-note push as a CAS conflict (base "" + row exists
    /// → 409) → D4 stash → conflict-copy avalanche. With the shadow base on the
    /// wire the server sees base == current → accepts (operator-ratified local
    /// wins). This asserts the BASE ON THE WIRE is the shadow hash.
    #[tokio::test]
    async fn modify_with_none_base_backfills_cas_base_from_shadow() {
        let server_hash = "a".repeat(64); // the shadow's last-known server hash
        let mut srv = Server::new_async().await;
        // The mock ONLY matches if the request carries base_hash == shadow hash;
        // if the fix regresses to "" the request won't match → push not Sent.
        let m = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::PartialJsonString(format!(
                r#"{{"base_hash":"{server_hash}"}}"#
            )))
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":"h","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .expect(1)
            .create_async()
            .await;

        // file_watcher-style event: base_hash=None, Modify, content differs from
        // the shadow (a genuine local edit on an already-synced note).
        let fw_evt = PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: crate::push_journal::new_event_id(),
            path: "notes/edited.md".to_string(),
            action: PushAction::Modify,
            base_hash: PushBase::Unknown,
            content_sha: sha256_hex(b"new local body"),
            content_bytes: Some(b"new local body".to_vec()),
            queued_at: Utc::now(),
            device_id: "dev-test".into(),
        };
        let (_d, journal) = make_journal_with(vec![fw_evt]);

        let sdir = TempDir::new().unwrap();
        let shadow = crate::sync_shadow::ShadowStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("shadow_hashes.json")),
        );
        shadow.record("notes/edited.md", &server_hash);
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_shadow_store(shadow);

        let outcomes = client.drain_once().await;
        assert!(
            matches!(outcomes[0].1, PushOutcome::Sent { .. }),
            "shadow-backfilled base must let the push be accepted, got {:?}",
            outcomes[0].1
        );
        m.assert_async().await; // proves base_hash on the wire == shadow hash
    }

    /// I29 corollary: a genuine NEW file (Modify/None base, NO shadow entry) must
    /// still send base "" so the server CREATEs the row — the backfill must never
    /// invent a base out of thin air.
    #[tokio::test]
    async fn modify_with_none_base_and_no_shadow_entry_sends_empty_base() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::PartialJsonString(
                r#"{"base_hash":""}"#.to_string(),
            ))
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":"h","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .expect(1)
            .create_async()
            .await;

        let fw_evt = PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: crate::push_journal::new_event_id(),
            path: "notes/brand-new.md".to_string(),
            action: PushAction::Modify,
            base_hash: PushBase::Unknown,
            content_sha: sha256_hex(b"brand new"),
            content_bytes: Some(b"brand new".to_vec()),
            queued_at: Utc::now(),
            device_id: "dev-test".into(),
        };
        let (_d, journal) = make_journal_with(vec![fw_evt]);

        // Shadow store present but EMPTY (no entry for this path).
        let sdir = TempDir::new().unwrap();
        let shadow = crate::sync_shadow::ShadowStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("shadow_hashes.json")),
        );
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_shadow_store(shadow);

        let outcomes = client.drain_once().await;
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        m.assert_async().await;
    }

    /// S520 (TKT-2c2e9d0f): a DELETE of an already-synced note must backfill the
    /// CAS base from the shadow (the last-known server hash), NOT send "". The
    /// prior `Delete => None` sent base_hash="" which the server's delete-CAS
    /// refuses whenever a reconcile-state row exists (base "" + row → 409), so
    /// every delete of a synced note 409'd as ConflictUnrecoverable and was
    /// dropped → deletes never propagated. This asserts the BASE ON THE WIRE for a
    /// delete is the shadow hash, letting the server see base == current → delete.
    #[tokio::test]
    async fn delete_with_none_base_backfills_cas_base_from_shadow() {
        let server_hash = "b".repeat(64); // shadow's last-known server hash
        let mut srv = Server::new_async().await;
        // Mock matches ONLY if the delete carries base_hash == shadow hash; a
        // regression to "" would not match → push not Sent.
        let m = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::PartialJsonString(format!(
                r#"{{"action":"delete","base_hash":"{server_hash}"}}"#
            )))
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":"","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .expect(1)
            .create_async()
            .await;

        // file_watcher-style delete event: base_hash=None, no content body.
        let fw_evt = PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: crate::push_journal::new_event_id(),
            path: "notes/deleted.md".to_string(),
            action: PushAction::Delete,
            base_hash: PushBase::Unknown,
            content_sha: String::new(),
            content_bytes: None,
            queued_at: Utc::now(),
            device_id: "dev-test".into(),
        };
        let (_d, journal) = make_journal_with(vec![fw_evt]);

        let sdir = TempDir::new().unwrap();
        let shadow = crate::sync_shadow::ShadowStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("shadow_hashes.json")),
        );
        shadow.record("notes/deleted.md", &server_hash);
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_shadow_store(shadow);

        let outcomes = client.drain_once().await;
        assert!(
            matches!(outcomes[0].1, PushOutcome::Sent { .. }),
            "shadow-backfilled delete base must let the delete be accepted, got {:?}",
            outcomes[0].1
        );
        m.assert_async().await; // proves base_hash on the wire == shadow hash
    }

    /// D4 (S511, TKT-2dc9a17e): a local push that loses the server CAS race
    /// (409) must PRESERVE the local bytes it tried to push as a
    /// `.conflict-from-*` sibling BEFORE the journal entry is acked, so a losing
    /// local edit is never silently dropped. Pre-S511 the 409 just returned
    /// ConflictUnrecoverable and dropped the bytes.
    #[tokio::test]
    async fn cas_409_stashes_local_bytes_before_ack() {
        let vault = TempDir::new().unwrap();
        std::fs::create_dir_all(vault.path().join("notes")).unwrap();

        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_body(r#"{"expected_hash":"srv_hash"}"#)
            .create_async()
            .await;

        let body = b"my local edit that lost the CAS race";
        let (_d, journal) = make_journal_with(vec![evt("notes/raced.md", body)]);
        let client =
            make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf()).await;

        let outcomes = client.drain_once().await;
        assert!(matches!(
            outcomes[0].1,
            PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
        ));

        // The local bytes were preserved as a conflict-from sibling under the
        // vault root, NOT silently dropped.
        let dir = vault.path().join("notes");
        let stash: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".conflict-from-"))
            .collect();
        assert_eq!(
            stash.len(),
            1,
            "CAS-409 must stash the losing local bytes, got {stash:?}"
        );
        let stashed = std::fs::read(dir.join(&stash[0])).unwrap();
        assert_eq!(
            stashed, body,
            "stash must hold the exact local bytes pushed"
        );
    }

    /// R1 + R3 (TKT-372e31b2): the dominant false-conflict generator.
    ///
    /// file_watcher pushes are LAZY, so on a 409 the bytes we tried to push are
    /// byte-for-byte the live canonical file. The old code stashed them anyway -
    /// one junk `.conflict-from-*` sibling per local-bytes-change, which for a
    /// single-writer nonce-per-rewrite file like `_sync/canary-<host>.md` is one
    /// per session-init. That is the R1 violation and the 16,086-fork fleet-wide
    /// count. Requirement: ZERO forks when the stash would preserve nothing, and
    /// the bytes must still be on disk afterwards (nothing lost).
    ///
    /// FAILS ON THE OLD CODE: `stash_local_on_conflict` was called
    /// unconditionally, so this asserted-empty directory held one fork.
    #[tokio::test]
    async fn causal_409_does_not_fork_when_pushed_bytes_are_the_canonical_file() {
        let vault = TempDir::new().unwrap();
        let dir = vault.path().join("_sync");
        std::fs::create_dir_all(&dir).unwrap();

        // The single-writer canary, as it sits on disk right now.
        let canary = "---\ntype: sync-canary\nhost: trinity\n---\nnonce: trinity-1785615447\n";
        let target = dir.join("canary-trinity.md");
        std::fs::write(&target, canary).unwrap();

        // The causal gate fail-closes on unknown lineage (base_seq=None) -> 409.
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_body(r#"{"expected_hash":"srv_hash"}"#)
            .create_async()
            .await;

        // A LAZY event, exactly as file_watcher emits it: content_bytes = None,
        // so process_event reads the canonical file at drain time.
        let lazy = PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: "lazy-1".into(),
            path: "_sync/canary-trinity.md".into(),
            action: PushAction::Modify,
            // Watcher events carry an unknown base (v0.4.36 PushBase shape).
            base_hash: PushBase::Unknown,
            content_sha: sha256_hex(canary.as_bytes()),
            content_bytes: None,
            queued_at: chrono::Utc::now(),
            device_id: "dev-test".into(),
        };
        let (_d, journal) = make_journal_with(vec![lazy]);
        let client =
            make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf()).await;

        let outcomes = client.drain_once().await;
        assert!(matches!(
            outcomes[0].1,
            PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
        ));

        let forks: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".conflict-from-"))
            .collect();
        assert!(
            forks.is_empty(),
            "a 409 whose pushed bytes ARE the canonical file must mint no fork, found {forks:?}"
        );
        // Nothing was lost: the bytes are still where they always were.
        assert_eq!(std::fs::read_to_string(&target).unwrap(), canary);
    }

    /// The other half of the same guard: when the pushed bytes are NOT at the
    /// canonical path (the file changed or vanished since drain), they exist
    /// nowhere else and MUST still be preserved. This is the genuine S511 D4
    /// case and it keeps working.
    #[tokio::test]
    async fn cas_409_still_stashes_when_bytes_are_not_the_canonical_file() {
        let vault = TempDir::new().unwrap();
        let dir = vault.path().join("notes");
        std::fs::create_dir_all(&dir).unwrap();
        // The canonical file now holds DIFFERENT bytes than the event carries.
        std::fs::write(dir.join("raced.md"), b"the file moved on since drain").unwrap();

        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_body(r#"{"expected_hash":"srv_hash"}"#)
            .create_async()
            .await;

        let body = b"bytes that exist ONLY in the journal event";
        let (_d, journal) = make_journal_with(vec![evt("notes/raced.md", body)]);
        let client =
            make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf()).await;

        let outcomes = client.drain_once().await;
        assert!(matches!(
            outcomes[0].1,
            PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
        ));

        let forks: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".conflict-from-"))
            .collect();
        assert_eq!(
            forks.len(),
            1,
            "bytes not at their canonical path must still be preserved, got {forks:?}"
        );
        assert_eq!(std::fs::read(dir.join(&forks[0])).unwrap(), body);
    }

    #[tokio::test]
    async fn unauthorized_does_not_retry() {
        let mut srv = Server::new_async().await;
        // Expect EXACTLY one hit — no retry on 401.
        let m = srv
            .mock("POST", "/api/sync/push")
            .with_status(401)
            .expect(1)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"hello")]);
        let client = make_client(&srv.url(), journal.clone()).await;
        let outcomes = client.drain_once().await;
        assert!(matches!(
            outcomes[0].1,
            PushOutcome::Failed(FailureReason::Unauthorized)
        ));
        m.assert_async().await;
    }

    /// TKT-8fc0b2a4 (A5) + Sync Contract I47/I48: a 401 is a terminal
    /// outcome - the entry is ACKED (journal len 0, no retry inside the
    /// drain) - and the drain then STANDS DOWN: three ticks under the
    /// cooldown make no network call and the journal does not grow. At
    /// expiry one health probe decides: a 401 probe re-arms (still failed);
    /// a 200 probe clears the episode. Nothing is lost: see the companion
    /// test for reconciliation re-deriving the acked edit.
    #[tokio::test]
    async fn auth_failure_acks_per_i47_stands_down_and_probe_decides() {
        let mut srv = Server::new_async().await;
        let m_push = srv
            .mock("POST", "/api/sync/push")
            .with_status(401)
            .expect(1)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"hello")]);
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_auth_backoff(Duration::from_millis(120), Duration::from_millis(120));
        assert_eq!(journal.len(), 1);

        // Tick 1: 401 -> Failed(Unauthorized), acked per I47, cooldown armed.
        let outcomes = client.drain_once().await;
        assert!(matches!(
            outcomes[0].1,
            PushOutcome::Failed(FailureReason::Unauthorized)
        ));
        assert_eq!(journal.len(), 0, "I47: a 401 is terminal and acked");
        assert!(client.auth_failed());

        // Ticks 2-4 (inside the cooldown): no network, journal does not grow.
        for i in 0..3 {
            let outcomes = client.drain_once().await;
            assert!(
                outcomes.is_empty(),
                "cooldown tick {i} must make no attempt"
            );
            assert_eq!(journal.len(), 0, "the journal must not grow under cooldown");
        }
        m_push.assert_async().await; // exactly ONE push attempt so far

        // Expiry: the probe answers 401 -> re-armed, still failed, no push.
        let m_probe_401 = srv
            .mock("GET", "/api/sync/health")
            .with_status(401)
            .expect(1)
            .create_async()
            .await;
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert!(client.drain_once().await.is_empty());
        assert!(client.auth_failed(), "a 401 probe keeps the episode open");
        m_probe_401.assert_async().await;
        m_push.assert_async().await; // still ONE push attempt

        // Next expiry: the probe answers 200 -> the episode closes.
        let m_probe_200 = srv
            .mock("GET", "/api/sync/health")
            .with_status(200)
            .with_body(
                r#"{"subscriber_id":"x","scope_roots":[],"scope_excludes":[],"materializer_mode":"live","shadow_path":null}"#,
            )
            .expect(1)
            .create_async()
            .await;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let outcomes = client.drain_once().await;
        assert!(outcomes.is_empty(), "nothing journaled yet: {outcomes:?}");
        assert!(!client.auth_failed(), "a 200 probe closes the auth episode");
        m_probe_200.assert_async().await;
        m_push.assert_async().await; // the drain made no push on an empty journal
    }

    /// TKT-8fc0b2a4 (A5): the edit acked on the 401 is NOT lost. After the
    /// probe clears the cooldown, a reconciliation pass sees the file's hash
    /// differ from the shadow (shadow == server hash => genuine local edit),
    /// re-queues the path, and the next drain Sends it.
    #[tokio::test]
    async fn after_probe_200_reconciliation_requeues_the_acked_edit_and_it_is_sent() {
        use crate::sync_shadow::ShadowStore;
        use crate::verify_repair::{VerifyRepair, VerifyRepairConfig};

        let vault = TempDir::new().unwrap();
        let rel = "notes/a.md";
        let body = b"alpha-local";
        std::fs::create_dir_all(vault.path().join("notes")).unwrap();
        std::fs::write(vault.path().join(rel), body).unwrap();

        let mut srv = Server::new_async().await;
        let m_push_401 = srv
            .mock("POST", "/api/sync/push")
            .with_status(401)
            .expect(1)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt(rel, body)]);
        let client = make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf())
            .await
            .with_auth_backoff(Duration::from_millis(100), Duration::from_millis(100));

        // The 401: acked per I47, episode open.
        let outcomes = client.drain_once().await;
        assert!(matches!(
            outcomes[0].1,
            PushOutcome::Failed(FailureReason::Unauthorized)
        ));
        assert_eq!(journal.len(), 0);
        m_push_401.assert_async().await;

        // Credentials recover: the probe answers 200 and the gate clears.
        let _m_health = srv
            .mock("GET", "/api/sync/health")
            .with_status(200)
            .with_body(
                r#"{"subscriber_id":"x","scope_roots":[],"scope_excludes":[],"materializer_mode":"live","shadow_path":null}"#,
            )
            .create_async()
            .await;
        tokio::time::sleep(Duration::from_millis(140)).await;
        assert!(client.drain_once().await.is_empty());
        assert!(!client.auth_failed());

        // Reconciliation: local differs from the server ("drift"); the shadow
        // equals the server's current hash, so the difference is a genuine
        // local edit and the path is re-queued as a push.
        let _m_recon = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(
                r#"{"deltas":[{"path":"notes/a.md","state":"drift","server_hash":"deadbeef"}]}"#,
            )
            .create_async()
            .await;
        let sdir = TempDir::new().unwrap();
        let shadow = ShadowStore::load(&crate::state_io::StateDir::for_test_file(
            &sdir.path().join("shadow_hashes.json"),
        ));
        shadow.record(rel, "deadbeef");
        let vr = VerifyRepair::new(
            vault.path().to_path_buf(),
            Arc::new(ApiClient::new(&srv.url(), "vsk_test").unwrap()),
            journal.clone(),
            "dev-test".into(),
            VerifyRepairConfig::default(),
        )
        .with_shadow(shadow);
        let report = vr.run().await.unwrap();
        assert_eq!(report.modify_count, 1, "reconciliation re-derived the edit");
        assert_eq!(journal.len(), 1, "the acked edit is back in the journal");

        // The server accepts: the re-derived edit is Sent.
        let m_push_200 = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(r#"{"status":"accepted","content_hash":"deadbeef"}"#)
            .expect(1)
            .create_async()
            .await;
        let outcomes = client.drain_once().await;
        assert_eq!(outcomes.len(), 1);
        assert!(
            matches!(outcomes[0].1, PushOutcome::Sent { .. }),
            "expected Sent after recovery, got {:?}",
            outcomes[0].1
        );
        assert_eq!(journal.len(), 0);
        m_push_200.assert_async().await;
    }

    /// TKT-8fc0b2a4 (A5): 403 (subscriber revoked) takes the same path as
    /// 401 - acked per I47, cooldown armed, the next tick makes no call.
    #[tokio::test]
    async fn forbidden_acks_and_arms_cooldown() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .with_status(403)
            .expect(1)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/b.md", b"hello")]);
        let client = make_client(&srv.url(), journal.clone()).await;
        let outcomes = client.drain_once().await;
        assert!(matches!(
            outcomes[0].1,
            PushOutcome::Failed(FailureReason::Forbidden)
        ));
        assert_eq!(journal.len(), 0, "I47: a 403 is terminal and acked");
        assert!(client.auth_failed());
        // Production cooldown (30 s): the next tick is suppressed, no network.
        assert!(client.drain_once().await.is_empty());
        m.assert_async().await;
    }

    /// R1 (gate-11 on PR #46, TKT-2eb6f5bf): a 403 whose body names a
    /// subscriber WRITE POLICY is not an auth failure. With a VALID token the
    /// server answers `{"detail":"subscriber is read-only"}` (or shadow-mode)
    /// to every push; before R1 that opened a PUSH AUTH FAILURE episode
    /// ("un-revoke or re-pair"), armed the 30 s..10 min cooldown and stood
    /// the whole drain down. Required: `Skipped(ServerRejected{403, reason})`,
    /// the entry acked (I47), the bytes ledgered (no re-queue storm), NO auth
    /// episode (`auth_failed()` false), and the NEXT tick still talks to the
    /// server (no cooldown) — proven by the mock seeing the second push.
    #[tokio::test]
    async fn policy_403_is_server_rejected_not_an_auth_episode() {
        for detail in [
            "subscriber is read-only",
            "subscriber is shadow-mode (observer); pushes not accepted",
        ] {
            let mut srv = Server::new_async().await;
            let m = srv
                .mock("POST", "/api/sync/push")
                .with_status(403)
                .with_header("content-type", "application/json")
                .with_body(format!(r#"{{"detail":"{detail}"}}"#))
                .expect(2)
                .create_async()
                .await;
            let (_d, journal) = make_journal_with(vec![evt("notes/ro.md", b"hello")]);
            let ledger = Arc::new(crate::rejected_ledger::RejectedLedger::in_memory());
            let client = make_client(&srv.url(), journal.clone())
                .await
                .with_rejected_ledger(Arc::clone(&ledger));

            let outcomes = client.drain_once().await;
            assert_eq!(outcomes.len(), 1, "{detail}");
            match &outcomes[0].1 {
                PushOutcome::Skipped(SkipReason::ServerRejected { status, detail: d }) => {
                    assert_eq!(*status, 403, "{detail}");
                    assert_eq!(d, detail, "the server's own reason is carried");
                }
                other => panic!("[{detail}] expected ServerRejected, got {other:?}"),
            }
            assert_eq!(journal.len(), 0, "[{detail}] I47: terminal, acked");
            let row = ledger
                .get("notes/ro.md")
                .unwrap_or_else(|| panic!("[{detail}] the rejected bytes are ledgered"));
            assert_eq!(row.status, 403);
            assert_eq!(row.reason, detail);
            assert!(
                !client.auth_failed(),
                "[{detail}] a policy 403 must NEVER open an auth episode"
            );
            // The second tick is NOT suppressed: the drain still talks to
            // the server (the mock's expect(2) asserts the call happened).
            journal
                .append(evt("notes/ro2.md", b"again"))
                .expect("journal append");
            let again = client.drain_once().await;
            assert_eq!(
                again.len(),
                1,
                "[{detail}] no cooldown stood the drain down"
            );
            assert!(
                matches!(
                    again[0].1,
                    PushOutcome::Skipped(SkipReason::ServerRejected { status: 403, .. })
                ),
                "[{detail}] got {:?}",
                again[0].1
            );
            assert!(!client.auth_failed(), "[{detail}] still no episode");
            m.assert_async().await;
        }
    }

    /// R1 negative control: a 403 that names the CREDENTIAL ("Device
    /// revoked", or no body at all) still takes the auth path — acked,
    /// cooldown armed, episode open, next tick silent. The classifier must
    /// not widen into every 403.
    #[tokio::test]
    async fn credential_403_still_arms_the_auth_episode() {
        for body in [Some(r#"{"detail":"Device revoked"}"#), None] {
            let mut srv = Server::new_async().await;
            let mut mock = srv.mock("POST", "/api/sync/push").with_status(403);
            if let Some(b) = body {
                mock = mock
                    .with_header("content-type", "application/json")
                    .with_body(b);
            }
            let m = mock.expect(1).create_async().await;
            let (_d, journal) = make_journal_with(vec![evt("notes/rv.md", b"hello")]);
            let ledger = Arc::new(crate::rejected_ledger::RejectedLedger::in_memory());
            let client = make_client(&srv.url(), journal.clone())
                .await
                .with_rejected_ledger(Arc::clone(&ledger));
            let outcomes = client.drain_once().await;
            assert!(
                matches!(outcomes[0].1, PushOutcome::Failed(FailureReason::Forbidden)),
                "[{body:?}] got {:?}",
                outcomes[0].1
            );
            assert_eq!(journal.len(), 0, "[{body:?}] I47: acked");
            assert!(
                ledger.get("notes/rv.md").is_none(),
                "[{body:?}] not ledgered"
            );
            assert!(client.auth_failed(), "[{body:?}] the auth episode opens");
            assert!(
                client.drain_once().await.is_empty(),
                "[{body:?}] cooldown: next tick makes no call"
            );
            m.assert_async().await;
        }
    }

    #[test]
    fn retry_backoff_capped_at_max_backoff_ms() {
        // initial=500 max=60_000 — at attempt=20, 500 * 2^20 = 524_288_000
        // should clamp to 60_000.
        assert_eq!(compute_backoff(0, 500, 60_000), 500);
        assert_eq!(compute_backoff(1, 500, 60_000), 1000);
        assert_eq!(compute_backoff(2, 500, 60_000), 2000);
        assert_eq!(compute_backoff(20, 500, 60_000), 60_000);
        assert_eq!(compute_backoff(100, 500, 60_000), 60_000);
    }

    #[test]
    fn extension_check_canvas_allowed() {
        let cfg = config_for_test();
        assert!(check_extension("foo.canvas", &cfg.allowed_extensions).is_none());
        assert!(check_extension("foo.MD", &cfg.allowed_extensions).is_none());
        assert!(check_extension("foo.png", &cfg.allowed_extensions).is_some());
    }

    // ---- v0.3 tray-wire-up sanity ----

    fn make_shared_tray() -> crate::tray_state::SharedTrayState {
        std::sync::Arc::new(std::sync::RwLock::new(crate::tray_state::TrayState::new(
            "sub".into(),
            "https://x".into(),
            std::path::PathBuf::from("/v"),
        )))
    }

    #[tokio::test]
    async fn push_client_increments_tray_on_sent() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":"h","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"hello")]);
        let tray = make_shared_tray();
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_tray_state(tray.clone());
        let __out = client.drain_once().await;
        eprintln!(
            "DRAIN_OUT: {:?}",
            __out
                .iter()
                .map(|(e, o)| (e.path.clone(), format!("{o:?}")))
                .collect::<Vec<_>>()
        );
        let s = tray.read().unwrap();
        assert_eq!(s.uploads_sent, 1);
        assert_eq!(s.uploads_failed, 0);
        assert_eq!(s.uploads_pending, 0);
        assert!(s.uploads_last_at.is_some());
    }

    #[tokio::test]
    async fn push_client_increments_tray_on_failed() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(500)
            .expect_at_least(1)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"hello")]);
        let tray = make_shared_tray();
        let client = make_client(&srv.url(), journal.clone())
            .await
            .with_tray_state(tray.clone());
        let _ = client.drain_once().await;
        let s = tray.read().unwrap();
        assert_eq!(s.uploads_sent, 0);
        assert_eq!(s.uploads_failed, 1);
        // Event nack'd → still in journal.
        assert_eq!(s.uploads_pending, 1);
    }

    // ---- B4: per-sync_root push_client tests --------------------------------

    /// B4: the push_client resolves lazy content_bytes reads relative to
    /// the `vault_root` it was constructed with (the sync_root.path), NOT
    /// any global vaults_root or working directory.
    ///
    /// Two separate vault roots (root_a, root_b) each contain a file at the
    /// SAME relative path ("notes/shared.md"). A PushClient constructed for
    /// root_a must read from root_a; one for root_b reads from root_b.
    #[tokio::test]
    async fn lazy_read_uses_passed_vault_root_not_global() {
        let root_a = TempDir::new().unwrap();
        let root_b = TempDir::new().unwrap();

        let rel = "notes/shared.md";
        let body_a = b"content-from-root-a";
        let body_b = b"content-from-root-b";

        std::fs::create_dir_all(root_a.path().join("notes")).unwrap();
        std::fs::create_dir_all(root_b.path().join("notes")).unwrap();
        std::fs::write(root_a.path().join(rel), body_a).unwrap();
        std::fs::write(root_b.path().join(rel), body_b).unwrap();

        // Build two servers, each asserting on the content they receive.
        let expected_b64_a = B64.encode(body_a);
        let expected_b64_b = B64.encode(body_b);

        let mut srv_a = Server::new_async().await;
        let m_a = srv_a
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::PartialJsonString(format!(
                r#"{{"content":"{expected_b64_a}"}}"#
            )))
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":"h","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .expect(1)
            .create_async()
            .await;

        let mut srv_b = Server::new_async().await;
        let m_b = srv_b
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::PartialJsonString(format!(
                r#"{{"content":"{expected_b64_b}"}}"#
            )))
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":2,"content_hash":"h","server_hash":null,"server_seq":null,"merged_content":null,"message":null}"#,
            )
            .expect(1)
            .create_async()
            .await;

        let lazy_evt = |device_suffix: &str| PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: crate::push_journal::new_event_id(),
            path: rel.to_string(),
            action: PushAction::Modify,
            base_hash: PushBase::KnownBase("0".repeat(64)),
            content_sha: "a".repeat(64),
            content_bytes: None, // lazy — will be read from vault_root at drain time
            queued_at: chrono::Utc::now(),
            device_id: format!("dev-{device_suffix}"),
        };

        let (_da, journal_a) = make_journal_with(vec![lazy_evt("a")]);
        let (_db, journal_b) = make_journal_with(vec![lazy_evt("b")]);

        let client_a =
            make_client_with_root(&srv_a.url(), journal_a.clone(), root_a.path().to_path_buf())
                .await;
        let client_b =
            make_client_with_root(&srv_b.url(), journal_b.clone(), root_b.path().to_path_buf())
                .await;

        // Each client drains its journal. Mockito asserts the server received
        // the correct body for each root.
        let outcomes_a = client_a.drain_once().await;
        assert_eq!(outcomes_a.len(), 1);
        assert!(
            matches!(outcomes_a[0].1, PushOutcome::Sent { .. }),
            "client_a should send; got {:?}",
            outcomes_a[0].1
        );

        let outcomes_b = client_b.drain_once().await;
        assert_eq!(outcomes_b.len(), 1);
        assert!(
            matches!(outcomes_b[0].1, PushOutcome::Sent { .. }),
            "client_b should send; got {:?}",
            outcomes_b[0].1
        );

        m_a.assert_async().await;
        m_b.assert_async().await;
    }

    /// B4: pushed paths are relative to the sync_root the PushClient was
    /// constructed for. The `path` field on the PushEvent is already the
    /// root-relative path (wired by file_watcher per B2). Verify the
    /// pre-journal filter does NOT try to absolutize or re-root the path.
    #[test]
    fn pre_journal_filter_treats_path_as_root_relative() {
        let cfg = config_for_test();
        // Construct with an arbitrary root — filter is path-string-only,
        // does no filesystem I/O (just rasp_fence + extension + idempotency).
        let client = PushClient {
            api: Arc::new(ApiClient::new("http://127.0.0.1:1", "x").unwrap()),
            journal: crate::journal_owner::test_owner(&crate::state_io::StateDir::for_test(
                Box::leak(Box::new(TempDir::new().unwrap())).path(),
            )),
            device_id: "d".into(),
            config: cfg,
            vault_root: PathBuf::from("/sync/root/a"), // per-root path
            tray_state: None,
            shadow_store: None,
            base_seq_store: None,
            read_receipt_store: None,
            sync_health: None,
            gate_cooldown_until: Arc::new(std::sync::Mutex::new(None)),
            auth_gate: Arc::new(std::sync::Mutex::new(AuthGate::default())),
            materializer: None,
            enqueued_hashes: None,
            drain_hook: None,
            stash_quarantine_dir: None,
            rejected_ledger: None,
            conflict_resolutions: Default::default(),
        };
        // Root-relative path "01_Inbox/note.md" — not prefixed with the
        // sync root string. The filter should pass (not substrate, allowed ext).
        let result = client.pre_journal_filter("01_Inbox/note.md", b"some content", None);
        assert!(
            result.is_none(),
            "root-relative path must not be filtered; got {result:?}"
        );
    }

    // --- shadow_hash_for_ack (D3, v0.4.28 + fix/reconcile-server-wins-shadow) ---

    #[test]
    fn shadow_hash_for_ack_table() {
        // D3 (v0.4.28): Accepted with a server_hash records the SERVER's
        // canonical hash, NOT the local sha. Recording the local sha here was
        // step 3 of the B1' eternal alternation: idempotent-accept of raw CRLF
        // bytes -> shadow=local -> next pass classifies PUSH again, forever.
        assert_eq!(
            shadow_hash_for_ack(&PushStatus::Accepted, "local", Some("srv"), Some("ch")),
            Some("srv".to_string())
        );
        // Accepted, no server_hash -> content_hash (pre-Piece-1 server compat).
        assert_eq!(
            shadow_hash_for_ack(&PushStatus::Accepted, "local", None, Some("ch")),
            Some("ch".to_string())
        );
        // Accepted, neither field -> the local sha (oldest-server compat; a
        // non-canonicalizing server stored exactly what we sent).
        assert_eq!(
            shadow_hash_for_ack(&PushStatus::Accepted, "local", None, None),
            Some("local".to_string())
        );
        // Merged -> prefer server_hash (unchanged behavior).
        assert_eq!(
            shadow_hash_for_ack(&PushStatus::Merged, "local", Some("srv"), Some("ch")),
            Some("srv".to_string())
        );
        // Merged, no server_hash -> fall back to content_hash.
        assert_eq!(
            shadow_hash_for_ack(&PushStatus::Merged, "local", None, Some("ch")),
            Some("ch".to_string())
        );
        // Merged, neither -> fall back to local (record SOMETHING).
        assert_eq!(
            shadow_hash_for_ack(&PushStatus::Merged, "local", None, None),
            Some("local".to_string())
        );
        // ConflictMarkers / Error -> record nothing (unchanged).
        assert_eq!(
            shadow_hash_for_ack(&PushStatus::ConflictMarkers, "local", Some("srv"), None),
            None
        );
        assert_eq!(
            shadow_hash_for_ack(&PushStatus::Error, "local", Some("srv"), None),
            None
        );
    }

    /// S5 client half (v0.4.28): a gated daemon must fail LOUDLY and BACK OFF,
    /// not retry-loop. Contract: exactly ONE HTTP attempt; outcome carries the
    /// server detail; the journal entry is NOT acked (the local edit survives
    /// for after the upgrade); the next drain tick inside the cooldown window
    /// makes ZERO HTTP calls.
    #[tokio::test]
    async fn test_426_upgrade_required_fails_loudly_and_backs_off() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(426)
            .with_body(
                r#"{"detail":{"error":"daemon_version_below_minimum","minimum":"0.4.28","reported":"0.4.27"}}"#,
            )
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"body\n")]);
        let client = make_client(&srv.url(), journal.clone()).await;

        let outcomes = client.drain_once().await;
        assert_eq!(outcomes.len(), 1);
        match &outcomes[0].1 {
            PushOutcome::Failed(FailureReason::UpgradeRequired { detail }) => {
                assert!(
                    detail.contains("0.4.28"),
                    "detail must name the required version: {detail}"
                );
            }
            other => panic!("expected Failed(UpgradeRequired), got {other:?}"),
        }
        // NOT acked: the local edit stays journaled for after the upgrade.
        assert_eq!(
            journal.len(),
            1,
            "426 must NOT ack - the edit is preserved, not dropped"
        );
        // Cooldown: the immediate next drain tick makes ZERO HTTP calls.
        let outcomes2 = client.drain_once().await;
        assert!(
            outcomes2.is_empty(),
            "gate cooldown must skip the drain tick entirely (no retry-loop)"
        );
        m.assert_async().await; // exactly ONE attempt total across both drains
    }

    /// S5 client half (v0.4.28), review follow-up: the existing 426 test only
    /// proves the cooldown ENGAGES; nothing proved it CLEARS. Uses the
    /// `arm_gate_cooldown(Duration)` seam to arm a short window instead of
    /// the real 900s one, so the test can prove EXPIRY with a small real
    /// sleep rather than mocking `Instant` or waiting 900s.
    #[tokio::test]
    async fn test_426_gate_cooldown_expires_after_window() {
        let mut srv = Server::new_async().await;
        // Two attempts expected: one is suppressed by the cooldown check
        // never reaching the network, so only the pre-arm and post-expiry
        // ticks actually hit the mock.
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(1)
            .with_status(200)
            .with_body(r#"{"status":"accepted","content_hash":"deadbeef"}"#)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md", b"body\n")]);
        let client = make_client(&srv.url(), journal.clone()).await;

        // Arm the cooldown directly via the injectable-duration seam — no
        // need to force a real 426 response to get into the armed state.
        client.arm_gate_cooldown(Duration::from_millis(200));

        // Phase 1: tick during the window — suppressed, empty outcomes, no HTTP.
        let outcomes = client.drain_once().await;
        assert!(
            outcomes.is_empty(),
            "tick inside the cooldown window must be fully suppressed"
        );

        // Real sleep past the short window — cheap since it's 50ms, not 900s.
        tokio::time::sleep(Duration::from_millis(300)).await;

        // Phase 2: tick after expiry — journal drains normally.
        let outcomes2 = client.drain_once().await;
        assert_eq!(
            outcomes2.len(),
            1,
            "tick after cooldown expiry must drain the journal normally"
        );
        assert!(
            matches!(outcomes2[0].1, PushOutcome::Sent { .. }),
            "expected Sent after cooldown expiry; got {:?}",
            outcomes2[0].1
        );
        m.assert_async().await; // exactly ONE HTTP attempt (the post-expiry tick)
    }

    // --- R7b base_seq daemon leg integration (TKT-166e1c07) ---

    /// Fully-wired push client (materializer Live + shadow + base_seq) like
    /// production, plus a base_seq store handle for assertions. Vault root is a
    /// TempDir so refetch/merge materialization lands somewhere real.
    async fn make_baseseq_client(
        base_url: &str,
        journal: Arc<JournalOwner>,
    ) -> (
        PushClient,
        TempDir,
        Arc<crate::base_seq_store::BaseSeqStore>,
        Arc<ShadowStore>,
    ) {
        let vault = TempDir::new().unwrap();
        let ws = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let shadow = ShadowStore::load(&crate::state_io::StateDir::for_test_file(
            &sdir.path().join("shadow_hashes.json"),
        ));
        let bs = crate::base_seq_store::BaseSeqStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("base_seq.json")),
        );
        let mat = Materializer::new(
            vault.path().to_path_buf(),
            None,
            MaterializerMode::Live,
            ws.path().to_path_buf(),
            "sub-test".into(),
            MaterializerConfig {
                device_id: "dev-test".into(),
                ..Default::default()
            },
        )
        .with_shadow_store(shadow.clone())
        .with_base_seq_store(bs.clone())
        .with_echo_guard(Arc::new(EchoGuard::new()));
        let api = Arc::new(ApiClient::new(base_url, "vsk_test").unwrap());
        let client = PushClient::new(
            api,
            journal,
            "dev-test".into(),
            config_for_test(),
            vault.path().to_path_buf(),
        )
        .with_shadow_store(shadow.clone())
        .with_base_seq_store(bs.clone())
        .with_materializer(mat);
        // Keep the vault TempDir alive by returning it.
        (client, vault, bs, shadow)
    }

    /// R1 (wire): a push of a note with a recorded lineage DECLARES base_seq on
    /// the request body sent to /api/sync/push. The mock only matches when the
    /// body carries the seq, so a miss makes the push fail -> the test fails.
    #[tokio::test]
    async fn push_declares_recorded_base_seq_on_the_wire() {
        let mut srv = Server::new_async().await;
        let body = "hello base_seq";
        let drained = sha256_hex(body.as_bytes());
        let accepted = format!(
            r#"{{"status":"accepted","seq":1,"content_hash":"{drained}","server_hash":"{drained}","server_seq":5,"merged_content":null,"message":null}}"#
        );
        let m = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::Regex(r#""base_seq":91"#.to_string()))
            .with_status(200)
            .with_body(accepted)
            .create_async()
            .await;

        let (_d, journal) = make_journal_with(vec![evt("01_Notes/x.md", body.as_bytes())]);
        let (client, _vault, bs, _shadow) = make_baseseq_client(&srv.url(), journal).await;
        // Record a prior observation so the push declares it. OBSERVED
        // provenance deliberately: the wire declaration must be provenance-
        // blind (a receipt-earned seq authorises the retry push — PR #9).
        bs.record_observed("01_Notes/x.md", 91);

        let outcomes = client.drain_once().await;
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        m.assert_async().await; // matched => base_seq:91 was on the wire (R1)
    }

    /// R3: an accepted push whose bytes are canonical (server_hash == our bytes,
    /// non-align) records the server's returned server_seq as the observed
    /// base_seq - and ONLY from the response, never a local guess.
    #[tokio::test]
    async fn accepted_push_records_server_seq_as_observed() {
        let mut srv = Server::new_async().await;
        let body = "canonical body";
        let drained = sha256_hex(body.as_bytes());
        let accepted = format!(
            r#"{{"status":"accepted","seq":1,"content_hash":"{drained}","server_hash":"{drained}","server_seq":4242,"merged_content":null,"message":null}}"#
        );
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(accepted)
            .create_async()
            .await;

        let (_d, journal) = make_journal_with(vec![evt("01_Notes/c.md", body.as_bytes())]);
        let (client, _vault, bs, _shadow) = make_baseseq_client(&srv.url(), journal).await;
        assert_eq!(bs.get("01_Notes/c.md"), None); // unobserved before
        let outcomes = client.drain_once().await;
        assert!(matches!(outcomes[0].1, PushOutcome::Sent { .. }));
        assert_eq!(bs.get("01_Notes/c.md"), Some(4242)); // observed after (R3)

        // Finding 1: an accepted push whose bytes are on the FS earns ADOPTED
        // provenance (enables the causal-preserve arm for descendants).
        assert_eq!(bs.get_adopted("01_Notes/c.md"), Some(4242));
    }

    /// R2 + R4: on a 409 (causal gate / CAS) the daemon REFETCHES the current
    /// server version and MERGES it - materializes the server head locally
    /// (byte-verified), records the fresh observed base_seq from the /note
    /// response, and PRESERVES the losing local bytes as a conflict stash. It
    /// never blind-retries (one push attempt) and never overwrites-loses local.
    #[tokio::test]
    async fn conflict_refetches_merges_and_records_observed() {
        let mut srv = Server::new_async().await;
        let server_body = "server wins\n";
        let server_sha = sha256_hex(server_body.as_bytes());
        // Push is rejected by the causal gate / CAS.
        let mp = srv
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_body(r#"{"expected_hash":"srv"}"#)
            .expect(1) // NO blind retry: exactly one push attempt
            .create_async()
            .await;
        // Refetch of the current server version (the merge source).
        // Built via serde_json so the body's newline is properly escaped --
        // interpolating it raw into a JSON literal produced an invalid document
        // (control character in string) that the AR-009 decoder rightly rejected.
        let note = serde_json::json!({
            "path": "01_Notes/x.md",
            "frontmatter": {},
            "body": server_body,
            "sha256": server_sha,
            "modified": null,
            "file_mtime": null,
            "created": null,
            "change_seq": 9,
            "enriched_body": server_body,
        })
        .to_string();
        let mn = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(note)
            .create_async()
            .await;

        let (_d, journal) = make_journal_with(vec![evt("01_Notes/x.md", b"local edit\n")]);
        let (client, vault, bs, _shadow) = make_baseseq_client(&srv.url(), journal).await;

        let outcomes = client.drain_once().await;
        // Conflict is surfaced (never silently swallowed, R6-friendly).
        assert!(
            matches!(
                outcomes[0].1,
                PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
            ),
            "got {:?}",
            outcomes[0].1
        );
        mp.assert_async().await; // exactly one push (no blind retry, R2)
        mn.assert_async().await; // the daemon refetched the server version (R2)

        // Merge converged the canonical file to the server head (byte-verified).
        let materialized = std::fs::read_to_string(vault.path().join("01_Notes/x.md")).unwrap();
        assert_eq!(materialized, server_body);
        // Observed base_seq recorded from the /note response, only after the
        // bytes materialized + verified (R3).
        assert_eq!(bs.get("01_Notes/x.md"), Some(9));
        // Losing local bytes preserved (never overwritten-lost): a conflict
        // sibling exists somewhere under the vault root.
        let mut found_stash = false;
        for e in walk_files(vault.path()) {
            if e.file_name().to_string_lossy().contains("conflict-from") {
                found_stash = true;
                break;
            }
        }
        assert!(
            found_stash,
            "losing local bytes must be stashed, not dropped"
        );
    }

    // --- R1 (TKT-f74edf99): verified read-receipt recovery of the deadlock ---

    /// Like [`make_baseseq_client`] but also wires the durable read-receipt
    /// store, returned so tests can assert the verified receipt landed.
    async fn make_receipt_client(
        base_url: &str,
        journal: Arc<JournalOwner>,
    ) -> (
        PushClient,
        TempDir,
        Arc<crate::base_seq_store::BaseSeqStore>,
        Arc<ShadowStore>,
        Arc<crate::read_receipt::ReadReceiptStore>,
    ) {
        let vault = TempDir::new().unwrap();
        let ws = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let shadow = ShadowStore::load(&crate::state_io::StateDir::for_test_file(
            &sdir.path().join("shadow_hashes.json"),
        ));
        let bs = crate::base_seq_store::BaseSeqStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("base_seq.json")),
        );
        let rr = crate::read_receipt::ReadReceiptStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("read_receipt.json")),
        );
        let mat = Materializer::new(
            vault.path().to_path_buf(),
            None,
            MaterializerMode::Live,
            ws.path().to_path_buf(),
            "sub-test".into(),
            MaterializerConfig {
                device_id: "dev-test".into(),
                ..Default::default()
            },
        )
        .with_shadow_store(shadow.clone())
        .with_base_seq_store(bs.clone())
        .with_echo_guard(Arc::new(EchoGuard::new()));
        let api = Arc::new(ApiClient::new(base_url, "vsk_test").unwrap());
        let client = PushClient::new(
            api,
            journal,
            "dev-test".into(),
            config_for_test(),
            vault.path().to_path_buf(),
        )
        .with_shadow_store(shadow.clone())
        .with_base_seq_store(bs.clone())
        .with_read_receipt_store(rr.clone())
        .with_materializer(mat);
        (client, vault, bs, shadow, rr)
    }

    /// THE deadlock-recovery acceptance test (TKT-f74edf99, R1). A DIVERGENT,
    /// baseline-ABSENT note (known ancestry: shadow == server head, local edited
    /// on top) is exactly the state where `mat.write` returns
    /// `Skipped(LocalEditPreserved)` and records NOTHING — the certified client
    /// deadlock: base_seq stays `None` forever, every push 409s, the note never
    /// converges. The fix records the baseline from a VERIFIED read-receipt
    /// (the refetched server body, hash-checked against the revision the 409
    /// named) — NOT from the preserve branch, NOT from a bare number, and WITHOUT
    /// overwriting the local edit. After one 409 the note has a baseline and its
    /// retry is authorised.
    ///
    /// RED on pre-fix code: there is no read-receipt store nor
    /// `record_verified_receipt`, and the refetch path delegates to `mat.write`
    /// which returns early on `PreserveLocalEdit` before any recording — so
    /// `bs.get` stays `None` and this test's `Some(77)` assertion fails.
    #[tokio::test]
    async fn divergent_baseline_absent_note_recovers_via_verified_receipt_not_forged_baseline() {
        let mut srv = Server::new_async().await;
        let server_body = "line A\nline B\n";
        let server_sha = sha256_hex(server_body.as_bytes());
        // The 409 names the REAL current head hash as expected_hash (as a real
        // server does), so the receipt can bind to that exact revision.
        let mp = srv
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_body(format!(r#"{{"expected_hash":"{server_sha}"}}"#))
            .expect(1) // NO blind retry
            .create_async()
            .await;
        let note = serde_json::json!({
            "path": "01_Notes/x.md",
            "frontmatter": {},
            "body": server_body,
            "sha256": server_sha,
            "modified": null,
            "file_mtime": null,
            "created": null,
            "change_seq": 77,
            "enriched_body": server_body,
        })
        .to_string();
        let mn = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(note)
            .create_async()
            .await;

        // local diverges from (and is a superset of) the server head.
        let local_body: &[u8] = b"line A\nline B\nlocal extra\n";
        let (_d, journal) = make_journal_with(vec![evt("01_Notes/x.md", local_body)]);
        let (client, vault, bs, shadow, rr) = make_receipt_client(&srv.url(), journal).await;
        // Known ancestry: shadow == server head => decide() = PreserveLocalEdit.
        shadow.record("01_Notes/x.md", &server_sha);
        // The divergent local file must EXIST so the materializer takes the
        // exists()/PreserveLocalEdit branch (not create-from-server).
        std::fs::create_dir_all(vault.path().join("01_Notes")).unwrap();
        std::fs::write(vault.path().join("01_Notes/x.md"), local_body).unwrap();
        // Precondition: baseline-absent (primed to deadlock on pre-fix code).
        assert_eq!(bs.get("01_Notes/x.md"), None);
        assert!(rr.get("01_Notes/x.md").is_none());

        let outcomes = client.drain_once().await;
        assert!(
            matches!(
                outcomes[0].1,
                PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
            ),
            "got {:?}",
            outcomes[0].1
        );
        mp.assert_async().await;
        mn.assert_async().await;

        // RECOVERY: the note now carries a baseline, so its retry is authorised.
        assert_eq!(
            bs.get("01_Notes/x.md"),
            Some(77),
            "baseline must be recovered from the verified receipt"
        );
        // Finding 1 (TKT-372e31b2): the receipt-earned baseline is OBSERVED,
        // not ADOPTED — it authorises the wire retry but must never arm the
        // materializer's causal-preserve gate (the local file never held the
        // server head's bytes).
        assert_eq!(
            bs.get_adopted("01_Notes/x.md"),
            None,
            "a receipt must not mint adopted (preserve-enabling) lineage"
        );
        // ...and it was earned by a VERIFIED receipt bound to the body hash.
        let receipt = rr.get("01_Notes/x.md").expect("a verified receipt exists");
        assert_eq!(receipt.revision_seq, 77);
        assert_eq!(
            receipt.body_sha, server_sha,
            "receipt is bound to the verified body hash"
        );
        // NOT a forged materialize: the local edit was PRESERVED, byte-for-byte.
        let on_disk = std::fs::read(vault.path().join("01_Notes/x.md")).unwrap();
        assert_eq!(
            on_disk, local_body,
            "recovery came from the receipt, not from overwriting local"
        );
    }

    /// R1 (fail-closed): a refetched body that does NOT hash to the revision the
    /// server named must NEVER mint a baseline (the "record a number without the
    /// body" forgery hazard GPT-5.6 refuted). No baseline, no receipt.
    #[tokio::test]
    async fn hash_mismatched_refetch_mints_no_baseline() {
        let mut srv = Server::new_async().await;
        let claimed_body = "the real head\n";
        let claimed_sha = sha256_hex(claimed_body.as_bytes());
        let _mp = srv
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_body(format!(r#"{{"expected_hash":"{claimed_sha}"}}"#))
            .expect(1)
            .create_async()
            .await;
        // enriched_body does NOT hash to the declared sha256: an inconsistent /
        // tampered revision. The receipt gate must refuse it.
        let note = serde_json::json!({
            "path": "01_Notes/x.md",
            "frontmatter": {},
            "body": claimed_body,
            "sha256": claimed_sha,
            "modified": null,
            "file_mtime": null,
            "created": null,
            "change_seq": 88,
            "enriched_body": "TAMPERED DIFFERENT BYTES\n",
        })
        .to_string();
        let _mn = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(note)
            .create_async()
            .await;

        let local_body: &[u8] = b"line A\nlocal\n";
        let (_d, journal) = make_journal_with(vec![evt("01_Notes/x.md", local_body)]);
        let (client, vault, bs, shadow, rr) = make_receipt_client(&srv.url(), journal).await;
        shadow.record("01_Notes/x.md", &claimed_sha);
        std::fs::create_dir_all(vault.path().join("01_Notes")).unwrap();
        std::fs::write(vault.path().join("01_Notes/x.md"), local_body).unwrap();

        let _ = client.drain_once().await;
        assert_eq!(
            bs.get("01_Notes/x.md"),
            None,
            "a hash-mismatched body must NOT mint a baseline (fail-closed)"
        );
        assert!(
            rr.get("01_Notes/x.md").is_none(),
            "no receipt for an unverified body"
        );
    }

    /// R1 (unit): the verified-receipt choke point in isolation — a matching
    /// body records the receipt + baseline and returns `Recorded`; a mismatched
    /// body records NOTHING and returns `VerifyFailed`.
    #[tokio::test]
    async fn record_verified_receipt_gates_on_the_body_hash() {
        let (client, _vault, bs, _shadow, rr) =
            make_receipt_client("http://127.0.0.1:1", make_journal_with(vec![]).1).await;

        let good = NotePayload {
            path: "01_Notes/g.md".into(),
            frontmatter: serde_json::json!({}),
            body: "good body\n".into(),
            sha256: sha256_hex(b"good body\n"),
            modified: None,
            file_mtime: None,
            created: None,
            change_seq: Some(55),
            enriched_body: Some("good body\n".into()),
        };
        let out = client.record_verified_receipt("01_Notes/g.md", &good, Some(&good.sha256));
        assert_eq!(out, ReceiptOutcome::Recorded { seq: 55 });
        assert_eq!(bs.get("01_Notes/g.md"), Some(55));
        // Finding 1: receipt-earned => OBSERVED, never adopted.
        assert_eq!(bs.get_adopted("01_Notes/g.md"), None);
        assert_eq!(rr.get("01_Notes/g.md").unwrap().revision_seq, 55);

        // Body whose bytes do not hash to the declared sha => refused.
        let bad = NotePayload {
            path: "01_Notes/b.md".into(),
            frontmatter: serde_json::json!({}),
            body: "x".into(),
            sha256: sha256_hex(b"the declared bytes"),
            modified: None,
            file_mtime: None,
            created: None,
            change_seq: Some(66),
            enriched_body: Some("ACTUALLY OTHER BYTES".into()),
        };
        let out = client.record_verified_receipt("01_Notes/b.md", &bad, None);
        assert_eq!(out, ReceiptOutcome::VerifyFailed);
        assert_eq!(bs.get("01_Notes/b.md"), None, "no baseline from a bad body");
        assert!(rr.get("01_Notes/b.md").is_none());
    }

    /// RC-2 acceptance (TKT-a38b7c26, Deliverable 3a): the STUCK-NOTE class is
    /// broken end-to-end. A divergent, baseline-absent note 409s on its first
    /// push (base_seq declared `null`); the 409 handler refetches, byte-verifies,
    /// and records the server's observed base_seq WITHOUT overwriting the local
    /// edit. Then a FRESH local edit is pushed: because the note now carries a
    /// real baseline, the second push DECLARES `base_seq:77` and the server
    /// ACCEPTS it -- proving the note no longer 409s forever (the RC-2 eternal
    /// CONFLICT). The two push mocks are keyed on the declared base_seq, so a
    /// green run PROVES the second push carried the recovered baseline on the
    /// wire, not `null` again.
    #[tokio::test]
    async fn stuck_note_recovers_second_push_accepted_after_409() {
        let mut srv = Server::new_async().await;
        let server_body = "line A\nline B\n";
        let server_sha = sha256_hex(server_body.as_bytes());

        // Push #1: unknown lineage on the wire (`base_seq:null`) => causal-gate
        // 409 naming the real head hash. Exactly one such push.
        let push_conflict = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::Regex(r#""base_seq":null"#.into()))
            .with_status(409)
            .with_body(format!(r#"{{"expected_hash":"{server_sha}"}}"#))
            .expect(1)
            .create_async()
            .await;
        // The refetch source the 409 handler pulls (change_seq 77, enriched).
        let note = serde_json::json!({
            "path": "01_Notes/x.md",
            "frontmatter": {},
            "body": server_body,
            "sha256": server_sha,
            "modified": null,
            "file_mtime": null,
            "created": null,
            "change_seq": 77,
            "enriched_body": server_body,
        })
        .to_string();
        let note_mock = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(note)
            .create_async()
            .await;
        // Push #2: the recovered baseline is DECLARED (`base_seq:77`) and the
        // server ACCEPTS (returns a new observed seq). No server_hash => the
        // accept records the seq via the non-align branch (no re-materialize).
        let push_accept = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::Regex(r#""base_seq":77"#.into()))
            .with_status(200)
            .with_body(
                r#"{"status":"accepted","seq":1,"content_hash":null,"server_hash":null,"server_seq":78,"merged_content":null,"message":null}"#,
            )
            .expect(1)
            .create_async()
            .await;

        // Round 1: the divergent local edit (known ancestry: shadow == head).
        let local_v1: &[u8] = b"line A\nline B\nlocal extra\n";
        let (_d, journal) = make_journal_with(vec![evt("01_Notes/x.md", local_v1)]);
        let (client, vault, bs, shadow, _rr) =
            make_receipt_client(&srv.url(), journal.clone()).await;
        shadow.record("01_Notes/x.md", &server_sha);
        std::fs::create_dir_all(vault.path().join("01_Notes")).unwrap();
        std::fs::write(vault.path().join("01_Notes/x.md"), local_v1).unwrap();
        assert_eq!(
            bs.get("01_Notes/x.md"),
            None,
            "starts baseline-absent (stuck)"
        );

        let out1 = client.drain_once().await;
        assert!(
            matches!(
                out1[0].1,
                PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
            ),
            "first push 409s (stuck state), got {:?}",
            out1[0].1
        );
        assert_eq!(
            bs.get("01_Notes/x.md"),
            Some(77),
            "the 409 handler recorded the verified server base_seq (unstick)"
        );

        // Round 2: a FRESH local edit on the same note. It must now push with
        // the recovered baseline and be ACCEPTED -- the note is no longer stuck.
        let local_v2: &[u8] = b"line A\nline B\nlocal extra\nand more\n";
        journal.append(evt("01_Notes/x.md", local_v2)).unwrap();
        std::fs::write(vault.path().join("01_Notes/x.md"), local_v2).unwrap();

        let out2 = client.drain_once().await;
        assert!(
            matches!(out2[0].1, PushOutcome::Sent { .. }),
            "second push must be ACCEPTED (no eternal CONFLICT), got {:?}",
            out2[0].1
        );
        // The accept advanced the observed baseline to the server's new seq.
        assert_eq!(
            bs.get("01_Notes/x.md"),
            Some(78),
            "accepted push records the fresh observed base_seq"
        );

        push_conflict.assert_async().await; // exactly one 409 push (no blind retry)
        note_mock.assert_async().await; // the refetch happened
        push_accept.assert_async().await; // the second push was accepted
    }

    /// R7: a push client backed by a shadow store in the suspect state
    /// (vault_folders empty but vault-prefixed keys present) PARKS - drain_once
    /// refuses to drain and no push is sent (guards the 2026-07-18 trinity
    /// mass-re-push). The mock is set to reject if a push is attempted.
    #[tokio::test]
    async fn drain_parks_on_suspect_vault_scope() {
        let mut srv = Server::new_async().await;
        // Any push at all is a failure of the guard.
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(0)
            .create_async()
            .await;

        // Craft a suspect shadow: empty vault_folders + a vault-prefixed key.
        let sdir = TempDir::new().unwrap();
        let spath = sdir.path().join("shadow_hashes.json");
        let mut map = std::collections::HashMap::new();
        map.insert("Mainframe/01_Notes/x.md".to_string(), "h".to_string());
        std::fs::write(&spath, serde_json::to_vec(&map).unwrap()).unwrap();
        let shadow = ShadowStore::load_with_vault_folders(
            &crate::state_io::StateDir::for_test_file(&spath),
            vec![],
        );
        assert!(shadow.vault_scope_suspect());

        let (_d, journal) = make_journal_with(vec![evt("01_Notes/x.md", b"edit\n")]);
        let api = Arc::new(ApiClient::new(&srv.url(), "vsk_test").unwrap());
        let client = PushClient::new(
            api,
            journal,
            "dev-test".into(),
            config_for_test(),
            PathBuf::from("/nonexistent"),
        )
        .with_shadow_store(shadow);

        let outcomes = client.drain_once().await;
        assert!(outcomes.is_empty(), "parked drain must process nothing");
        m.assert_async().await; // expect(0): no push was attempted (R7)
    }

    /// Minimal recursive file walk for the conflict-stash assertion.
    fn walk_files(root: &std::path::Path) -> Vec<std::fs::DirEntry> {
        let mut out = Vec::new();
        if let Ok(rd) = std::fs::read_dir(root) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    out.extend(walk_files(&p));
                } else {
                    out.push(e);
                }
            }
        }
        out
    }

    // ---- R8 regression tests (TKT-989ad5f2) --------------------------------

    /// T7 (R4 / F-B3.2): the I29 shadow backfill is scoped to the THREE-STATE
    /// base. A reconcile-determined `NoRow` forces a CREATE (base "") and is
    /// NEVER shadow-backfilled, even when a (stale) shadow entry exists —
    /// pre-fix this conflated with `Unknown` under `None` and backfilled the
    /// stale hash, 409'ing forever against a row the server does not hold.
    /// `Unknown` (watcher) IS backfilled; `KnownBase` is honored verbatim.
    #[test]
    fn t7_no_row_base_is_never_shadow_backfilled() {
        let stale_shadow = Some("staleshadowhash".to_string());
        // NoRow: force CREATE ("" base), even with a shadow present.
        assert_eq!(
            resolve_backfilled_base(&PushBase::NoRow, stale_shadow.clone()),
            Some(String::new()),
            "NoRow must force CREATE (empty base), NEVER the stale shadow hash"
        );
        // Unknown (watcher): backfill from shadow.
        assert_eq!(
            resolve_backfilled_base(&PushBase::Unknown, stale_shadow.clone()),
            stale_shadow.clone(),
            "Unknown must shadow-backfill (I29)"
        );
        // Unknown with no shadow: no base -> "" (CREATE).
        assert_eq!(resolve_backfilled_base(&PushBase::Unknown, None), None);
        // KnownBase: honored verbatim, never overridden by the shadow.
        assert_eq!(
            resolve_backfilled_base(&PushBase::KnownBase("deadbeef".into()), stale_shadow),
            Some("deadbeef".to_string()),
            "KnownBase must be honored verbatim"
        );
    }

    /// T8 (R5 / F-B3.3): a terminal 409+404 on a create/modify with no server
    /// row and no local delete intent resolves as an explicit CREATE (content
    /// preserved, re-created on the server), NEVER a silent drop-and-requeue and
    /// NEVER a local delete. The stale shadow is cleared.
    #[tokio::test]
    async fn t8_terminal_409_404_recreates_content_never_local_delete() {
        let mut server = Server::new_async().await;
        // Every push loses the CAS (409).
        let _push = server
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_header("content-type", "application/json")
            .with_body(r#"{"detail":"conflict","expected_hash":"beef"}"#)
            .create_async()
            .await;
        // The refetch shows the server has NO row (404).
        let _note = server
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .with_status(404)
            .with_body("not found")
            .create_async()
            .await;

        let path = "Mainframe/01_Inbox/orphan.md";
        let content = b"orphan body that must survive\n";
        let (_jdir, journal) = make_journal_with(vec![lazy_evt(path, content)]);
        let (client, fx) = make_align_client(&server.url(), journal.clone()).await;

        // The local file exists (a push never deletes local); re-create reads it.
        let abs = fx.vault_root.join("Mainframe/01_Inbox/orphan.md");
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, content).unwrap();
        // A stale shadow entry that must be cleared on the terminal 404.
        fx.shadow.record(path, "staleshadowhash");

        let _ = client.drain_once().await;

        // The losing event was acked; a NEW explicit CREATE was enqueued.
        let remaining = journal.drain(10).unwrap();
        assert_eq!(
            remaining.len(),
            1,
            "a re-create must be enqueued (never a silent drop-and-requeue)"
        );
        assert_eq!(remaining[0].0.action, PushAction::Create);
        assert_eq!(
            remaining[0].0.base_hash,
            PushBase::NoRow,
            "re-create must carry a NoRow base so the server CREATEs it"
        );
        assert_eq!(remaining[0].0.path, path);
        // The local content is preserved — NEVER a local delete.
        assert!(abs.exists(), "local file must never be deleted");
        assert_eq!(std::fs::read(&abs).unwrap(), content);
        // The stale shadow was cleared (stops re-arming a CAS conflict).
        assert_eq!(
            fx.shadow.get(path),
            None,
            "terminal 404 must clear the stale shadow"
        );
    }

    // ─── TKT-ddff1877: CAS-409 against a STALE head (append ARM A) end-to-end ──

    /// Like [`make_receipt_client`] but the materializer also borrows the
    /// SAME journal owner (CS-3: one owner per file, as `lib.rs` wires it), so
    /// the append arms' compensating push lands where the next `drain_once`
    /// reads it.
    async fn make_append_client(
        base_url: &str,
        journal: Arc<JournalOwner>,
    ) -> (
        PushClient,
        TempDir,
        Arc<crate::base_seq_store::BaseSeqStore>,
        Arc<ShadowStore>,
    ) {
        let fx = make_append_client_with(base_url, journal, MaterializerMode::Live, true);
        (fx.client, fx.vault, fx.bs, fx.shadow)
    }

    struct AppendFx {
        client: PushClient,
        vault: TempDir,
        _ws: TempDir,
        _sdir: TempDir,
        bs: Arc<crate::base_seq_store::BaseSeqStore>,
        shadow: Arc<ShadowStore>,
    }

    /// [`make_append_client`] with the two gates C1 and C2 depend on.
    fn make_append_client_with(
        base_url: &str,
        journal: Arc<JournalOwner>,
        mode: MaterializerMode,
        append_arms_enabled: bool,
    ) -> AppendFx {
        let vault = TempDir::new().unwrap();
        let ws = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let shadow = ShadowStore::load(&crate::state_io::StateDir::for_test_file(
            &sdir.path().join("shadow_hashes.json"),
        ));
        let bs = crate::base_seq_store::BaseSeqStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("base_seq.json")),
        );
        let rr = crate::read_receipt::ReadReceiptStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("read_receipt.json")),
        );
        let mat = Materializer::new(
            vault.path().to_path_buf(),
            None,
            mode,
            ws.path().to_path_buf(),
            "sub-test".into(),
            MaterializerConfig {
                device_id: "dev-test".into(),
                append_arms_enabled,
                ..Default::default()
            },
        )
        .with_shadow_store(shadow.clone())
        .with_base_seq_store(bs.clone())
        .with_push_journal(journal.clone())
        .with_echo_guard(Arc::new(EchoGuard::new()));
        let api = Arc::new(ApiClient::new(base_url, "vsk_test").unwrap());
        let client = PushClient::new(
            api,
            journal,
            "dev-test".into(),
            config_for_test(),
            vault.path().to_path_buf(),
        )
        .with_shadow_store(shadow.clone())
        .with_base_seq_store(bs.clone())
        .with_read_receipt_store(rr)
        .with_materializer(mat);
        AppendFx {
            client,
            vault,
            _ws: ws,
            _sdir: sdir,
            bs,
            shadow,
        }
    }

    fn conflict_forks_under(root: &std::path::Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(d) = stack.pop() {
            for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
                let p = e.path();
                if p.is_dir() {
                    stack.push(p);
                } else if p.to_string_lossy().contains(".conflict-from-") {
                    out.push(p);
                }
            }
        }
        out
    }

    /// THE MEASURED LINK SHAPE, end-to-end through the push leg (journalctl
    /// 2026-09-02 00:24Z / 2026-09-03 18:17Z): a local append pushes with its
    /// last-adopted base_seq, the server 409s because a peer moved the head to
    /// a STALE snapshot of the same file, the 409 handler refetches that head
    /// and hands it to the materializer.
    ///
    /// OLD CODE: `Conflict` => stash local as `conflict-from-dev-test-1001.md`
    /// + overwrite the live file with the older head; the acked journal entry
    /// is gone, and 5 s later the pending push re-reads the file and pushes the
    /// HEAD bytes back (hash == the 409's expected_hash) — the appended line
    /// exists only in the fork. FIX: no fork, local intact, the head seq
    /// recorded as the observed baseline, a compensating push enqueued with
    /// CAS base = head hash, and the NEXT drain pushes the superset and is
    /// ACCEPTED — the file converges to the local (complete) version.
    #[tokio::test]
    async fn cas_409_against_stale_head_prefix_preserves_local_no_fork_and_requeues() {
        let mut srv = Server::new_async().await;
        let stale_head = "line A\nline B\n";
        let head_sha = sha256_hex(stale_head.as_bytes());
        let local: &[u8] = b"line A\nline B\nline C appended after the last sync\n";
        let local_sha = sha256_hex(local);

        // Push #1 declares the last ADOPTED base (1000) => the server's head
        // has moved => 409 naming the head hash. Exactly once (no blind retry).
        let push_conflict = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::Regex(r#""base_seq":1000"#.into()))
            .with_status(409)
            .with_body(format!(r#"{{"expected_hash":"{head_sha}"}}"#))
            .expect(1)
            .create_async()
            .await;
        // The refetch: the head is a STALE snapshot (strict line-prefix of local).
        let note = serde_json::json!({
            "path": "01_Notes/rec.md",
            "frontmatter": {},
            "body": stale_head,
            "sha256": head_sha,
            "modified": null,
            "file_mtime": null,
            "created": null,
            "change_seq": 1001,
            "enriched_body": stale_head,
        })
        .to_string();
        let note_mock = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .with_status(200)
            .with_body(note)
            .expect(1)
            .create_async()
            .await;
        // Push #2 = the compensating push: CAS base = the head hash AND the
        // observed baseline (1001) on the wire; the server ACCEPTS the superset.
        // The wire carries the body as base64 `content`; match the EXACT local
        // bytes so an accepted push of anything else fails the test.
        use base64::Engine as _;
        let local_b64 = base64::engine::general_purpose::STANDARD.encode(local);
        let push_accept = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""base_seq":1001"#.into()),
                mockito::Matcher::PartialJsonString(format!(r#"{{"base_hash":"{head_sha}"}}"#)),
                mockito::Matcher::PartialJsonString(format!(r#"{{"content":"{local_b64}"}}"#)),
            ]))
            .with_status(200)
            .with_body(format!(
                r#"{{"status":"accepted","seq":1,"content_hash":"{local_sha}","server_hash":"{local_sha}","server_seq":1002,"merged_content":null,"message":null}}"#
            ))
            .expect(1)
            .create_async()
            .await;

        let (_jdir, journal) = make_journal_with(vec![evt("01_Notes/rec.md", local)]);
        let (client, vault, bs, shadow) = make_append_client(&srv.url(), journal.clone()).await;
        std::fs::create_dir_all(vault.path().join("01_Notes")).unwrap();
        std::fs::write(vault.path().join("01_Notes/rec.md"), local).unwrap();
        // Lineage: we last adopted 1000 (our own earlier push); the shadow names
        // some earlier synced version (NOT the stale head, else R2 would apply).
        bs.record_adopted("01_Notes/rec.md", 1000);
        shadow.record("01_Notes/rec.md", &sha256_hex(b"line A\n"));

        // Round 1: the 409 + refetch. Accounted as resolved by ARM A
        // (TKT-8aeb9ef1 C2); NOTHING is forked or overwritten.
        let out1 = client.drain_once().await;
        assert_eq!(out1.len(), 1);
        assert_eq!(out1[0].1, PushOutcome::Resolved(ResolvedArm::AppendArmA));
        assert!(
            conflict_forks_under(vault.path()).is_empty(),
            "NO conflict-from fork may be minted for a stale-head 409"
        );
        assert_eq!(
            std::fs::read(vault.path().join("01_Notes/rec.md")).unwrap(),
            local,
            "the live file keeps the appended line (old code overwrote it with the head)"
        );
        assert_eq!(
            bs.get("01_Notes/rec.md"),
            Some(1001),
            "head seq observed for the retry"
        );
        assert_eq!(
            bs.get_adopted("01_Notes/rec.md"),
            None,
            "observed head replaces the single lineage entry (same as the receipt path); adoption returns with the accepted retry"
        );
        assert_eq!(
            journal.len(),
            1,
            "the 409'd entry was acked and exactly one compensating push is pending"
        );
        push_conflict.assert_async().await;
        note_mock.assert_async().await;

        // Round 2: the compensating push carries the superset up and is ACCEPTED.
        let out2 = client.drain_once().await;
        assert_eq!(out2.len(), 1);
        assert!(
            matches!(out2[0].1, PushOutcome::Sent { .. }),
            "the compensating push must be accepted, got {:?}",
            out2[0].1
        );
        push_accept.assert_async().await;
        assert_eq!(
            bs.get_adopted("01_Notes/rec.md"),
            Some(1002),
            "converged version adopted"
        );
        assert_eq!(
            shadow.get("01_Notes/rec.md").as_deref(),
            Some(local_sha.as_str())
        );
        assert_eq!(journal.len(), 0, "journal drained");
        assert!(conflict_forks_under(vault.path()).is_empty());
        assert_eq!(
            std::fs::read(vault.path().join("01_Notes/rec.md")).unwrap(),
            local
        );
    }

    // ---------- TKT-8aeb9ef1 WP-1: C1 (pre-stash predicate) + C2 (409 accounting) ----------

    const WP1_REL: &str = "01_Notes/rec.md";

    struct Wp1 {
        srv: mockito::ServerGuard,
        fx: AppendFx,
        journal: Arc<JournalOwner>,
        _jdir: TempDir,
        file: PathBuf,
        /// What `GET /api/sync/note` serves: (body, change_seq).
        head: Arc<StdMutex<(String, i64)>>,
    }

    impl Wp1 {
        /// The canonical file holds `on_disk`; one LAZY watcher event for it is
        /// journaled, so the pushed bytes are whatever the drain reads.
        async fn new(mode: MaterializerMode, arms: bool, on_disk: &str, shadow_of: &str) -> Self {
            let mut srv = Server::new_async().await;
            let (jdir, journal) =
                make_journal_with(vec![r2_watcher_evt(WP1_REL, PushAction::Modify, b"")]);
            let fx = make_append_client_with(&srv.url(), journal.clone(), mode, arms);
            let file = fx.vault.path().join(WP1_REL);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, on_disk).unwrap();
            fx.shadow.record(WP1_REL, &sha256_hex(shadow_of.as_bytes()));
            let head = Arc::new(StdMutex::new((String::new(), 0)));
            let served = head.clone();
            srv.mock("GET", "/api/sync/note")
                .match_query(mockito::Matcher::Any)
                .with_status(200)
                .with_body_from_request(move |_| {
                    let (body, seq) = served.lock().unwrap().clone();
                    serde_json::json!({
                        "path": WP1_REL,
                        "frontmatter": {},
                        "body": body,
                        "sha256": sha256_hex(body.as_bytes()),
                        "modified": null,
                        "file_mtime": null,
                        "created": null,
                        "change_seq": seq,
                        "enriched_body": body,
                    })
                    .to_string()
                    .into_bytes()
                })
                .create_async()
                .await;
            Self {
                srv,
                fx,
                journal,
                _jdir: jdir,
                file,
                head,
            }
        }

        /// The server head is `head` at `seq`. A push declaring `base` as its
        /// CAS base gets a 409, and `during_upload` runs BEFORE that 409 is
        /// returned: the deterministic form of "the file changed while the
        /// upload was in flight".
        async fn conflict_on(
            &mut self,
            base: &str,
            head: &str,
            seq: i64,
            during_upload: impl Fn(&std::path::Path) + Send + Sync + 'static,
        ) -> mockito::Mock {
            *self.head.lock().unwrap() = (head.to_string(), seq);
            let reply = format!(r#"{{"expected_hash":"{}"}}"#, sha256_hex(head.as_bytes()));
            let file = self.file.clone();
            self.srv
                .mock("POST", "/api/sync/push")
                .match_body(mockito::Matcher::PartialJsonString(format!(
                    r#"{{"base_hash":"{}"}}"#,
                    sha256_hex(base.as_bytes())
                )))
                .with_status(409)
                .with_body_from_request(move |_| {
                    during_upload(&file);
                    reply.clone().into_bytes()
                })
                .expect(1)
                .create_async()
                .await
        }

        /// The server accepts exactly `content` pushed over `base`.
        async fn accept_on(&mut self, base: &str, content: &str, seq: i64) -> mockito::Mock {
            let sha = sha256_hex(content.as_bytes());
            self.srv
                .mock("POST", "/api/sync/push")
                .match_body(mockito::Matcher::PartialJsonString(format!(
                    r#"{{"base_hash":"{}","content":"{}"}}"#,
                    sha256_hex(base.as_bytes()),
                    B64.encode(content)
                )))
                .with_status(200)
                .with_body(format!(
                    r#"{{"status":"accepted","seq":1,"content_hash":"{sha}","server_hash":"{sha}","server_seq":{seq},"merged_content":null,"message":null}}"#
                ))
                .expect(1)
                .create_async()
                .await
        }

        /// Drain once, expecting exactly one event.
        async fn drain_one(&self) -> PushOutcome {
            let mut out = self.fx.client.drain_once().await;
            assert_eq!(out.len(), 1, "{out:?}");
            out.remove(0).1
        }

        /// What the most recent 409 did.
        fn last_resolution(&self) -> ConflictResolution {
            let all = self.fx.client.conflict_resolutions.lock().unwrap();
            all.last().cloned().expect("a 409 was handled")
        }

        fn live(&self) -> String {
            std::fs::read_to_string(&self.file).unwrap()
        }

        fn forks(&self) -> Vec<PathBuf> {
            conflict_forks_under(self.fx.vault.path())
        }

        /// The journal holds exactly one compensating push over `head`.
        fn assert_compensating_push_over(&self, head: &str) {
            let queued = self.journal.drain(10).unwrap();
            assert_eq!(queued.len(), 1, "{queued:?}");
            assert_eq!(
                queued[0].0.base_hash,
                PushBase::KnownBase(sha256_hex(head.as_bytes()))
            );
        }
    }

    fn append_to(file: &std::path::Path, text: &str) {
        let mut bytes = std::fs::read(file).unwrap();
        bytes.extend_from_slice(text.as_bytes());
        std::fs::write(file, bytes).unwrap();
    }

    fn suppressed(pushed: &str) -> Option<(usize, String)> {
        Some((pushed.len(), sha256_hex(pushed.as_bytes())))
    }

    fn is_unrecoverable(o: &PushOutcome) -> bool {
        matches!(
            o,
            PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
        )
    }

    /// T-1, the ticket shape: the recorder grows during the upload and the head
    /// is a stale prefix of it.
    #[tokio::test]
    async fn wp1_t1_file_grown_during_upload_mints_no_copy_and_resolves_arm_a() {
        let pushed = "line A\nline B\nline C\n";
        let head = "line A\nline B\n";
        let mut t = Wp1::new(MaterializerMode::Live, true, pushed, "line A\n").await;
        let m = t
            .conflict_on("line A\n", head, 1001, |f| append_to(f, "line D\n"))
            .await;

        assert_eq!(
            t.drain_one().await,
            PushOutcome::Resolved(ResolvedArm::AppendArmA)
        );
        m.assert_async().await;
        assert!(t.forks().is_empty(), "{:?}", t.forks());
        assert_eq!(t.live(), "line A\nline B\nline C\nline D\n");
        t.assert_compensating_push_over(head);

        // AC-2's derivation: the logged (len, sha) re-derive from the live file.
        let r = t.last_resolution();
        assert_eq!(r.pre_stash_suppressed, suppressed(pushed));
        assert_eq!(r.pre_stash, None);
        let (len, sha) = r.pre_stash_suppressed.unwrap();
        assert_eq!(sha, sha256_hex(&t.live().as_bytes()[..len]));
    }

    /// T-1 with the head EXACTLY equal to the shadow, as spec section 7 words
    /// it. That is R2 (local edit, server unchanged), not a conflict, so no arm
    /// runs: still no copy and nothing overwritten, but not `Resolved`.
    #[tokio::test]
    async fn wp1_t1_head_equal_to_shadow_mints_no_copy() {
        let head = "line A\nline B\n";
        let mut t = Wp1::new(
            MaterializerMode::Live,
            true,
            "line A\nline B\nline C\n",
            head,
        )
        .await;
        let _m = t
            .conflict_on(head, head, 1001, |f| append_to(f, "line D\n"))
            .await;

        let out = t.drain_one().await;
        assert!(is_unrecoverable(&out), "{out:?}");
        assert!(t.forks().is_empty(), "{:?}", t.forks());
        assert_eq!(t.live(), "line A\nline B\nline C\nline D\n");
    }

    /// T-2: two appenders on the push leg.
    #[tokio::test]
    async fn wp1_t2_two_appenders_merge_without_a_copy() {
        let base = "# rec\n- base\n";
        let head = "# rec\n- base\n- server 1\n- server 2\n";
        let pushed = "# rec\n- base\n- local 1\n";
        let mut t = Wp1::new(MaterializerMode::Live, true, pushed, base).await;
        let _m = t
            .conflict_on(base, head, 1001, |f| append_to(f, "- local 2\n"))
            .await;

        assert_eq!(
            t.drain_one().await,
            PushOutcome::Resolved(ResolvedArm::AppendArmB)
        );
        assert!(t.forks().is_empty(), "{:?}", t.forks());
        assert_eq!(
            t.live(),
            "# rec\n- base\n- server 1\n- server 2\n- local 1\n- local 2\n"
        );
        assert_eq!(t.last_resolution().pre_stash_suppressed, suppressed(pushed));
        t.assert_compensating_push_over(head);
    }

    /// T-2b: three writers over two 409 rounds, with the round-1 compensating
    /// push accepted in between. The accept advances the shadow, so round 2's
    /// verified base is the whole round-1 merge.
    #[tokio::test]
    async fn wp1_t2b_three_writers_two_rounds_every_line_once() {
        let base = "# rec\n- base\n";
        let head1 = "# rec\n- base\n- r1\n";
        let merged1 = "# rec\n- base\n- r1\n- local 1\n- local 2\n";
        let head2 = "# rec\n- base\n- r1\n- local 1\n- local 2\n- r2\n";
        let merged2 = "# rec\n- base\n- r1\n- local 1\n- local 2\n- r2\n- local 3\n- local 4\n";
        let mut t = Wp1::new(
            MaterializerMode::Live,
            true,
            "# rec\n- base\n- local 1\n",
            base,
        )
        .await;

        let _c1 = t
            .conflict_on(base, head1, 1001, |f| append_to(f, "- local 2\n"))
            .await;
        assert_eq!(
            t.drain_one().await,
            PushOutcome::Resolved(ResolvedArm::AppendArmB)
        );
        assert_eq!(t.live(), merged1);
        let a1 = t.accept_on(head1, merged1, 1002).await;
        let out = t.drain_one().await;
        assert!(matches!(out, PushOutcome::Sent { .. }), "{out:?}");
        a1.assert_async().await;

        // Round 2.
        append_to(&t.file, "- local 3\n");
        t.journal
            .append(r2_watcher_evt(WP1_REL, PushAction::Modify, b""))
            .unwrap();
        assert_eq!(
            crate::append_merge::verified_common_base(
                t.live().as_bytes(),
                head2.as_bytes(),
                &t.fx.shadow.get(WP1_REL).unwrap()
            ),
            Some(merged1.len()),
            "round 2's verified base is the accepted round-1 merge"
        );
        let _c2 = t
            .conflict_on(merged1, head2, 1003, |f| append_to(f, "- local 4\n"))
            .await;
        assert_eq!(
            t.drain_one().await,
            PushOutcome::Resolved(ResolvedArm::AppendArmB)
        );
        assert_eq!(t.live(), merged2);
        assert!(t.forks().is_empty(), "{:?}", t.forks());
        let a2 = t.accept_on(head2, merged2, 1004).await;
        let out = t.drain_one().await;
        assert!(matches!(out, PushOutcome::Sent { .. }), "{out:?}");
        a2.assert_async().await;
        assert_eq!(t.journal.len(), 0);
    }

    /// T-2b variant: the second remote append lands BEFORE the compensating
    /// push, which therefore 409s itself. The shadow has not moved, so the
    /// round-1 server tail lies in round 2's shared run and is kept once.
    #[tokio::test]
    async fn wp1_t2b_second_round_before_the_compensating_push_is_accepted() {
        let base = "# rec\n- base\n";
        let head1 = "# rec\n- base\n- r1\n";
        let head2 = "# rec\n- base\n- r1\n- r2\n";
        let mut t = Wp1::new(
            MaterializerMode::Live,
            true,
            "# rec\n- base\n- local 1\n",
            base,
        )
        .await;
        let _c1 = t
            .conflict_on(base, head1, 1001, |f| append_to(f, "- local 2\n"))
            .await;
        assert_eq!(
            t.drain_one().await,
            PushOutcome::Resolved(ResolvedArm::AppendArmB)
        );
        let _c2 = t
            .conflict_on(head1, head2, 1002, |f| append_to(f, "- local 3\n"))
            .await;
        assert_eq!(
            t.drain_one().await,
            PushOutcome::Resolved(ResolvedArm::AppendArmB)
        );
        assert_eq!(
            t.live(),
            "# rec\n- base\n- r1\n- r2\n- local 1\n- local 2\n- local 3\n"
        );
        assert!(t.forks().is_empty(), "{:?}", t.forks());
        t.assert_compensating_push_over(head2);
    }

    /// T-3: a non-append change during the upload keeps the copy, and the copy
    /// holds exactly the pushed bytes. The third row is the overlay rule: the
    /// materializer answers `IdenticalToLocal`, yet a minted copy is a conflict.
    #[tokio::test]
    async fn wp1_t3_non_append_edit_during_upload_keeps_the_pushed_bytes() {
        let pushed = "line A\nline B\nline C\n";
        let head = "line A\nline B\n";
        for (what, rewritten) in [
            ("rewritten", "something else entirely\n"),
            ("one byte changed", "line A\nline b\nline C\nline D\n"),
            ("rewritten to the head, a truncation", head),
        ] {
            let mut t = Wp1::new(MaterializerMode::Live, true, pushed, "line A\n").await;
            let _m = t
                .conflict_on("line A\n", head, 1001, move |f| {
                    std::fs::write(f, rewritten).unwrap()
                })
                .await;
            let out = t.drain_one().await;
            assert!(is_unrecoverable(&out), "{what}: {out:?}");
            let r = t.last_resolution();
            assert_eq!(r.pre_stash_suppressed, None, "{what}");
            let copy = r.pre_stash.expect(what);
            assert!(t.forks().contains(&copy), "{what}: {copy:?}");
            assert_eq!(std::fs::read_to_string(&copy).unwrap(), pushed, "{what}");
            if rewritten == head {
                assert_eq!(
                    r.outcome,
                    Some(crate::materializer::MaterializeOutcome::Skipped(
                        crate::materializer::SkipReason::IdenticalToLocal
                    ))
                );
                assert_eq!(t.forks().len(), 1);
            }
        }
    }

    /// T-4 extension: the C1 predicate on its boundary. Only an exact raw byte
    /// prefix is suppressed; every other shape keeps the copy.
    #[tokio::test]
    async fn wp1_t4_only_an_exact_byte_prefix_suppresses_the_copy() {
        let t = Wp1::new(MaterializerMode::Live, true, "", "").await;
        let decide = |on_disk: Option<&str>, pushed: &str| {
            match on_disk {
                Some(b) => std::fs::write(&t.file, b).unwrap(),
                None => std::fs::remove_file(&t.file).unwrap(),
            }
            t.fx.client.pre_stash_decision(WP1_REL, pushed.as_bytes())
        };
        for (on_disk, pushed) in [
            ("a\nb\nc\n", "a\nb\n"),
            // A mid-line snapshot is preserved literally too.
            ("a\nbcd\n", "a\nb"),
        ] {
            assert_eq!(
                decide(Some(on_disk), pushed),
                PreStashDecision::PrefixOfCanonical {
                    on_disk_len: on_disk.len()
                },
                "{on_disk:?} {pushed:?}"
            );
        }
        for (on_disk, pushed) in [
            // One byte differs.
            ("a\nX\nc\n", "a\nb\n"),
            // The file is a prefix of the push: truncated since the drain.
            ("a\n", "a\nb\n"),
            ("", "a\n"),
            // Present, but not at the front.
            ("z\na\nb\n", "a\nb\n"),
            // Line endings and trailing newlines are bytes like any other.
            ("a\r\nb\r\nc\r\n", "a\nb\n"),
            ("a\nbc\n", "a\nb\n"),
        ] {
            assert_eq!(
                decide(Some(on_disk), pushed),
                PreStashDecision::Preserve,
                "{on_disk:?} {pushed:?}"
            );
        }
        assert_eq!(decide(Some("a\n"), "a\n"), PreStashDecision::NotNeeded);
        assert_eq!(decide(Some("a\n"), ""), PreStashDecision::NotNeeded);
        assert_eq!(decide(None, "a\n"), PreStashDecision::Preserve);
    }

    /// C1 on the production path (TKT-406f6cb3 R2 wired): a recorder prefix
    /// mints nothing in the quarantine either, and a non-prefix still does.
    #[tokio::test]
    async fn wp1_c1_recorder_prefix_mints_no_quarantine_blob() {
        let rel = "02_Projects/Nexus/active-work.md";
        for (on_disk, minted) in [("- a\n- b\n- c\n", false), ("- a\n- X\n- c\n", true)] {
            let q = TempDir::new().unwrap();
            let (_jdir, journal) = make_journal_with(vec![]);
            let mut fx = make_append_client_with(
                "http://127.0.0.1:1",
                journal,
                MaterializerMode::Live,
                true,
            );
            fx.client = fx.client.with_stash_quarantine(q.path().to_path_buf());
            let file = fx.vault.path().join(rel);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, on_disk).unwrap();

            let pushed = b"- a\n- b\n";
            let r = fx
                .client
                .pre_stash_on_conflict(rel, pushed, &sha256_hex(pushed));
            assert_eq!(r.pre_stash_suppressed.is_some(), !minted);
            assert!(!r.pre_stash_failed);
            assert_eq!(q.path().join("manifest.jsonl").exists(), minted);
            match r.pre_stash {
                Some(copy) => {
                    assert!(minted && copy.starts_with(q.path()), "{copy:?}");
                    assert_eq!(std::fs::read(copy).unwrap(), pushed);
                }
                None => assert!(!minted),
            }
            assert!(conflict_forks_under(fx.vault.path()).is_empty());
        }
    }

    /// T-5(a), lost ack: the server already holds the pushed bytes. Also the
    /// T-10a half that pins C2 to the MODE: the switch does not change it, a
    /// non-Live mode does.
    #[tokio::test]
    async fn wp1_t5a_t10a_lost_ack_is_already_on_server_in_live_mode_only() {
        let body = "line A\nline B\n";
        for (mode, arms, resolved) in [
            (MaterializerMode::Live, true, true),
            (MaterializerMode::Live, false, true),
            (MaterializerMode::Shadow, true, false),
        ] {
            let mut t = Wp1::new(mode, arms, body, "line A\n").await;
            let _m = t.conflict_on("line A\n", body, 1001, |_| {}).await;
            let out = t.drain_one().await;
            if resolved {
                assert_eq!(
                    out,
                    PushOutcome::Skipped(SkipReason::AlreadyOnServer),
                    "{mode:?} {arms}"
                );
            } else {
                assert!(is_unrecoverable(&out), "{mode:?} {arms}: {out:?}");
            }
            assert!(t.forks().is_empty(), "{mode:?} {arms}");
            assert_eq!(t.live(), body);
            assert_eq!(t.journal.len(), 0, "acked");
        }
    }

    /// T-5(b), PullClean: local is exactly the last-synced version, the pushed
    /// snapshot is a prefix of it, and only the server moved.
    #[tokio::test]
    async fn wp1_t5b_pull_clean_converges_without_a_copy() {
        let synced = "line A\nline B\n";
        let head = "line A, edited on the server\nline B\n";
        let mut t = Wp1::new(MaterializerMode::Live, true, "line A\n", synced).await;
        let _m = t
            .conflict_on(synced, head, 1001, |f| append_to(f, "line B\n"))
            .await;
        assert_eq!(
            t.drain_one().await,
            PushOutcome::Skipped(SkipReason::ConvergedToServer)
        );
        assert!(t.forks().is_empty(), "{:?}", t.forks());
        assert_eq!(t.live(), head);
        assert_eq!(
            t.last_resolution().pre_stash_suppressed,
            suppressed("line A\n")
        );
        assert_eq!(t.journal.len(), 0, "acked, nothing to push");
    }

    /// T-10a, C1 half: with the switch off, or outside Live mode, the T-1 shape
    /// mints its copy exactly as before.
    #[tokio::test]
    async fn wp1_t10a_switch_off_or_not_live_keeps_the_copy() {
        let pushed = "line A\nline B\nline C\n";
        for (mode, arms) in [
            (MaterializerMode::Live, false),
            (MaterializerMode::Shadow, true),
        ] {
            let mut t = Wp1::new(mode, arms, pushed, "line A\n").await;
            let _m = t
                .conflict_on("line A\n", "line A\nline B\n", 1001, |f| {
                    append_to(f, "line D\n")
                })
                .await;
            let out = t.drain_one().await;
            assert!(is_unrecoverable(&out), "{mode:?} {arms}: {out:?}");
            let r = t.last_resolution();
            assert_eq!(r.pre_stash_suppressed, None, "{mode:?} {arms}");
            let copy = r.pre_stash.expect("the copy is minted");
            assert!(t.forks().contains(&copy));
            assert_eq!(std::fs::read_to_string(copy).unwrap(), pushed);
        }
    }

    /// T-10a: with no materializer wired, or with one rooted at another
    /// directory (a secondary sync root), C1 is plain inequality.
    #[tokio::test]
    async fn wp1_t10a_without_this_roots_materializer_a_prefix_is_still_copied() {
        let vault = TempDir::new().unwrap();
        let file = vault.path().join(WP1_REL);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, "a\nb\n").unwrap();
        let (_jdir, journal) = make_journal_with(vec![]);
        let client =
            make_client_with_root("http://127.0.0.1:1", journal, vault.path().to_path_buf()).await;
        assert_eq!(
            client.pre_stash_decision(WP1_REL, b"a\n"),
            PreStashDecision::Preserve
        );
        assert_eq!(
            client.pre_stash_decision(WP1_REL, b"a\nb\n"),
            PreStashDecision::NotNeeded
        );

        let materializer_at = |root: PathBuf| {
            Materializer::new(
                root,
                None,
                MaterializerMode::Live,
                vault.path().join("ws"),
                "sub-test".into(),
                MaterializerConfig::default(),
            )
        };
        let other = TempDir::new().unwrap();
        let client = client.with_materializer(materializer_at(other.path().to_path_buf()));
        assert_eq!(
            client.pre_stash_decision(WP1_REL, b"a\n"),
            PreStashDecision::Preserve
        );
        // Control: the same client with this root's materializer suppresses.
        let client = client.with_materializer(materializer_at(vault.path().to_path_buf()));
        assert_eq!(
            client.pre_stash_decision(WP1_REL, b"a\n"),
            PreStashDecision::PrefixOfCanonical { on_disk_len: 4 }
        );
    }

    /// C2: every row of the spec 4.2 table, the overlay rule and the mode gate.
    #[test]
    fn wp1_c2_accounting_table() {
        use crate::materializer::{MaterializeOutcome as M, SkipReason as S};
        let p = || PathBuf::from("n.md");
        let failed = PushOutcome::Failed(FailureReason::ConflictUnrecoverable {
            expected_hash: Some("h".into()),
        });
        let converged = PushOutcome::Skipped(SkipReason::ConvergedToServer);
        let on_server = PushOutcome::Skipped(SkipReason::AlreadyOnServer);
        let resolved = PushOutcome::Resolved;
        let rows: Vec<(Option<M>, PushOutcome)> = vec![
            (Some(M::Wrote { path: p() }), converged.clone()),
            (Some(M::AlignedToCanonical { path: p() }), converged),
            (Some(M::Skipped(S::IdenticalToLocal)), on_server),
            (
                Some(M::Skipped(S::AppendPreservedPushUp {
                    enqueued_push: true,
                })),
                resolved(ResolvedArm::AppendArmA),
            ),
            (
                Some(M::Merged {
                    path: p(),
                    enqueued_push: true,
                }),
                resolved(ResolvedArm::AppendArmB),
            ),
            (
                Some(M::Skipped(S::GuardPreserveLocalPushUp {
                    enqueued_push: true,
                })),
                resolved(ResolvedArm::AntiStripArm1),
            ),
            (
                Some(M::Skipped(S::AppendPreservedPushUp {
                    enqueued_push: false,
                })),
                failed.clone(),
            ),
            (
                Some(M::Merged {
                    path: p(),
                    enqueued_push: false,
                }),
                failed.clone(),
            ),
            (
                Some(M::Skipped(S::GuardPreserveLocalPushUp {
                    enqueued_push: false,
                })),
                failed.clone(),
            ),
            (
                Some(M::Stashed {
                    stash_path: p(),
                    shrink_guard: false,
                }),
                failed.clone(),
            ),
            (
                Some(M::Stashed {
                    stash_path: p(),
                    shrink_guard: true,
                }),
                failed.clone(),
            ),
            (
                Some(M::IntegrityFailed {
                    path: p(),
                    expected_sha: "e".into(),
                    actual_sha: "a".into(),
                }),
                failed.clone(),
            ),
            (Some(M::Skipped(S::LocalEditPreserved)), failed.clone()),
            (
                Some(M::Skipped(S::ConflictStormBreakerOpen)),
                failed.clone(),
            ),
            (Some(M::Skipped(S::ShadowScopeSuspect)), failed.clone()),
            (Some(M::Skipped(S::DisabledMode)), failed.clone()),
            (
                Some(M::Skipped(S::SubstrateRefused { rule: "r" })),
                failed.clone(),
            ),
            (Some(M::Skipped(S::ChunkPseudoPath)), failed.clone()),
            (None, failed.clone()),
        ];
        for (outcome, want) in rows {
            let r = ConflictResolution {
                outcome,
                ..Default::default()
            };
            let account = |live, r: &ConflictResolution| {
                conflict_push_outcome(live, r, Some("h".to_string()))
            };
            assert_eq!(account(true, &r), want, "{r:?}");
            assert_eq!(account(false, &r), failed, "not Live: {r:?}");
            let minted = ConflictResolution {
                pre_stash: Some(p()),
                ..r.clone()
            };
            assert_eq!(account(true, &minted), failed, "copy minted: {r:?}");
            let lost = ConflictResolution {
                pre_stash_failed: true,
                ..r.clone()
            };
            assert_eq!(account(true, &lost), failed, "copy not written: {r:?}");
        }
    }

    // ---------- R2 (TKT-406f6cb3): content-identity gate + recorder quarantine ----------

    fn r2_shadow(sdir: &TempDir) -> Arc<crate::sync_shadow::ShadowStore> {
        crate::sync_shadow::ShadowStore::load(&crate::state_io::StateDir::for_test_file(
            &sdir.path().join("shadow_hashes.json"),
        ))
    }

    fn r2_watcher_evt(path: &str, action: PushAction, bytes: &[u8]) -> PushEvent {
        PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: crate::push_journal::new_event_id(),
            path: path.to_string(),
            action,
            base_hash: PushBase::Unknown,
            content_sha: if matches!(action, PushAction::Delete) {
                String::new()
            } else {
                sha256_hex(bytes)
            },
            content_bytes: None,
            queued_at: Utc::now(),
            device_id: "dev-test".into(),
        }
    }

    const R2_ACCEPT: &str = r#"{"status":"accepted","seq":1,"content_hash":null,"server_hash":null,"server_seq":2,"merged_content":null,"message":null}"#;

    /// R2 REGRESSION (drain side): a watcher event whose drained bytes equal the
    /// RECEIVED-HASH LEDGER (bytes the materializer just wrote from the server)
    /// must never leave the host, whatever enqueued it. This is the Trinity
    /// echo at the drain boundary: the file holds exactly what link pushed and
    /// Trinity just materialized, and pre-fix it was POSTed again (`push
    /// accepted` for the identical hash 5-12 s after link). FAILS on
    /// origin/main: the push is sent (mock expect(0) violated, outcome Sent).
    #[tokio::test]
    async fn r2_drain_never_sends_bytes_just_received() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(R2_ACCEPT)
            .expect(0)
            .create_async()
            .await;

        let vault = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let shadow = r2_shadow(&sdir);
        let rel = "02_Projects/Nexus/active-work.md";
        let received = b"# recorder\n- **11:20** link appended\n";
        std::fs::create_dir_all(vault.path().join("02_Projects/Nexus")).unwrap();
        std::fs::write(vault.path().join(rel), received).unwrap();
        shadow.record(rel, &sha256_hex(received));
        shadow.note_received(rel, &sha256_hex(received));

        let (_d, journal) =
            make_journal_with(vec![r2_watcher_evt(rel, PushAction::Modify, received)]);
        let client = make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf())
            .await
            .with_shadow_store(shadow);

        let out = client.drain_once().await;
        assert!(
            matches!(
                out[0].1,
                PushOutcome::Skipped(SkipReason::IdenticalToServer { .. })
            ),
            "bytes just received must not be echoed back, got {:?}",
            out[0].1
        );
        assert_eq!(journal.len(), 0, "the no-op is acked, not retried");
        m.assert_async().await;
    }

    /// R2 SCOPE: the drain gate applies to watcher (`PushBase::Unknown`) events
    /// only. A reconcile push carrying an explicit `KnownBase` is a decision made
    /// against the server row and must still be sent, ledger match or not.
    #[tokio::test]
    async fn r2_drain_gate_does_not_touch_known_base_pushes() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(R2_ACCEPT)
            .expect(1)
            .create_async()
            .await;
        let sdir = TempDir::new().unwrap();
        let shadow = r2_shadow(&sdir);
        let body = b"reconcile decided to push this\n";
        shadow.record("notes/r.md", &sha256_hex(body));
        shadow.note_received("notes/r.md", &sha256_hex(body));
        let (_d, journal) = make_journal_with(vec![evt("notes/r.md", body)]);
        let client = make_client(&srv.url(), journal)
            .await
            .with_shadow_store(shadow);
        let out = client.drain_once().await;
        assert!(
            matches!(out[0].1, PushOutcome::Sent { .. }),
            "got {:?}",
            out[0].1
        );
        m.assert_async().await;
    }

    /// Review H2a: a push of X is in flight (bytes drained, HTTP pending) and
    /// the user reverts the file to the previously received H1. The revert is
    /// a genuine change relative to what the server will hold (X) and MUST be
    /// sent. Both events are drained in ONE chain, so the revert is checked
    /// only after X's response. FAILS when the ledger is not forgotten/re-noted
    /// around the push (the stale H1 mark swallows the revert).
    #[tokio::test]
    async fn r2_h2a_revert_during_inflight_push_is_sent() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(R2_ACCEPT)
            .expect(2)
            .create_async()
            .await;
        let vault = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let shadow = r2_shadow(&sdir);
        let rel = "notes/undo.md";
        let h1 = b"received v1\n";
        let x = b"local edit v2\n";
        shadow.record(rel, &sha256_hex(h1));
        shadow.note_received(rel, &sha256_hex(h1));
        std::fs::create_dir_all(vault.path().join("notes")).unwrap();
        // The user has ALREADY reverted on disk; the in-flight push carries the
        // bytes it drained before the revert (embedded).
        std::fs::write(vault.path().join(rel), h1).unwrap();
        let mut inflight = r2_watcher_evt(rel, PushAction::Modify, x);
        inflight.content_bytes = Some(x.to_vec());
        let revert = r2_watcher_evt(rel, PushAction::Modify, h1);
        let (_d, journal) = make_journal_with(vec![inflight, revert]);
        let client = make_client_with_root(&srv.url(), journal, vault.path().to_path_buf())
            .await
            .with_shadow_store(shadow.clone());
        let out = client.drain_once().await;
        assert_eq!(out.len(), 2);
        for (_, o) in &out {
            assert!(
                matches!(o, PushOutcome::Sent { .. }),
                "both the edit and the revert must be sent, got {o:?}"
            );
        }
        assert_eq!(
            shadow.received(rel),
            Some(sha256_hex(h1)),
            "after the accepted revert, the server holds H1 again"
        );
        m.assert_async().await;
    }

    /// Review H2b: a push of X is ACCEPTED but the server canonicalized it to
    /// X' and the ack-align rewrite FAILS (the /note fetch errors), so the
    /// shadow is deliberately left STALE at H1 (fail-closed, B2'c). The user
    /// then reverts the file to H1. That revert must be sent: the server holds
    /// X', not H1. A shadow-keyed gate (ffb8859) swallowed it and reconcile
    /// later pulled X' over the revert. FAILS without the ledger fix.
    #[tokio::test]
    async fn r2_h2b_failed_alignment_then_revert_is_sent() {
        let h1 = b"received v1\n";
        let x = b"local edit v2\n";
        let x_canon_sha =
            sha256_hex(b"<!-- nx:begin -->\nmanaged\n<!-- nx:end -->\nlocal edit v2\n");
        let mut srv = Server::new_async().await;
        let m_push = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(accepted_body(&x_canon_sha))
            .expect(2)
            .create_async()
            .await;
        let _m_note = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::Any)
            .with_status(500)
            .create_async()
            .await;

        let rel = "notes/canon.md";
        let (_d, journal) = make_journal_with(vec![r2_watcher_evt(rel, PushAction::Modify, x)]);
        let (client, fx) = make_align_client(&srv.url(), journal.clone()).await;
        fx.shadow.record(rel, &sha256_hex(h1));
        fx.shadow.note_received(rel, &sha256_hex(h1));
        let abs = fx.vault_root.join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, x).unwrap();

        let out = client.drain_once().await;
        assert!(
            matches!(out[0].1, PushOutcome::Sent { .. }),
            "got {:?}",
            out[0].1
        );
        assert_eq!(
            fx.shadow.get(rel),
            Some(sha256_hex(h1)),
            "precondition: failed align leaves the shadow stale at H1"
        );

        // The user reverts to H1.
        std::fs::write(&abs, h1).unwrap();
        journal
            .append(r2_watcher_evt(rel, PushAction::Modify, h1))
            .unwrap();
        let out = client.drain_once().await;
        assert!(
            matches!(out[0].1, PushOutcome::Sent { .. }),
            "the revert to H1 must be sent (server holds X'), got {:?}",
            out[0].1
        );
        m_push.assert_async().await;
    }

    /// Review H1: remote deletes P; the local user ALSO deleted P; our delete
    /// push is NOT accepted (409 vs the server tombstone), so the shadow keeps
    /// H; the user then restores byte-identical P. The restore must be sent,
    /// or reconcile later soft-deletes it as deleted-on-server. FAILS without
    /// forgetting the ledger on every delete outcome.
    #[tokio::test]
    async fn r2_h1_non_accepted_delete_then_identical_restore_is_sent() {
        let mut srv = Server::new_async().await;
        let _m_del = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::Regex(r#""action":"delete""#.into()))
            .with_status(409)
            .with_body(r#"{"expected_hash":"tombstone"}"#)
            .create_async()
            .await;
        let m_mod = srv
            .mock("POST", "/api/sync/push")
            .match_body(mockito::Matcher::Regex(r#""action":"modify""#.into()))
            .with_status(200)
            .with_body(R2_ACCEPT)
            .expect(1)
            .create_async()
            .await;
        let vault = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let shadow = r2_shadow(&sdir);
        let rel = "notes/gone.md";
        let body = b"synced body\n";
        shadow.record(rel, &sha256_hex(body));
        shadow.note_received(rel, &sha256_hex(body));

        let (_d, journal) = make_journal_with(vec![r2_watcher_evt(rel, PushAction::Delete, b"")]);
        let client = make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf())
            .await
            .with_shadow_store(shadow.clone());
        let out = client.drain_once().await;
        assert!(
            matches!(
                out[0].1,
                PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
            ),
            "precondition: the delete is not accepted, got {:?}",
            out[0].1
        );
        assert_eq!(shadow.get(rel), Some(sha256_hex(body)), "shadow still H");

        std::fs::create_dir_all(vault.path().join("notes")).unwrap();
        std::fs::write(vault.path().join(rel), body).unwrap();
        journal
            .append(r2_watcher_evt(rel, PushAction::Modify, body))
            .unwrap();
        let out = client.drain_once().await;
        assert!(
            matches!(out[0].1, PushOutcome::Sent { .. }),
            "identical restore after a non-accepted delete must be sent, got {:?}",
            out[0].1
        );
        m_mod.assert_async().await;
    }

    /// R2 SAFETY (accepted variant): delete accepted, then byte-identical
    /// restore - the re-create is sent.
    #[tokio::test]
    async fn r2_accepted_delete_then_identical_restore_is_sent() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body(r#"{"status":"accepted","seq":1,"content_hash":"h","server_hash":"h","server_seq":3,"merged_content":null,"message":null}"#)
            .expect(2)
            .create_async()
            .await;
        let vault = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let shadow = r2_shadow(&sdir);
        let rel = "notes/gone.md";
        let body = b"synced body\n";
        shadow.record(rel, &sha256_hex(body));
        shadow.note_received(rel, &sha256_hex(body));
        std::fs::create_dir_all(vault.path().join("notes")).unwrap();
        std::fs::write(vault.path().join(rel), body).unwrap();
        let (_d, journal) = make_journal_with(vec![
            r2_watcher_evt(rel, PushAction::Delete, b""),
            r2_watcher_evt(rel, PushAction::Modify, body),
        ]);
        let client = make_client_with_root(&srv.url(), journal, vault.path().to_path_buf())
            .await
            .with_shadow_store(shadow);
        let out = client.drain_once().await;
        assert_eq!(out.len(), 2);
        assert!(
            matches!(out[1].1, PushOutcome::Sent { .. }),
            "re-create got {:?}",
            out[1].1
        );
        m.assert_async().await;
    }

    /// Review M-B (TKT-406f6cb3): our push of X is in flight; the server
    /// accepts it, then another device deletes P and the SSE soft_delete runs
    /// HERE (clearing the received mark, moving the file aside) BEFORE our HTTP
    /// response is processed. The Accepted handler must NOT re-arm the gate
    /// with X for a file that is gone (server tombstoned) - otherwise the
    /// user's byte-identical restore of X is dropped and reconcile soft-deletes
    /// it. The interleaving is real: mockito runs the body callback after the
    /// request arrives and before the client sees the response. FAILS without
    /// the generation check.
    #[tokio::test]
    async fn r2_mb_soft_delete_racing_accepted_response_does_not_rearm_gate() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let vault = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let shadow = r2_shadow(&sdir);
        let rel = "notes/raced-delete.md";
        let x = b"local edit X\n";
        let abs = vault.path().join(rel);
        std::fs::create_dir_all(abs.parent().unwrap()).unwrap();
        std::fs::write(&abs, x).unwrap();

        let first = Arc::new(AtomicBool::new(true));
        let (sh_cb, abs_cb, first_cb) = (shadow.clone(), abs.clone(), first.clone());
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .with_status(200)
            .with_body_from_request(move |_req| {
                if first_cb.swap(false, Ordering::SeqCst) {
                    // The SSE soft_delete of P lands mid-flight.
                    sh_cb.forget_received("notes/raced-delete.md");
                    let _ = std::fs::remove_file(&abs_cb);
                }
                R2_ACCEPT.as_bytes().to_vec()
            })
            .expect(2)
            .create_async()
            .await;

        let (_d, journal) = make_journal_with(vec![r2_watcher_evt(rel, PushAction::Modify, x)]);
        let client = make_client_with_root(&srv.url(), journal.clone(), vault.path().to_path_buf())
            .await
            .with_shadow_store(shadow.clone());
        let out = client.drain_once().await;
        assert!(
            matches!(out[0].1, PushOutcome::Sent { .. }),
            "got {:?}",
            out[0].1
        );
        assert!(
            !abs.exists(),
            "precondition: the file was soft-deleted mid-flight"
        );
        assert_eq!(
            shadow.received(rel),
            None,
            "a stale Accepted response must not re-arm the gate for a deleted file"
        );

        // The user restores byte-identical X: it must be sent.
        std::fs::write(&abs, x).unwrap();
        journal
            .append(r2_watcher_evt(rel, PushAction::Modify, x))
            .unwrap();
        let out = client.drain_once().await;
        assert!(
            matches!(out[0].1, PushOutcome::Sent { .. }),
            "identical restore after a raced server delete must be sent, got {:?}",
            out[0].1
        );
        m.assert_async().await;
    }

    /// R2(a): a CAS-409 on an append-only flight recorder preserves the losing
    /// bytes in the out-of-vault quarantine (blob + manifest line), and mints
    /// NO `.conflict-from-*` fork inside the vault. The on-disk file has moved
    /// on (a link append landed between drain and 409), which is exactly the
    /// genuine-D4 case that used to write a 7 MB fork beside the recorder.
    #[tokio::test]
    async fn r2_cas_409_on_flight_recorder_quarantines_outside_vault() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_body(r#"{"expected_hash":"srv_hash"}"#)
            .create_async()
            .await;
        let vault = TempDir::new().unwrap();
        let qdir = TempDir::new().unwrap();
        let sdir = TempDir::new().unwrap();
        let bs = crate::base_seq_store::BaseSeqStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("base_seq.json")),
        );
        let rel = "02_Projects/Nexus/active-work.md";
        bs.record_observed(rel, 4242);
        let dir = vault.path().join("02_Projects/Nexus");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("active-work.md"), b"- a\n- b\n- c (link append)\n").unwrap();

        let losing = b"- a\n- b\n";
        let (_d, journal) = make_journal_with(vec![evt(rel, losing)]);
        let client = make_client_with_root(&srv.url(), journal, vault.path().to_path_buf())
            .await
            .with_base_seq_store(bs)
            .with_stash_quarantine(qdir.path().to_path_buf());
        let out = client.drain_once().await;
        assert!(matches!(
            out[0].1,
            PushOutcome::Failed(FailureReason::ConflictUnrecoverable { .. })
        ));

        let forks: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".conflict-from-"))
            .collect();
        assert!(
            forks.is_empty(),
            "no in-vault fork for a flight recorder, found {forks:?}"
        );

        let sha = sha256_hex(losing);
        let blob = qdir.path().join("blobs").join(format!("{sha}.md"));
        assert_eq!(
            std::fs::read(&blob).unwrap(),
            losing,
            "losing bytes preserved (S511 D4)"
        );
        let manifest = std::fs::read_to_string(qdir.path().join("manifest.jsonl")).unwrap();
        let line: serde_json::Value =
            serde_json::from_str(manifest.lines().next().unwrap()).unwrap();
        assert_eq!(line["path"], rel);
        assert_eq!(line["sha256"], sha);
        assert_eq!(line["bytes"], losing.len());
        assert_eq!(line["server_seq"], 4242);
        assert!(line["ts"].as_str().is_some_and(|t| t.ends_with('Z')));
    }

    /// R2(a) scope: a NON-recorder 409 keeps the in-vault sibling even with a
    /// quarantine wired (the resolver UI and operator see ordinary conflicts).
    #[tokio::test]
    async fn r2_cas_409_on_ordinary_note_still_stashes_in_vault() {
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(409)
            .with_body(r#"{"expected_hash":"srv_hash"}"#)
            .create_async()
            .await;
        let vault = TempDir::new().unwrap();
        let qdir = TempDir::new().unwrap();
        let dir = vault.path().join("notes");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("raced.md"), b"moved on").unwrap();
        let (_d, journal) = make_journal_with(vec![evt("notes/raced.md", b"my edit")]);
        let client = make_client_with_root(&srv.url(), journal, vault.path().to_path_buf())
            .await
            .with_stash_quarantine(qdir.path().to_path_buf());
        client.drain_once().await;
        let forks = std::fs::read_dir(&dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().contains(".conflict-from-"))
            .count();
        assert_eq!(forks, 1, "ordinary notes keep the in-vault conflict copy");
        assert!(!qdir.path().join("manifest.jsonl").exists());
    }

    // ---- TKT-a3e3ceb1: a chunk pseudo-path is never pushed ----

    #[tokio::test]
    async fn tkt_a3e3ceb1_pre_journal_filter_refuses_chunk_pseudo_path() {
        let (_d, journal) = make_journal_with(vec![]);
        let client = make_client("http://127.0.0.1:1", journal).await;
        assert_eq!(
            client.pre_journal_filter("notes/a.md#chunk_4", b"body", None),
            Some(SkipReason::ChunkPseudoPath)
        );
        assert_eq!(client.pre_journal_filter("notes/a.md", b"body", None), None);
    }

    #[tokio::test]
    async fn tkt_a3e3ceb1_drain_never_posts_a_journaled_chunk_pseudo_path() {
        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/push")
            .expect(0)
            .with_status(200)
            .create_async()
            .await;
        let (_d, journal) = make_journal_with(vec![evt("notes/a.md#chunk_4", b"x")]);
        let client = make_client(&srv.url(), journal).await;
        let outcomes = client.drain_once().await;
        assert!(
            matches!(
                outcomes[0].1,
                PushOutcome::Skipped(SkipReason::ChunkPseudoPath)
            ),
            "{:?}",
            outcomes[0].1
        );
        m.assert_async().await;
    }
}
