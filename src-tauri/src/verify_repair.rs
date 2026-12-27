//! Owner-invokable full-vault rescan + drift recovery (Lattice Vault Sync
//! v0.3 mandate §3 "Verify and repair all files" + §4.1).
//!
//! Borrowed pattern from obsidian-livesync's same-named admin command. When
//! the owner clicks "Verify and repair all files" in the tray (and on the
//! periodic reconciliation backstop), we walk every file in the configured
//! vault, compute its raw-bytes SHA-256, ship `{path, fs_hash}` to the server's
//! `POST /api/sync/reconcile-batch`, and react to the per-path `state` deltas:
//!
//! * `"drift"` (local fs_hash != server) / `"missing-on-server"` (server has no
//!   row) → enqueue a `PushAction::Modify` event into the push_journal. The
//!   push_client drain-loop ships it out of band. Counted under `modify_count`
//!   (field name kept for tray/dialog compatibility).
//! * `"match"` → no-op; the file is in sync.
//!
//! There is NO "pull" outcome — reconcile-batch only echoes paths the client
//! SENT, so it never asks us to fetch a server-only file; those are
//! materialized by the SSE/changes feed instead. `add_count` therefore stays 0.
//!
//! v0.4.10: migrated off the dead legacy `POST /api/sync/reconcile` (SQLite
//! `sync_devices`, which the v0.3+ subscriber daemon never registers in → every
//! call 404'd "Device not registered") to `POST /api/sync/reconcile-batch`
//! (Postgres `vault_reconcile_state`, subscriber-bearer auth). This is what
//! finally makes the reconciliation backstop catch up files created/edited
//! while the daemon was down. See `api_client::ReconcileBatchItem`.
//!
//! NOTE: the server has NO "delete" concept — a file local-only is a push, not
//! a delete. `delete_count` therefore stays 0; the field is retained only for
//! tray/dialog struct compatibility.
//!
//! Module is push-only on the write side — no `tokio::fs::write` calls happen
//! here. Verification is read-side and reporting; mutation goes through the
//! existing journal → push_client chain.
//!
//! Safety properties:
//!   * Substrate fence (`rasp_fence::classify_path`) applied during the walk.
//!     Files classified as Substrate are EXCLUDED from the manifest entirely
//!     — we don't hash them, don't send them, and don't push them. This
//!     means the server will never receive a substrate-class entry in our
//!     manifest, so it cannot ask us to push or delete one either.
//!   * Path canonicalization + `starts_with(vault_root)` assertion (R7) on
//!     every walked path catches symlink escapes.
//!   * Hardcoded exclude list shields `.obsidian/`, `.lattice-sync/`,
//!     `.trash/`, and the `_archive/` (legacy daily-rollover dir).
//!   * Extension allow-list — only `.md` / `.canvas` enter the manifest by
//!     default.
//!
//! Hashing strategy (v0.3.1): parallel hashing over a sequential walk.
//!
//! Phase 1 (`collect_candidate_paths`) — sequential `walkdir`: depth-first,
//! deterministic, cheap directory I/O. Applies ALL filters (R7 symlink-escape
//! canonicalization, hardcoded excludes, RASP substrate fence, extension
//! gate) and updates the walk counters (substrate_refused_count,
//! extension_filtered_count, errors). Produces a `Vec<CandidatePath>` of
//! `(canonical_abs, rel_str)` pairs that survived every filter.
//!
//! Phase 2 (`hash_paths_parallel`) — bounded-concurrency SHA: each surviving
//! path is hashed inside a `tokio::task::spawn_blocking` job scheduled through
//! a `tokio::task::JoinSet`, capped at `config.max_concurrent_hashes` in-flight
//! tasks (default 8 when the field is 0). This saturates the blocking pool
//! across CPUs instead of hashing 28k files one-at-a-time. We deliberately do
//! NOT pull in `rayon` — `tokio` is already a dependency and its blocking pool
//! is exactly the right tool for read+CPU bound file work.
//!
//! Manifest order is irrelevant to the server, but the parallel pass sorts by
//! path before returning so tests can assert deterministic output and the
//! parallel result is byte-identical (modulo order) to the sequential one.
//!
//! `run()` (async) uses `build_local_manifest_parallel`. `build_local_manifest`
//! (sync) keeps the simple sequential path so unit tests don't need a tokio
//! runtime; both share `collect_candidate_paths` so the filtering logic is not
//! duplicated.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use walkdir::WalkDir;

use crate::api_client::{ApiClient, ApiError, ReconcileBatchItem, ReconcileBatchRequest};
use crate::journal_owner::JournalOwner;
use crate::push_journal::{
    new_event_id, JournalError, PushAction, PushBase, PushEvent, CURRENT_SCHEMA,
};
use crate::rasp_fence::{classify_path, is_junk_path, PathClassification};

/// P0 2026-08-26 fail-safe: most local soft-deletes the reconcile backstop will
/// perform in ONE pass on the server's word. Above this it refuses ALL of them.
/// Sized so an ordinary tidy-up converges in a pass or two while the 295-note
/// class of event — and anything larger — is refused pending investigation.
pub const MAX_RECONCILE_LOCAL_DELETES: usize = 50;

const SAMPLE_CAP: usize = 50;

/// Static configuration for VerifyRepair runs.
#[derive(Debug, Clone)]
pub struct VerifyRepairConfig {
    /// Extensions (with leading dot) that may enter the manifest. Anything
    /// else is filtered out before hashing.
    pub allowed_extensions: Vec<String>,
    /// Path prefixes (relative to vault_root, forward-slash) that are
    /// excluded from the walk entirely. E.g. ".obsidian/", ".lattice-sync/",
    /// ".trash/", "_archive/".
    pub hardcoded_excludes: Vec<String>,
    /// When true, files classified as Substrate by `rasp_fence` are dropped
    /// from the manifest and counted under `substrate_refused_count`. In
    /// production this MUST be true. Tests may set it false to exercise the
    /// reconcile machinery on substrate paths.
    pub respect_substrate_fence: bool,
    /// Max concurrent SHA-256 hashing tasks during the parallel Phase-2 pass
    /// (`build_local_manifest_parallel`). A value of 0 defaults to 8. The sync
    /// `build_local_manifest` path (tests/dry-run) ignores this and hashes
    /// inline.
    pub max_concurrent_hashes: usize,
}

impl Default for VerifyRepairConfig {
    fn default() -> Self {
        Self {
            allowed_extensions: crate::blob_filter::text_lane_suffixes(),
            // MUST stay aligned with file_watcher::HARDCODED_EXCLUDES — the live
            // watcher and this startup reconcile walk are two enqueue paths into
            // the SAME push pipeline; if one excludes a tree and the other does
            // not, the reconcile walk manifests it and floods the server (the
            // 2026-06-14 storm: 450 pushes/120s of `.lattice-runtime.STALE-S477/`
            // because this list lacked `.lattice-runtime` while file_watcher had
            // it). `.lattice-runtime` has NO trailing slash so the prefix also
            // matches rotated/quarantine variants like `.lattice-runtime.STALE-*`
            // (matched via starts_with_or_contains_segment).
            hardcoded_excludes: vec![
                ".obsidian/".into(),
                ".lattice-sync/".into(),
                crate::state_io::layout::RUNTIME_DIR_NAME.into(),
                ".trash/".into(),
                "._/".into(),
                "_archive/".into(),
                // Dependency tree that has no business syncing — a node_modules/
                // under the vault inflated the push journal with tens of
                // thousands of entries (observed 2026-06-14). NO trailing slash
                // is unnecessary here (it is always a directory), but the segment
                // match drops it at root or any nesting depth.
                "node_modules/".into(),
            ],
            respect_substrate_fence: true,
            max_concurrent_hashes: 8,
        }
    }
}

/// Result of one parallel hash job: (rel_path, canonical_abs, hash_result).
/// Named alias keeps the `JoinSet` generic readable (clippy::type_complexity).
type HashJobOutput = (String, PathBuf, Result<(String, u64), std::io::Error>);

/// A file that survived every Phase-1 filter and is awaiting hashing.
/// Internal to the two-phase manifest build.
struct CandidatePath {
    /// Canonicalized absolute path (R7-checked, inside vault_root).
    canonical: PathBuf,
    /// Forward-slashed path relative to vault_root.
    rel: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestEntry {
    pub path: String,
    pub content_hash: String,
    pub size_bytes: u64,
}

/// Final report returned by `VerifyRepair::run`.
///
/// `Serialize`/`Deserialize` are derived so the Tauri `#[command]` surface
/// (see `commands::verify_repair_run`) can return this directly to the JS
/// front-end and so it round-trips through `serde_json` in tests.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VerifyRepairReport {
    pub files_scanned: usize,
    pub files_in_sync: usize,
    /// reconcile-batch `state` ∈ {drift, missing-on-server}. Files the daemon
    /// will upload. Field name kept for tray/dialog compatibility.
    pub modify_count: usize,
    pub modify_paths_sample: Vec<String>,
    /// Always 0 under the reconcile-batch contract — it returns no "pull"
    /// outcome (server-only files are the SSE feed's job). Retained for
    /// tray/dialog struct compatibility.
    pub add_count: usize,
    pub add_paths_sample: Vec<String>,
    /// Always 0 — the server has no delete concept. Retained for tray/dialog
    /// struct compatibility only; never incremented.
    pub delete_count: usize,
    pub delete_paths_sample: Vec<String>,
    pub substrate_refused_count: usize,
    pub extension_filtered_count: usize,
    /// R6 / F-A4.1 (TKT-989ad5f2): count of symlinks encountered inside the
    /// vault scan path and SKIPPED by the walker. Each is also WARN-logged
    /// (pre-fix they were dropped with zero log — trinity's 6 dangling conductor
    /// symlinks appeared 0 times in a 1.4GB daily log, RC-A4).
    pub symlinks_skipped: usize,
    /// WS-A A3 (TKT-17fc22e5): Push-direction deltas NOT queued because the
    /// path's current sha equals its ledgered rejected sha.
    #[serde(default)]
    pub rejected_skipped_count: usize,
    /// TKT-dfbd1580 A04-9.6: walked paths that are not text lane, dropped
    /// before the manifest (and so before the note push journal) whatever
    /// `allowed_extensions` says. Also counted in `extension_filtered_count`.
    #[serde(default)]
    pub nonmd_unrouted_count: usize,
    /// TKT-dfbd1580 A04-7.2: reconcile answers for a non-text-lane path,
    /// by state. Each caused no delete, no pull and no push
    /// (`blob_note_vocab_answer{state}`).
    #[serde(default)]
    pub blob_note_vocab_answer: std::collections::BTreeMap<String, u64>,
    /// TKT-dfbd1580 A04-7.2 / A04-9.6: well-formed blob-lane answers
    /// (`lane: "blob"`, blob vocabulary) for a non-text-lane path. This build
    /// has no blob lane, so they cause no action either; counted, not silent.
    #[serde(default)]
    pub blob_answer_unrouted: u64,
    pub errors: Vec<(String, String)>,
    pub elapsed_ms: u64,

    // ---- AR-003 (TKT-c41c2225): failure-honest pull accounting ----
    /// Server-wins pulls this pass attempted to execute (== `pulls_succeeded +
    /// pulls_failed + pulls_deferred`).
    pub pulls_attempted: usize,
    /// Pulls that fetched, materialized, and hash-verified (or resolved to a
    /// legitimate no-write in-sync state). The divergence is gone.
    pub pulls_succeeded: usize,
    /// Pulls that ERRORED (fetch/decode/materialize/integrity). The item is
    /// still divergent and is kept in the durable retry ledger.
    pub pulls_failed: usize,
    /// Pulls DEFERRED by a guard (conflict-storm breaker open). Retriable next
    /// pass; still divergent for now.
    pub pulls_deferred: usize,
    /// Paths still divergent at end-of-pass (`pulls_failed + pulls_deferred`).
    pub still_divergent: usize,
    /// Sample of paths that failed or were deferred (for the log/tray, capped).
    pub unresolved_paths_sample: Vec<String>,
}

impl VerifyRepairReport {
    /// AR-003: a cycle is RED (NOT eligible for the P2-E3 three-cycle soak) if
    /// any pull failed OR any divergence remains unresolved after the pass. A
    /// summary line like `pulls_pending=0` is meaningless for closure unless
    /// this is false.
    pub fn cycle_red(&self) -> bool {
        self.pulls_failed > 0 || self.still_divergent > 0
    }

    /// Inverse of [`cycle_red`]: this pass observed complete convergence of every
    /// attempted pull and may count toward the soak.
    pub fn soak_eligible(&self) -> bool {
        !self.cycle_red()
    }
}

#[derive(Debug, Error)]
pub enum VerifyRepairError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("api: {0}")]
    Api(#[from] ApiError),
    #[error("journal: {0}")]
    Journal(#[from] JournalError),
    /// CS-3 §3.4: the daemon's liveness went `Stopped` mid-run; nothing more
    /// is appended (appends already committed stay: at-least-once).
    #[error("daemon stopping: {0}")]
    Stopped(String),
}

/// Direction the reconcile backstop should take for one drift/match/missing
/// delta. The load-bearing decision of fix/reconcile-server-wins-shadow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// Local is authoritative — upload it.
    Push,
    /// Server is authoritative — fetch + overwrite local (server-wins).
    Pull,
    /// P0 2026-08-26: the server has RETIRED this note (`state=deleted-on-server`)
    /// but it is still present locally — soft-delete the local copy.
    ///
    /// Pre-fix this state fell into `Noop` (`_ => Direction::Noop`), logging
    /// "reconcile-batch: unknown delta state — skipping (noop)" every 10 minutes
    /// forever. That made the reconcile backstop structurally unable to converge
    /// a delete: `pull_backfill` only CREATES, live SSE deletes are the ONLY
    /// working delete path to a peer, and SSE is intermittently lossy (MEASURED
    /// on icarus 2026-08-26: hourly backfill `created=11`, `created=3`,
    /// `created=4` in three windows, i.e. ~18 events SSE dropped that day). A
    /// create SSE drops is repaired within the hour; a DELETE it drops was
    /// divergent forever. This closes that hole.
    DeleteLocal,
    /// In sync — do nothing.
    Noop,
}

/// PURE drift-direction decision (table-tested). Given the reconcile delta
/// `state`, the local file hash, the server's current hash, and the
/// last-synced shadow hash, decide whether to push, pull, or no-op.
///
/// The crux for a mirror host that has a STALE prior-materialization:
///
/// * `"drift"` (local ≠ server):
///   - shadow == server  ⇒ the server has NOT moved since we last synced this
///     file ⇒ the local≠server diff can only be a genuine local user edit ⇒
///     **Push**.
///   - shadow absent, OR shadow ≠ server ⇒ the server HAS moved since we synced
///     (or we never synced it) ⇒ our local copy is stale ⇒ **Pull** (server
///     wins; overwrite the stale local). This is the storm fix — the old code
///     unconditionally pushed here, 409-churning against newer server bytes.
/// * `"missing-on-server"` ⇒ the server has no row for a file we hold ⇒ **Push**
///   (create it). Shadow is irrelevant.
/// * `"match"` ⇒ **Noop**.
/// * unknown state ⇒ **Noop** (conservative; caller logs).
pub fn decide_direction(
    state: &str,
    _local_hash: &str,
    server_hash: Option<&str>,
    shadow_hash: Option<&str>,
) -> Direction {
    match state {
        "drift" => {
            let is_local_edit = matches!(
                (shadow_hash, server_hash),
                (Some(sh), Some(srv)) if sh == srv
            );
            if is_local_edit {
                Direction::Push
            } else {
                Direction::Pull
            }
        }
        "missing-on-server" => Direction::Push,
        // P0 2026-08-26: the server retired the note. Converge by soft-deleting
        // local. `soft_delete` RENAMES to `<name>.deleted-<ts>` and forks on
        // divergence, so this is recoverable, never a destructive unlink.
        "deleted-on-server" => Direction::DeleteLocal,
        "match" => Direction::Noop,
        _ => Direction::Noop,
    }
}

/// TKT-dfbd1580 A04-7.2: [`decide_direction`] for one reconcile item, with
/// the lane guard. A non-text-lane path gets `None` for EVERY state: no
/// delete, no pull, no push (`Direction::DeleteLocal` is unreachable for it).
/// This build has no blob lane (A04-9.6), so no `lane: "blob"` answer is
/// acted on either; the blob-client PR narrows this to items carrying
/// `lane: "blob"` with a blob-vocabulary state.
pub fn decide_direction_for_path(
    path: &str,
    state: &str,
    local_hash: &str,
    server_hash: Option<&str>,
    shadow_hash: Option<&str>,
) -> Option<Direction> {
    if !crate::blob_filter::is_text_lane(path) {
        return None;
    }
    Some(decide_direction(
        state,
        local_hash,
        server_hash,
        shadow_hash,
    ))
}

/// AR-003 (TKT-c41c2225): classification of one server-wins pull's result for
/// failure-honest accounting. PURE (table-tested) so the RED-cycle gate can be
/// reasoned about without a live server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullResultClass {
    /// Server bytes materialized + hash-verified, OR resolved to a legitimate
    /// in-sync no-write. The divergence is gone.
    Succeeded,
    /// Errored (fetch/decode/materialize/integrity). Still divergent; retried
    /// and kept in the durable retry ledger.
    Failed,
    /// Deferred by a guard (conflict-storm breaker open). Still divergent;
    /// retried next pass.
    Deferred,
}

/// Classify a single pull result. `Err` (fetch/materialize) and a post-write
/// integrity failure are FAILED.
///
/// R2 / F-B1.2 (TKT-989ad5f2): every REFUSAL skip — a pull the daemon declined
/// to converge because it would strip/overwrite local — is DEFERRED (still
/// divergent), NOT a resolved success. The pre-fix code mapped
/// `LocalEditPreserved` to `Succeeded`, so a preserved-local refusal counted as
/// a converged pull, `still_divergent` stayed 0, `cycle_red()` was false, and
/// the strand became soak-eligible while divergence persisted (AR-5). The
/// refusal skips are:
///
/// * `ConflictStormBreakerOpen` — breaker deferred the write.
/// * `LocalEditPreserved` — a genuine local edit preserved; still divergent
///   until the watcher-enqueued push lands.
/// * `GuardPreserveLocalPushUp` — anti-strip ARM 1 preserved local + enqueued
///   a compensating push; still divergent until it lands.
/// * `AppendPreservedPushUp` / `Merged` (TKT-ddff1877) — the append-aware
///   arms preserved (or merged into) local and enqueued a compensating push;
///   still divergent until it lands.
/// * `ShadowScopeSuspect` (TKT-372e31b2) — the shadow store loaded scope-
///   suspect, the whole write was refused; still divergent until the operator
///   fixes `vault_name` and the daemon restarts.
///
/// A `Wrote`/`Stashed`/`AlignedToCanonical` (incl. anti-strip ARM 2, which
/// stashes then aligns local to server) and a benign in-sync/no-op Skipped
/// (`IdenticalToLocal` / `DisabledMode` / `SubstrateRefused`) are SUCCEEDED.
pub fn classify_pull_outcome(
    res: &Result<crate::materializer::MaterializeOutcome, String>,
) -> PullResultClass {
    use crate::materializer::{MaterializeOutcome as O, SkipReason as S};
    match res {
        Err(_) => PullResultClass::Failed,
        Ok(O::IntegrityFailed { .. }) => PullResultClass::Failed,
        Ok(O::Skipped(S::ConflictStormBreakerOpen)) => PullResultClass::Deferred,
        Ok(O::Skipped(S::LocalEditPreserved)) => PullResultClass::Deferred,
        Ok(O::Skipped(S::GuardPreserveLocalPushUp { .. })) => PullResultClass::Deferred,
        // TKT-ddff1877 append-aware arms: local still differs from the server
        // head until the compensating push lands => Deferred, never Succeeded.
        Ok(O::Skipped(S::AppendPreservedPushUp { .. })) => PullResultClass::Deferred,
        Ok(O::Merged { .. }) => PullResultClass::Deferred,
        Ok(O::Skipped(S::ShadowScopeSuspect)) => PullResultClass::Deferred,
        Ok(_) => PullResultClass::Succeeded,
    }
}

pub struct VerifyRepair {
    vault_root: PathBuf,
    api: Arc<ApiClient>,
    /// CS-3 (J3, J7): the root's one journal owner, borrowed.
    journal: Arc<JournalOwner>,
    device_id: String,
    config: VerifyRepairConfig,
    /// Optional materializer used to EXECUTE server-wins PULLs in the drift
    /// arm (fetch_note → write). `None` in unit tests that only exercise the
    /// manifest / push machinery — pulls are then counted but not executed.
    materializer: Option<crate::materializer::Materializer>,
    /// Optional persistent shadow-hash store consulted by `decide_direction`
    /// to tell a genuine local edit (push) from a stale materialization (pull).
    /// `None` ⇒ every drift falls to PULL (the safe mirror-host default).
    shadow: Option<Arc<crate::sync_shadow::ShadowStore>>,
    /// AR-003 (TKT-c41c2225): durable retry ledger. Failed/deferred pulls are
    /// recorded here and cleared on success, so failed items keep durable retry
    /// state across daemon restarts (not just implicit next-scan retry). `None`
    /// in unit tests that don't exercise persistence.
    retry_ledger: Option<Arc<crate::retry_ledger::RetryLedger>>,
    /// WS-A A3 (TKT-17fc22e5): the rejected ledger. A Push-direction delta
    /// whose current content sha equals the ledgered rejected sha is NOT
    /// queued (the same bytes cannot succeed); a changed sha is queued once
    /// more. `None` = no suppression (unit tests).
    rejected_ledger: Option<Arc<crate::rejected_ledger::RejectedLedger>>,
    /// CS-3 §3.4: the borrowed process liveness. Checked after the manifest
    /// walk, before the reconcile request and immediately before the single
    /// `append_batch`. `None` (the backstop, tests): never stops.
    live: Option<tokio::sync::watch::Receiver<crate::supervise::Liveness>>,
}

/// TKT-dfbd1580 A04-7.2: the once-per-path-per-day dedup set for the
/// `blob_note_vocab_answer` log line. Process-lifetime (a `VerifyRepair` is
/// built per pass, so a per-instance set would log every pass).
fn vocab_answer_log() -> &'static std::sync::Mutex<crate::file_watcher::DropLogOnce> {
    static LOG: std::sync::OnceLock<std::sync::Mutex<crate::file_watcher::DropLogOnce>> =
        std::sync::OnceLock::new();
    LOG.get_or_init(|| {
        std::sync::Mutex::new(crate::file_watcher::DropLogOnce::new(
            crate::file_watcher::DROP_LOG_CAP,
        ))
    })
}

fn vocab_answer_should_log(path: &str, day: i64) -> bool {
    vocab_answer_log()
        .lock()
        .map(|mut d| d.should_log(path, day))
        .unwrap_or(true)
}

/// CS-3 T-CS3-16: V&R reached its park seam (between the manifest walk and
/// the reconcile request).
#[cfg(test)]
pub(crate) static VR_PARKED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

impl VerifyRepair {
    pub fn new(
        vault_root: PathBuf,
        api: Arc<ApiClient>,
        journal: Arc<JournalOwner>,
        device_id: String,
        config: VerifyRepairConfig,
    ) -> Self {
        Self {
            vault_root,
            api,
            journal,
            device_id,
            config,
            materializer: None,
            shadow: None,
            retry_ledger: None,
            rejected_ledger: None,
            live: None,
        }
    }

    /// Builder: attach the rejected ledger (WS-A A3).
    pub fn with_rejected_ledger(
        mut self,
        ledger: Arc<crate::rejected_ledger::RejectedLedger>,
    ) -> Self {
        self.rejected_ledger = Some(ledger);
        self
    }

    /// CS-3 §3.4: watch the daemon's liveness (the V&R borrow).
    pub fn with_liveness(
        mut self,
        live: tokio::sync::watch::Receiver<crate::supervise::Liveness>,
    ) -> Self {
        self.live = Some(live);
        self
    }

    /// `Err(Stopped)` once liveness reads `Stopped`.
    fn check_live(&self, at: &'static str) -> Result<(), VerifyRepairError> {
        if let Some(rx) = &self.live {
            if let crate::supervise::Liveness::Stopped { reason } = &*rx.borrow() {
                tracing::warn!(at, reason = %reason, "verify_repair: daemon stopping; no further changes");
                return Err(VerifyRepairError::Stopped(reason.clone()));
            }
        }
        Ok(())
    }

    /// Builder: attach the durable retry ledger (AR-003).
    pub fn with_retry_ledger(mut self, ledger: Arc<crate::retry_ledger::RetryLedger>) -> Self {
        self.retry_ledger = Some(ledger);
        self
    }

    /// Builder: attach the materializer used to EXECUTE server-wins pulls.
    pub fn with_materializer(mut self, m: crate::materializer::Materializer) -> Self {
        self.materializer = Some(m);
        self
    }

    /// Builder: attach the persistent shadow-hash store for drift-direction.
    pub fn with_shadow(mut self, shadow: Arc<crate::sync_shadow::ShadowStore>) -> Self {
        self.shadow = Some(shadow);
        self
    }

    /// Full owner-invoked sweep:
    /// 1. Walk + hash → local manifest.
    /// 2. POST /api/sync/reconcile-batch ({paths:[{path, fs_hash}]}).
    /// 3. Enqueue a push for every drift / missing-on-server delta.
    /// 4. Return structured report.
    pub async fn run(&self) -> Result<VerifyRepairReport, VerifyRepairError> {
        let started = Instant::now();
        let mut report = VerifyRepairReport::default();

        let manifest = self.build_local_manifest_parallel(&mut report).await?;
        report.files_scanned = manifest.len();
        self.check_live("after_manifest_walk")?;
        #[cfg(test)]
        if crate::faults::armed("vr.park_until_stopped") {
            if let Some(rx) = &self.live {
                let mut rx = rx.clone();
                VR_PARKED.store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    rx.wait_for(|l| *l != crate::supervise::Liveness::Live),
                )
                .await;
            }
        }

        // v0.4.10: send the manifest as the reconcile-batch payload —
        // `{paths:[{path, fs_hash}]}`, where fs_hash is the raw-file SHA-256 we
        // already computed during the walk (== server `vault_reconcile_state.fs_hash`).
        let api_paths: Vec<ReconcileBatchItem> = manifest
            .iter()
            .map(|m| ReconcileBatchItem {
                path: m.path.clone(),
                fs_hash: m.content_hash.clone(),
            })
            .collect();

        let req = ReconcileBatchRequest { paths: api_paths };

        self.check_live("before_reconcile_request")?;
        let deltas = match self.api.reconcile_batch(&req).await {
            Ok(r) => r.deltas,
            Err(e) => {
                tracing::error!("reconcile-batch failed: {e}");
                return Err(VerifyRepairError::Api(e));
            }
        };

        // Build a quick lookup: path → ManifestEntry so we can locate the
        // on-disk file for push deltas and enqueue a push.
        let local_index: std::collections::HashMap<&str, &ManifestEntry> =
            manifest.iter().map(|m| (m.path.as_str(), m)).collect();

        // Collect all push events during the delta loop, then write them to the
        // journal in ONE batched append after the loop (replaces N open/flush/
        // close cycles with a single one).
        let mut pending_pushes: Vec<PushEvent> = Vec::new();
        // fix/reconcile-server-wins-shadow: paths whose local copy is a STALE
        // prior-materialization (server moved since we synced) — resolve these
        // server-wins (PULL + overwrite local), NOT push (which 409-churned).
        let mut pending_pulls: Vec<String> = Vec::new();
        // P0 2026-08-26: paths the server has retired that are still local.
        let mut pending_local_deletes: Vec<String> = Vec::new();

        // TKT-a3e3ceb1: a server-advertised chunk pseudo-path must never reach a
        // push / pull / local-delete decision. One summary line per pass.
        let delta_chunk_refusals = crate::path_policy::ChunkRefusals::new();
        for delta in &deltas {
            if delta_chunk_refusals.refuse(&delta.path) {
                continue;
            }
            let server_hash = delta.server_hash.as_deref();
            let local_hash = local_index
                .get(delta.path.as_str())
                .map(|m| m.content_hash.as_str())
                .unwrap_or("");
            let shadow_hash = self.shadow.as_ref().and_then(|s| s.get(&delta.path));
            // TKT-dfbd1580 A04-7.1: a note-lane item never carries `lane`, so
            // an item that does is not a note answer, whatever its path.
            let dir = if delta.lane.is_some() {
                None
            } else {
                decide_direction_for_path(
                    &delta.path,
                    &delta.state,
                    local_hash,
                    server_hash,
                    shadow_hash.as_deref(),
                )
            };
            let Some(dir) = dir else {
                let lane = delta.lane.as_ref().and_then(|l| l.as_str());
                if !crate::blob_filter::is_text_lane(&delta.path)
                    && crate::blob_filter::is_blob_lane_answer(lane, &delta.state)
                {
                    report.blob_answer_unrouted = report.blob_answer_unrouted.saturating_add(1);
                    continue;
                }
                // TKT-dfbd1580 A04-7.2: a note-vocabulary answer for a
                // non-text-lane path. No delete, no pull, no push; counted,
                // logged once per path per day.
                let n = report
                    .blob_note_vocab_answer
                    .entry(delta.state.clone())
                    .or_insert(0);
                *n = n.saturating_add(1);
                let day = chrono::Utc::now().timestamp().div_euclid(86_400);
                if vocab_answer_should_log(&delta.path, day) {
                    tracing::warn!(
                        path = %delta.path,
                        state = %delta.state,
                        "reconcile-batch: answer for a non-text-lane path IGNORED (A04-7.2 blob_note_vocab_answer; no delete, pull or push)"
                    );
                }
                continue;
            };

            match dir {
                Direction::Push => {
                    let local = local_index.get(delta.path.as_str());

                    // WS-A A3 (TKT-17fc22e5, AR-007): these exact bytes were
                    // rejected permanently (server 400/422 or local I3) less
                    // than 24 h ago. Queueing them again cannot succeed — this
                    // is the re-queue loop that produced 215 rejections/day for
                    // 3 paths. Not counted as a queued push; counted under
                    // `rejected_skipped_count`. A changed sha, or an expired
                    // window (one retry per path per day), falls through.
                    if let (Some(l), Some(local)) = (&self.rejected_ledger, local) {
                        if l.should_suppress(&delta.path, &local.content_hash) {
                            tracing::debug!(
                                path = %delta.path,
                                sha = %local.content_hash,
                                "reconciliation: push NOT queued - these bytes were rejected permanently within the last 24h (rejected ledger); retried once a day or when the bytes change"
                            );
                            report.rejected_skipped_count += 1;
                            continue;
                        }
                    }

                    // Local is authoritative (genuine edit, or missing-on-server
                    // create) → upload. Counted under modify_count (field name
                    // kept for tray/dialog compatibility).
                    report.modify_count += 1;
                    if report.modify_paths_sample.len() < SAMPLE_CAP {
                        report.modify_paths_sample.push(delta.path.clone());
                    }

                    let Some(local) = local else {
                        // reconcile-batch only echoes paths we sent, so this is
                        // unreachable in practice; guard defensively.
                        tracing::warn!(
                            path = %delta.path,
                            state = %delta.state,
                            "reconcile-batch delta for a path not in local manifest"
                        );
                        report.errors.push((
                            delta.path.clone(),
                            "delta path not in local manifest".to_string(),
                        ));
                        continue;
                    };

                    // LIGHTWEIGHT (lazy) push ref — no file read here. The
                    // push_client reads the body from disk at drain time. R4 /
                    // F-B3.2 (TKT-989ad5f2): the CAS base is a THREE-STATE derived
                    // from the reconcile delta: `KnownBase(server_hash)` for drift
                    // (overwrite the diverged row), `NoRow` for missing-on-server
                    // (force a CREATE). `NoRow` is explicitly NOT `Unknown`, so
                    // push_client never shadow-backfills a stale hash onto a path
                    // the server has no row for.
                    let base = match delta.server_hash.clone() {
                        Some(h) => PushBase::KnownBase(h),
                        None => PushBase::NoRow,
                    };
                    pending_pushes.push(self.build_modify_push(local, base));
                }
                Direction::Pull => {
                    // Our local is stale (the server moved since we last synced,
                    // or we never synced this path) → server-wins: fetch + write
                    // (overwrite local). Executed after the loop with bounded
                    // concurrency. Counted under add_count (Pull semantics).
                    tracing::info!(
                        path = %delta.path,
                        state = %delta.state,
                        shadow = ?shadow_hash,
                        server = ?server_hash,
                        "reconciliation: stale local — resolving server-wins (pull)"
                    );
                    pending_pulls.push(delta.path.clone());
                }
                Direction::DeleteLocal => {
                    tracing::info!(
                        path = %delta.path,
                        state = %delta.state,
                        "reconciliation: server retired this note — converging by SOFT-DELETING local (P0 2026-08-26)"
                    );
                    pending_local_deletes.push(delta.path.clone());
                }
                Direction::Noop => {
                    if delta.state != "match" {
                        // Forward-compat: an unrecognized state is handled
                        // conservatively (no push/pull) and logged.
                        tracing::warn!(
                            path = %delta.path,
                            state = %delta.state,
                            "reconcile-batch: unknown delta state — skipping (noop)"
                        );
                    }
                }
            }
        }

        delta_chunk_refusals.log_summary("verify_repair.deltas");

        // Batch-write all collected push refs in ONE journal append cycle.
        // append_batch degrades gracefully: if the batch would exceed the
        // journal capacity it writes what fits and returns the count, logging
        // a warning. We surface a shortfall as a report error so the owner
        // sees that not everything queued.
        if !pending_pushes.is_empty() {
            let queued = pending_pushes.len();
            self.check_live("before_append_batch")?;
            match self.journal.append_batch(pending_pushes) {
                Ok(written) if written < queued => {
                    tracing::warn!(
                        written,
                        queued,
                        "verify_repair: journal capacity reached — only {written}/{queued} pushes queued"
                    );
                    report.errors.push((
                        "<journal>".to_string(),
                        format!("journal capacity reached: only {written}/{queued} pushes queued"),
                    ));
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(error = %e, "verify_repair: append_batch failed");
                    report.errors.push(("<journal>".to_string(), e.to_string()));
                }
            }
        }

        // P0 2026-08-26: EXECUTE the local soft-deletes for notes the server has
        // retired. This is the ONLY non-SSE path by which a delete converges to a
        // peer, so without it a delete SSE drops is divergent forever.
        //
        // FAIL-SAFE CIRCUIT BREAKER. This is the one place the reconciler removes
        // local files on the SERVER's word, so a wrong/rolled-back server state
        // could otherwise sweep a vault. If one pass would soft-delete more than
        // `MAX_RECONCILE_LOCAL_DELETES` paths, we do NONE of them and log loudly:
        // a legitimate bulk delete converges over several passes or via the live
        // SSE path, whereas a mass mis-report is refused outright. Deliberately
        // biased toward leaving a stale file present over removing a live one.
        if !pending_local_deletes.is_empty() {
            let n = pending_local_deletes.len();
            if n > MAX_RECONCILE_LOCAL_DELETES {
                tracing::error!(
                    would_delete = n,
                    cap = MAX_RECONCILE_LOCAL_DELETES,
                    "reconciliation: REFUSING to soft-delete {n} local notes in one pass (cap {MAX_RECONCILE_LOCAL_DELETES}) — this many server-retired paths at once looks like a server-side mis-report or rollback, not an owner delete. NOTHING was deleted. Investigate the server's vault_notes state before trusting this signal.",
                );
                report.errors.push((
                    "<reconcile-local-delete>".to_string(),
                    format!("refused {n} local soft-deletes in one pass (cap {MAX_RECONCILE_LOCAL_DELETES})"),
                ));
            } else if let Some(mz) = self.materializer.as_ref() {
                let mut done = 0usize;
                for path in &pending_local_deletes {
                    match mz.soft_delete(path) {
                        Ok(()) => {
                            done += 1;
                            report.delete_count += 1;
                            if report.delete_paths_sample.len() < SAMPLE_CAP {
                                report.delete_paths_sample.push(path.clone());
                            }
                        }
                        Err(e) => {
                            tracing::warn!(path = %path, error = %e, "reconciliation: local soft-delete failed; retried next pass");
                            report.errors.push((path.clone(), e.to_string()));
                        }
                    }
                }
                tracing::warn!(
                    soft_deleted = done,
                    requested = n,
                    "reconciliation: converged {done}/{n} server-retired note(s) by soft-deleting local (renamed to .deleted-<ts>, recoverable)"
                );
            } else {
                tracing::info!(
                    pending = n,
                    "reconciliation: {n} server-retired note(s) pending local soft-delete but no materializer is wired (unit-test path); nothing removed"
                );
            }
        }

        // fix/reconcile-server-wins-shadow: EXECUTE the server-wins pulls. For
        // each stale-local path, fetch the server's canonical and materialize
        // it (the materializer server-wins-overwrites the divergent local;
        // class-D paths stash first). Bounded concurrency ≤4. On any
        // fetch/write error: record it and continue — idempotent, retried next
        // pass. If no materializer is wired (unit tests), we DON'T push them;
        // they're counted under a separate note so the intent is visible.
        if !pending_pulls.is_empty() {
            match &self.materializer {
                Some(mat) => {
                    use futures::stream::{self, StreamExt};
                    let pull_count = pending_pulls.len();
                    let results: Vec<(
                        String,
                        Result<crate::materializer::MaterializeOutcome, String>,
                    )> = stream::iter(pending_pulls)
                        .map(|path| {
                            let api = Arc::clone(&self.api);
                            let mat = mat.clone();
                            async move {
                                match api.fetch_note(&path).await {
                                    Ok(payload) => {
                                        // R5 (TKT-f74edf99): thread the real server
                                        // change_seq so a conflict stash minted
                                        // during verify/repair is named
                                        // deterministically (never -0-NN).
                                        let r = mat
                                            .write_with_change_seq(
                                                &payload,
                                                payload.change_seq.unwrap_or(0).max(0) as u64,
                                            )
                                            .map_err(|e| format!("materialize: {e}"));
                                        (path, r)
                                    }
                                    Err(e) => (path, Err(format!("fetch: {e}"))),
                                }
                            }
                        })
                        .buffer_unordered(4)
                        .collect()
                        .await;

                    // AR-003: failure-honest accounting. Distinguish succeeded
                    // (materialized + verified) from failed (errored) from
                    // deferred (breaker), and keep failed/deferred items in the
                    // durable retry ledger. `add_count` remains the SUCCEEDED
                    // count for tray/dialog back-compat.
                    report.pulls_attempted = pull_count;
                    for (path, res) in results {
                        match classify_pull_outcome(&res) {
                            PullResultClass::Succeeded => {
                                tracing::info!(path = %path, outcome = ?res.as_ref().ok(), "reconciliation: pulled (server-wins)");
                                report.pulls_succeeded += 1;
                                if report.add_paths_sample.len() < SAMPLE_CAP {
                                    report.add_paths_sample.push(path.clone());
                                }
                                if let Some(l) = &self.retry_ledger {
                                    l.clear(&path);
                                }
                            }
                            PullResultClass::Deferred => {
                                let reason = match &res {
                                    Ok(o) => format!("{o:?}"),
                                    Err(e) => e.clone(),
                                };
                                tracing::warn!(path = %path, reason = %reason, "reconciliation: pull DEFERRED (still divergent, will retry)");
                                report.pulls_deferred += 1;
                                if report.unresolved_paths_sample.len() < SAMPLE_CAP {
                                    report.unresolved_paths_sample.push(path.clone());
                                }
                                if let Some(l) = &self.retry_ledger {
                                    l.record_failure(&path, &format!("deferred: {reason}"));
                                }
                            }
                            PullResultClass::Failed => {
                                let e = match res {
                                    Err(e) => e,
                                    Ok(o) => format!("{o:?}"),
                                };
                                tracing::warn!(path = %path, error = %e, "reconciliation: pull failed");
                                report.pulls_failed += 1;
                                report.errors.push((path.clone(), e.clone()));
                                if report.unresolved_paths_sample.len() < SAMPLE_CAP {
                                    report.unresolved_paths_sample.push(path.clone());
                                }
                                if let Some(l) = &self.retry_ledger {
                                    l.record_failure(&path, &e);
                                }
                            }
                        }
                    }
                    report.still_divergent = report.pulls_failed + report.pulls_deferred;
                    report.add_count = report.pulls_succeeded;
                    // AR-003: emit the FULL accounting. `cycle=RED` when any pull
                    // did not converge; such a cycle must never count toward the
                    // P2-E3 soak.
                    tracing::info!(
                        attempted = report.pulls_attempted,
                        succeeded = report.pulls_succeeded,
                        failed = report.pulls_failed,
                        deferred = report.pulls_deferred,
                        still_divergent = report.still_divergent,
                        cycle = if report.cycle_red() { "RED" } else { "green" },
                        "reconciliation: server-wins pull pass complete"
                    );
                }
                None => {
                    // No materializer (unit tests / dry-run): these stale-local
                    // paths are UNRESOLVED (not executed) - count them as
                    // deferred so the cycle is honestly RED, never a false green.
                    let n = pending_pulls.len();
                    tracing::info!(
                        pending_pulls = n,
                        "reconciliation: {n} stale-local pull(s) detected but no materializer wired - deferred (cycle RED)"
                    );
                    report.pulls_attempted = n;
                    report.pulls_deferred = n;
                    report.still_divergent = n;
                    report.add_count = 0;
                    for p in pending_pulls.into_iter().take(SAMPLE_CAP) {
                        report.unresolved_paths_sample.push(p);
                    }
                }
            }
        }

        // Pull/add_count files are server-side and were NOT in our scanned
        // local set, so they don't subtract from scanned. delete_count is
        // always 0 (no server delete concept). In-sync = scanned minus the
        // local files we need to push.
        report.files_in_sync = report.files_scanned.saturating_sub(report.modify_count);
        report.elapsed_ms = started.elapsed().as_millis() as u64;
        Ok(report)
    }

    /// Walk-and-hash without API call — useful for tests and dry-run.
    /// SEQUENTIAL: runs the walk + SHA on the calling thread, so it needs no
    /// tokio runtime and stays usable from plain sync `#[test]`s. Production
    /// `run()` uses the parallel variant instead. Always returns a fresh
    /// report-less list; counters from the walk (substrate refused, extension
    /// filtered, etc.) are not surfaced here.
    pub fn build_local_manifest(&self) -> Result<Vec<ManifestEntry>, VerifyRepairError> {
        let mut throwaway = VerifyRepairReport::default();
        self.build_local_manifest_with_report(&mut throwaway)
    }

    /// SEQUENTIAL manifest build with counter surfacing. Phase 1 collects the
    /// candidate paths (filters + counters), Phase 2 hashes them inline on the
    /// current thread. Shares the exact filter logic with the parallel path
    /// via `collect_candidate_paths`.
    fn build_local_manifest_with_report(
        &self,
        report: &mut VerifyRepairReport,
    ) -> Result<Vec<ManifestEntry>, VerifyRepairError> {
        let candidates = self.collect_candidate_paths(report)?;
        let mut out: Vec<ManifestEntry> = Vec::with_capacity(candidates.len());
        for c in candidates {
            match hash_file(&c.canonical) {
                Ok((hash, size)) => out.push(ManifestEntry {
                    path: c.rel,
                    content_hash: hash,
                    size_bytes: size,
                }),
                Err(e) => {
                    tracing::warn!(path = %c.rel, error = %e, "hash_file failed");
                    report.errors.push((c.rel, e.to_string()));
                }
            }
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    /// PARALLEL manifest build used by `run()`. Phase 1 (`collect_candidate_paths`)
    /// is the same sequential walk + filtering as the sync path. Phase 2 hashes
    /// the survivors via `spawn_blocking` jobs scheduled through a bounded
    /// `JoinSet` (≤ `max_concurrent_hashes` in flight) so 28k files saturate the
    /// blocking pool instead of hashing serially. Result is sorted by path so it
    /// is byte-identical (modulo nothing — sorted) to the sequential output.
    pub async fn build_local_manifest_parallel(
        &self,
        report: &mut VerifyRepairReport,
    ) -> Result<Vec<ManifestEntry>, VerifyRepairError> {
        let candidates = self.collect_candidate_paths(report)?;

        let cap = if self.config.max_concurrent_hashes == 0 {
            8
        } else {
            self.config.max_concurrent_hashes
        };

        let mut out: Vec<ManifestEntry> = Vec::with_capacity(candidates.len());
        let mut join_set: tokio::task::JoinSet<HashJobOutput> = tokio::task::JoinSet::new();
        let mut iter = candidates.into_iter();
        let mut in_flight = 0usize;

        // Prime the pump up to `cap`, then refill as each task drains so we
        // never exceed `cap` blocking jobs concurrently.
        loop {
            while in_flight < cap {
                let Some(c) = iter.next() else { break };
                let canon = c.canonical.clone();
                let rel = c.rel.clone();
                join_set.spawn_blocking(move || (rel, canon.clone(), hash_file(&canon)));
                in_flight += 1;
            }

            let Some(joined) = join_set.join_next().await else {
                break;
            };
            in_flight -= 1;

            match joined {
                Ok((rel, _canon, Ok((hash, size)))) => out.push(ManifestEntry {
                    path: rel,
                    content_hash: hash,
                    size_bytes: size,
                }),
                Ok((rel, _canon, Err(e))) => {
                    tracing::warn!(path = %rel, error = %e, "hash_file failed");
                    report.errors.push((rel, e.to_string()));
                }
                Err(join_err) => {
                    // spawn_blocking task panicked or was cancelled. Surface it
                    // as a generic error keyed on "<hash task>".
                    tracing::warn!(error = %join_err, "hash spawn_blocking task failed");
                    report
                        .errors
                        .push(("<hash task>".to_string(), join_err.to_string()));
                }
            }
        }

        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    /// Phase 1: sequential walk + filtering. Returns the candidate files that
    /// survived every gate (R7 symlink-escape, hardcoded excludes, substrate
    /// fence, extension allow-list). Mutates `report` walk counters
    /// (substrate_refused_count, extension_filtered_count, errors). Does NOT
    /// hash — that's Phase 2's job (sequential or parallel).
    fn collect_candidate_paths(
        &self,
        report: &mut VerifyRepairReport,
    ) -> Result<Vec<CandidatePath>, VerifyRepairError> {
        let root = match self.vault_root.canonicalize() {
            Ok(r) => r,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Empty/non-existent vault → empty manifest, no error.
                return Ok(Vec::new());
            }
            Err(e) => return Err(VerifyRepairError::Io(e)),
        };

        let mut out: Vec<CandidatePath> = Vec::new();
        let chunk_refusals = crate::path_policy::ChunkRefusals::new();

        for entry in WalkDir::new(&root).follow_links(false).into_iter() {
            let entry = match entry {
                Ok(e) => e,
                Err(e) => {
                    let p = e
                        .path()
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or_else(|| "<unknown>".to_string());
                    tracing::warn!(path = %p, error = %e, "walkdir error");
                    report.errors.push((p, e.to_string()));
                    continue;
                }
            };
            // R6 / F-A4.1 (TKT-989ad5f2): a symlink inside the vault scan path
            // is SKIPPED, but VISIBLY — WARN + a report counter. `follow_links`
            // is false, so a symlink surfaces as a symlink entry (never a file),
            // and the pre-fix `!is_file() -> continue` dropped it with zero log.
            // Symlinks are not synced (their target's identity/containment is
            // ambiguous and a dangling one has no content), but the operator MUST
            // be able to see they exist (trinity's 6 dangling conductor symlinks
            // were invisible in a 1.4GB daily log, RC-A4).
            if entry.file_type().is_symlink() {
                report.symlinks_skipped += 1;
                tracing::warn!(
                    path = %entry.path().display(),
                    "verify_repair: SYMLINK inside vault scan path — SKIPPED (not synced; symlinks_skipped counter bumped)"
                );
                continue;
            }
            if !entry.file_type().is_file() {
                continue;
            }
            let abs = entry.path();

            // R7 — canonicalize + assert containment. Skip symlink escapes.
            let canon = match abs.canonicalize() {
                Ok(c) => c,
                Err(e) => {
                    tracing::warn!(path = %abs.display(), error = %e, "canonicalize failed");
                    report
                        .errors
                        .push((abs.display().to_string(), e.to_string()));
                    continue;
                }
            };
            if !canon.starts_with(&root) {
                tracing::warn!(path = %abs.display(), "path escapes vault_root via symlink — skipping");
                continue;
            }

            // Relative path with forward slashes.
            let rel = match canon.strip_prefix(&root) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let rel_str = path_to_forward_slash(rel);

            // Hardcoded excludes (anywhere in the path).
            if self
                .config
                .hardcoded_excludes
                .iter()
                .any(|ex| starts_with_or_contains_segment(&rel_str, ex))
            {
                continue;
            }

            // D5 (S511, TKT-2dc9a17e): conflict-copy stashes
            // (`<stem>.conflict-from-<host>-<seq>.md`) must NEVER enter the
            // reconcile manifest, or the backstop would push them up / re-fan
            // them across hosts (multiplying conflict copies fleet-wide). They
            // are local-only preservation siblings. Kept aligned with
            // file_watcher's classify-time exclude.
            if is_conflict_copy_rel(&rel_str) {
                tracing::debug!(path = %rel_str, "verify_repair: conflict-copy excluded from manifest");
                continue;
            }

            // B3 (S534): macOS junk — AppleDouble `._*` sidecars (at ANY depth)
            // and `.DS_Store`. An `._Foo.md` ends in an allowed extension, so the
            // ext gate below does NOT catch it; without this the reconcile walk
            // enqueues AppleDouble/Finder tar artifacts for push. Reuses the same
            // `rasp_fence::is_junk_path` the file_watcher applies at classify
            // time, keeping the two enqueue paths aligned. The `._` check
            // requires a literal underscore after the dot, so a legit
            // `_Underscore.md` (and `.nx-<host>/` namespaces) are NOT excluded.
            if is_junk_path(&rel_str) {
                tracing::debug!(path = %rel_str, "verify_repair: macOS junk (AppleDouble/.DS_Store) excluded from manifest");
                continue;
            }

            // TKT-a3e3ceb1: a `<name>.md#chunk_N` file (materialized by an older
            // daemon) is a pseudo-row residue, never a note: never hashed,
            // never manifested, never pushed.
            if chunk_refusals.refuse(&rel_str) {
                continue;
            }

            // Substrate fence.
            if self.config.respect_substrate_fence {
                if let PathClassification::Substrate { rule } = classify_path(&rel_str) {
                    report.substrate_refused_count += 1;
                    tracing::debug!(path = %rel_str, rule, "verify_repair: substrate refused");
                    continue;
                }
            }

            // Extension gate. TKT-dfbd1580 A04-9.6: a non-text-lane path is
            // dropped whatever `allowed_extensions` says (the configured list
            // can only narrow the text lane; `""` would otherwise suffix-match
            // every path).
            if !crate::blob_filter::is_text_lane(&rel_str) {
                report.extension_filtered_count += 1;
                report.nonmd_unrouted_count += 1;
                continue;
            }
            if !ext_allowed(&rel_str, &self.config.allowed_extensions) {
                report.extension_filtered_count += 1;
                continue;
            }

            out.push(CandidatePath {
                canonical: canon,
                rel: rel_str,
            });
        }

        chunk_refusals.log_summary("verify_repair.manifest");
        Ok(out)
    }

    /// Build a LIGHTWEIGHT (lazy) Modify push for a reconcile delta. Does NOT
    /// read the file — `content_bytes: None` tells push_client to read the body
    /// from disk at drain time. `content_sha` is the LOCAL (new) hash we're
    /// writing (from the manifest walk; no re-hash).
    ///
    /// v0.4.11: `base_hash` is the server-side CAS base the push handler checks
    /// against `vault_reconcile_state.fs_hash` — it MUST be the server's CURRENT
    /// hash, NOT our local one.
    ///
    /// - `drift` → `PushBase::KnownBase(server_hash)` (from the reconcile delta)
    ///   so the CAS passes and the local version overwrites the diverged server
    ///   one. Honored verbatim by push_client; NEVER shadow-backfilled.
    /// - `missing-on-server` → `PushBase::NoRow` (R4 / F-B3.2, TKT-989ad5f2):
    ///   the server has no row, so force a CREATE (wire base `""`). This is
    ///   distinct from a watcher `Unknown`; the pre-fix `None` conflated the two,
    ///   so push_client shadow-backfilled a stale hash and 409'd forever against
    ///   a row that does not exist (the perpetual CAS-409 push loop).
    ///
    /// v0.4.10 wrongly sent our LOCAL hash here, which by definition mismatches
    /// a drifted server row → every drift push 409'd `ConflictUnrecoverable`.
    fn build_modify_push(&self, entry: &ManifestEntry, base_hash: PushBase) -> PushEvent {
        PushEvent {
            schema_version: CURRENT_SCHEMA,
            id: new_event_id(),
            path: entry.path.clone(),
            action: PushAction::Modify,
            base_hash,
            content_sha: entry.content_hash.clone(),
            content_bytes: None,
            queued_at: chrono::Utc::now(),
            device_id: self.device_id.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

/// B4 (Nexus Sync): pure helper that derives the ordered list of
/// `(root_path, subscriber_id)` pairs to reconcile, one per sync root.
///
/// * `root.subscriber_id` non-empty → use it (the root has its own registered
///   subscriber).
/// * Empty → fall back to `fallback_subscriber_id` (the top-level
///   `Config.subscriber_id`; matches back-compat behaviour in lib.rs).
///
/// Returns an empty Vec when `sync_roots` is empty. Callers iterate the
/// returned pairs, constructing one `VerifyRepair` per entry.
pub fn roots_to_reconcile_pairs(
    sync_roots: &[crate::config::SyncRoot],
    fallback_subscriber_id: &str,
) -> Vec<(PathBuf, String)> {
    sync_roots
        .iter()
        .map(|root| {
            let sub_id = if !root.subscriber_id.is_empty() {
                root.subscriber_id.clone()
            } else {
                fallback_subscriber_id.to_string()
            };
            (root.path.clone(), sub_id)
        })
        .collect()
}

fn path_to_forward_slash(p: &Path) -> String {
    // D8 (S511, TKT-2dc9a17e): canonicalize the manifest key to the ONE
    // fleet-wide form (NFC + forward-slash) so the reconcile manifest path the
    // server echoes back, the ShadowStore key, and the push wire path all agree
    // across macOS (NFD on disk), Linux/ext4, and Windows/NTFS. Without this a
    // non-ASCII filename keys the shadow differently per host, miss -> Pull ->
    // silent revert.
    crate::sync_shadow::canonical_sync_path(&p.to_string_lossy())
}

fn ext_allowed(path: &str, allowed: &[String]) -> bool {
    let lower = path.to_ascii_lowercase();
    allowed
        .iter()
        .any(|e| lower.ends_with(&e.to_ascii_lowercase()))
}

/// D5 (S511): true iff the path's basename is a conflict-copy stash. Mirrors
/// `file_watcher::is_conflict_copy`, using the same structural parser the
/// conflict_stash module writes with so a legit note name is never excluded.
fn is_conflict_copy_rel(rel: &str) -> bool {
    rel.rsplit('/')
        .next()
        .map(|name| crate::conflict_stash::parse_conflict_filename(name).is_some())
        .unwrap_or(false)
}

/// Match `prefix` either at the very start of `rel` (most common — e.g.
/// `.obsidian/foo`) or as a `/<prefix>` substring (rare but covers nested
/// `.trash/` dirs). The trailing slash on `prefix` is required for clean
/// segment boundaries.
fn starts_with_or_contains_segment(rel: &str, prefix: &str) -> bool {
    if rel.starts_with(prefix) {
        return true;
    }
    let needle = format!("/{prefix}");
    rel.contains(&needle)
}

fn hash_file(path: &Path) -> Result<(String, u64), std::io::Error> {
    use std::io::Read;
    let mut f = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total: u64 = 0;
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    Ok((hex::encode(hasher.finalize()), total))
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::api_client::ApiClient;
    use mockito::Server;
    use std::fs;
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn test_config() -> VerifyRepairConfig {
        VerifyRepairConfig::default()
    }

    fn write_file(root: &Path, rel: &str, content: &[u8]) -> PathBuf {
        let p = root.join(rel);
        if let Some(parent) = p.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&p, content).unwrap();
        p
    }

    async fn make_journal() -> (TempDir, Arc<JournalOwner>) {
        let dir = TempDir::new().unwrap();
        let j = crate::journal_owner::test_owner(&crate::state_io::StateDir::for_test(dir.path()));
        (dir, j)
    }

    fn make_api(url: &str) -> Arc<ApiClient> {
        Arc::new(ApiClient::new(url, "vsk_test").unwrap())
    }

    async fn make_vr(
        vault_root: PathBuf,
        url: &str,
        config: VerifyRepairConfig,
    ) -> (VerifyRepair, Arc<JournalOwner>, TempDir) {
        let (jdir, journal) = make_journal().await;
        let api = make_api(url);
        let vr = VerifyRepair::new(vault_root, api, journal.clone(), "dev-test".into(), config);
        (vr, journal, jdir)
    }

    // ─── manifest-building tests ─────────────────────────────────────────

    #[tokio::test]
    async fn build_local_manifest_walks_only_allowed_extensions() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "notes/a.md", b"alpha");
        write_file(v, "notes/b.canvas", b"{}");
        write_file(v, "notes/c.png", b"PNG-bytes");
        write_file(v, "notes/d.exe", b"EXE-bytes");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        let paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        assert!(paths.contains(&"notes/a.md"));
        assert!(paths.contains(&"notes/b.canvas"));
        assert!(!paths.iter().any(|p| p.ends_with(".png")));
        assert!(!paths.iter().any(|p| p.ends_with(".exe")));
    }

    #[tokio::test]
    async fn manifest_excludes_obsidian_lattice_trash_dirs() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, ".obsidian/workspace.json", b"x");
        write_file(v, ".obsidian/plugins/foo/main.js", b"x");
        write_file(v, ".lattice-sync/shadow/bar.md", b"x");
        write_file(v, ".trash/old.md", b"x");
        write_file(v, "_archive/2024.md", b"x");
        write_file(v, "notes/keeper.md", b"alpha");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        let paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, vec!["notes/keeper.md"]);
    }

    #[tokio::test]
    async fn manifest_excludes_lattice_runtime_and_rotated_variants() {
        // Regression for the 2026-06-14 push storm (450 pushes/120s): the
        // startup reconcile walk lacked `.lattice-runtime` in its excludes
        // (file_watcher had it), so it manifested the whole runtime tree —
        // including the quarantine-renamed `.lattice-runtime.STALE-S477/`
        // variant — and pushed all of it. The exclude has NO trailing slash
        // so the prefix also catches rotated `.STALE-*` variants.
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(
            v,
            ".lattice-runtime/uuid/sync-state/push_journal.jsonl",
            b"x",
        );
        write_file(v, ".lattice-runtime/shadow/x.md", b"x");
        write_file(
            v,
            ".lattice-runtime.STALE-S477/Mainframe/coordination.md",
            b"x",
        );
        write_file(
            v,
            ".lattice-runtime.STALE-S477/Mainframe/cache/dataview/q.md",
            b"x",
        );
        write_file(v, "Mainframe/.lattice-runtime.STALE-S477/memory/y.md", b"x");
        write_file(v, "notes/keeper.md", b"alpha");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        let paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(
            paths,
            vec!["notes/keeper.md"],
            "all .lattice-runtime* paths (live + rotated/stale, root + nested) must be excluded from the reconcile manifest"
        );
    }

    /// A node_modules/ under the vault must be excluded from the reconcile walk
    /// (root + nested) — it inflated the journal with tens of thousands of
    /// entries (2026-06-14). Must match file_watcher's exclude.
    #[tokio::test]
    async fn manifest_excludes_node_modules() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "node_modules/sharp/README.md", b"x");
        write_file(v, "Mainframe/node_modules/semver/range.md", b"x");
        write_file(v, "notes/keeper.md", b"alpha");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        let paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(
            paths,
            vec!["notes/keeper.md"],
            "node_modules/ (root + nested) must be excluded from the reconcile manifest"
        );
    }

    /// B3 (S534): macOS AppleDouble `._*` sidecars (root + nested) and
    /// `.DS_Store` must NEVER enter the reconcile manifest — they are tar/Finder
    /// artifacts that end in an allowed extension (`._Foo.md` ends in `.md`), so
    /// the ext gate does not catch them; the reconcile walk would otherwise push
    /// them. A legit `_Underscore.md` (single leading underscore, no dot) and a
    /// normal `Foo.md` MUST still be manifested.
    #[tokio::test]
    async fn manifest_excludes_appledouble_and_dsstore() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        // AppleDouble sidecars — root + nested.
        write_file(v, "._Bar.md", b"appledouble");
        write_file(v, "04_Entities/._Foo.md", b"appledouble");
        // .DS_Store — root + nested.
        write_file(v, ".DS_Store", b"dsstore");
        write_file(v, "04_Entities/.DS_Store", b"dsstore");
        // Legit files that MUST survive.
        write_file(v, "04_Entities/Foo.md", b"real");
        write_file(v, "_Underscore.md", b"real");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        let mut paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        paths.sort_unstable();
        assert_eq!(
            paths,
            vec!["04_Entities/Foo.md", "_Underscore.md"],
            "AppleDouble/.DS_Store excluded; legit `Foo.md` + `_Underscore.md` kept"
        );
    }

    /// D5 (S511, TKT-2dc9a17e): conflict-copy stashes must never enter the
    /// reconcile manifest (else the backstop pushes them up / re-fans them
    /// across hosts, multiplying copies). A legit note that merely contains the
    /// word "conflict" stays in the manifest.
    #[tokio::test]
    async fn manifest_excludes_conflict_copies() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "notes/x.conflict-from-trinity-123.md", b"loser");
        write_file(v, "notes/x.conflict-from-cody-link-9-2.md", b"loser2");
        write_file(v, "notes/My conflict notes.md", b"legit");
        write_file(v, "notes/keeper.md", b"alpha");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        let mut paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        paths.sort();
        assert_eq!(
            paths,
            vec!["notes/My conflict notes.md", "notes/keeper.md"],
            "conflict-from stashes excluded; legit 'conflict' note kept"
        );
    }

    #[tokio::test]
    async fn manifest_includes_former_substrate_paths() {
        // "substrate must sync" (2026-06-20): the substrate fence is lifted, so
        // former-substrate files now appear in the reconcile manifest as
        // ordinary content and substrate_refused_count stays 0.
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "00_VAULT.md", b"x");
        write_file(v, "02_Projects/Protocols/X.md", b"x");
        write_file(v, "_rapport/people/alice/notes.md", b"x");
        write_file(v, "_rapport/groups/dev.md", b"x");
        write_file(v, "_rapport/triage/inbox.md", b"x");
        write_file(v, "CLAUDE.md", b"x");
        write_file(v, "02_Projects/Foo/Family.md", b"x");
        write_file(v, "01_Inbox/note.md", b"content");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let mut report = VerifyRepairReport::default();
        let m = vr.build_local_manifest_with_report(&mut report).unwrap();
        let mut paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        paths.sort();
        assert_eq!(
            paths,
            vec![
                "00_VAULT.md",
                "01_Inbox/note.md",
                "02_Projects/Foo/Family.md",
                "02_Projects/Protocols/X.md",
                "CLAUDE.md",
                "_rapport/groups/dev.md",
                "_rapport/people/alice/notes.md",
                "_rapport/triage/inbox.md",
            ],
            "all former-substrate files now sync as content"
        );
        // No path is refused as substrate anymore.
        assert_eq!(report.substrate_refused_count, 0);
    }

    #[tokio::test]
    async fn manifest_includes_root_family_md_after_rasp_rebuild() {
        // v0.3 RASP scoped Family.md to 02_Projects/** — root Family.md
        // is now content, must appear in the manifest.
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "Family.md", b"root-family-content");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        assert!(m.iter().any(|e| e.path == "Family.md"));
    }

    #[tokio::test]
    async fn manifest_hashes_match_known_vectors() {
        // SHA-256("abc") = ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "abc.md", b"abc");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!(
            m[0].content_hash,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(m[0].size_bytes, 3);
    }

    #[tokio::test]
    async fn manifest_canonicalizes_forward_slash() {
        // Even on Windows the manifest entries should be forward-slashed.
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "deep/nested/path/note.md", b"x");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        assert_eq!(m.len(), 1);
        assert!(!m[0].path.contains('\\'));
        assert_eq!(m[0].path, "deep/nested/path/note.md");
    }

    #[tokio::test]
    async fn manifest_handles_empty_vault_gracefully() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        assert_eq!(m.len(), 0);
    }

    #[tokio::test]
    async fn manifest_handles_missing_vault_root_gracefully() {
        // vault_root does not exist on disk.
        let vault = TempDir::new().unwrap();
        let v = vault.path().join("does-not-exist");
        let (vr, _j, _jd) = make_vr(v, "http://127.0.0.1:1", test_config()).await;
        let m = vr.build_local_manifest().unwrap();
        assert_eq!(m.len(), 0);
    }

    #[tokio::test]
    async fn extension_filtered_count_populated() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "a.md", b"x");
        write_file(v, "b.png", b"x");
        write_file(v, "c.exe", b"x");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let mut report = VerifyRepairReport::default();
        let _m = vr.build_local_manifest_with_report(&mut report).unwrap();
        assert_eq!(report.extension_filtered_count, 2);
    }

    #[tokio::test]
    async fn parallel_manifest_matches_sequential_sorted() {
        // ~20 files across nested dirs + a mix of allowed/filtered/substrate;
        // the parallel build must produce the SAME entries (sorted) as the
        // sequential build.
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        for i in 0..20 {
            write_file(
                v,
                &format!("notes/n{i:02}.md"),
                format!("body-{i}").as_bytes(),
            );
        }
        write_file(v, "deep/a/b/c.canvas", b"{}");
        write_file(v, "ignored.png", b"img"); // extension-filtered
        write_file(v, ".obsidian/workspace.json", b"x"); // hardcoded exclude
        write_file(v, "CLAUDE.md", b"x"); // former substrate — now content (.md)

        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;

        let mut seq_report = VerifyRepairReport::default();
        let mut seq = vr
            .build_local_manifest_with_report(&mut seq_report)
            .unwrap();
        seq.sort_by(|a, b| a.path.cmp(&b.path));

        let mut par_report = VerifyRepairReport::default();
        let par = vr
            .build_local_manifest_parallel(&mut par_report)
            .await
            .unwrap();

        assert_eq!(seq, par, "parallel manifest differs from sequential");
        // 20 .md + 1 .canvas + CLAUDE.md (former substrate, now content) survive.
        assert_eq!(par.len(), 22);
        assert_eq!(
            seq_report.substrate_refused_count,
            par_report.substrate_refused_count
        );
        assert_eq!(
            seq_report.extension_filtered_count,
            par_report.extension_filtered_count
        );
    }

    #[tokio::test]
    async fn parallel_manifest_respects_zero_concurrency_default() {
        // max_concurrent_hashes = 0 must NOT divide-by-zero / spin; it should
        // default to a sane cap and still hash everything.
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        for i in 0..10 {
            write_file(v, &format!("f{i}.md"), format!("c{i}").as_bytes());
        }
        let mut cfg = test_config();
        cfg.max_concurrent_hashes = 0;
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", cfg).await;
        let mut report = VerifyRepairReport::default();
        let m = vr.build_local_manifest_parallel(&mut report).await.unwrap();
        assert_eq!(m.len(), 10);
    }

    // ─── run() — HTTP-driven tests ───────────────────────────────────────

    #[tokio::test]
    async fn run_calls_reconcile_with_local_manifest() {
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "notes/a.md", b"alpha");
        write_file(vault.path(), "notes/b.md", b"beta");

        let mut srv = Server::new_async().await;
        let m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            // v0.4.10 contract: request is {paths:[{path,fs_hash}]} — assert the
            // manifest paths are present (and the legacy device_id is gone).
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""path":"notes/a\.md""#.to_string()),
                mockito::Matcher::Regex(r#""fs_hash""#.to_string()),
            ]))
            .with_status(200)
            // All sent paths in sync → server may return them as "match" or omit
            // them; an empty deltas list is the canonical "nothing to push".
            .with_body(r#"{"deltas":[]}"#)
            .expect(1)
            .create_async()
            .await;

        let (vr, _j, _jd) = make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let report = vr.run().await.unwrap();
        m.assert_async().await;
        assert_eq!(report.files_scanned, 2);
        assert_eq!(report.modify_count, 0);
        assert_eq!(report.add_count, 0);
        assert_eq!(report.delete_count, 0);
        assert_eq!(report.files_in_sync, 2);
    }

    #[tokio::test]
    async fn run_enqueues_pushes_for_drift_state() {
        // fix/reconcile-server-wins-shadow: drift is now PUSH only when the
        // shadow == the current server hash (the server hasn't moved since we
        // last synced ⇒ the local≠server diff is a genuine local edit). Seed
        // the shadow with the server's current hash to model that case.
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "notes/a.md", b"alpha-local");

        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            // local differs from server → "drift"; shadow==server → local edit → push.
            .with_body(
                r#"{"deltas":[{"path":"notes/a.md","state":"drift","server_hash":"deadbeef"}]}"#,
            )
            .create_async()
            .await;

        let (vr, journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let sdir = TempDir::new().unwrap();
        let shadow = crate::sync_shadow::ShadowStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("shadow_hashes.json")),
        );
        shadow.record("notes/a.md", "deadbeef"); // last-synced server hash == current server hash
        let vr = vr.with_shadow(shadow);
        let report = vr.run().await.unwrap();
        assert_eq!(report.modify_count, 1);
        assert_eq!(report.modify_paths_sample, vec!["notes/a.md"]);

        let j = journal.clone();
        assert_eq!(j.len(), 1);
        let batch = {
            // We hold the mutex via `j`; downgrade by dropping.
            drop(j);
            let j2 = journal.clone();
            j2.drain(10).unwrap()
        };
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].0.path, "notes/a.md");
        assert_eq!(batch[0].0.action, PushAction::Modify);
        // verify_repair enqueues a LAZY ref — content is read at drain time by
        // push_client, not embedded in the journal.
        assert_eq!(batch[0].0.content_bytes, None);
        // v0.4.11: a DRIFT push must carry the SERVER's current hash as the CAS
        // base (from the delta), NOT the local hash — else the server's
        // base_hash==current check fails and the push 409s ConflictUnrecoverable.
        assert_eq!(
            batch[0].0.base_hash,
            PushBase::KnownBase("deadbeef".to_string())
        );
    }

    /// WS-A A3 (TKT-17fc22e5 / TKT-8fc0b2a4, AR-007): the re-queue loop is
    /// closed TEMPORALLY. Bytes rejected at T0 are NOT queued at T0+1h and
    /// ARE queued once at T0+25h (one attempt per path per day); a re-rejection
    /// restarts the window; changing one byte queues immediately. The push mock
    /// expects exactly 3 attempts across five passes.
    #[tokio::test]
    async fn rejected_ledger_suppresses_requeue_for_24h_then_retries_once() {
        use std::sync::atomic::{AtomicU64, Ordering};
        const T0: u64 = 1_700_000_000;
        let vault = TempDir::new().unwrap();
        let rel = "notes/Untitled 1.canvas";
        write_file(vault.path(), rel, b"{\"nodes\":[]}");

        let mut srv = Server::new_async().await;
        let _recon = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(format!(
                r#"{{"deltas":[{{"path":"{rel}","state":"drift","server_hash":"deadbeef"}}]}}"#
            ))
            .expect(5)
            .create_async()
            .await;
        let push = srv
            .mock("POST", "/api/sync/push")
            .with_status(400)
            .with_body(r#"{"detail":"invalid path"}"#)
            .expect(3)
            .create_async()
            .await;

        let (vr, journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let sdir = TempDir::new().unwrap();
        let shadow = crate::sync_shadow::ShadowStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("shadow_hashes.json")),
        );
        shadow.record(rel, "deadbeef"); // shadow == server => genuine local edit => Push
        let clock_t = Arc::new(AtomicU64::new(T0));
        let clock: crate::rejected_ledger::Clock = {
            let t = Arc::clone(&clock_t);
            Arc::new(move || t.load(Ordering::SeqCst))
        };
        let ledger = Arc::new(crate::rejected_ledger::RejectedLedger::in_memory_with_clock(clock));
        let vr = vr
            .with_shadow(Arc::clone(&shadow))
            .with_rejected_ledger(Arc::clone(&ledger));
        let client = crate::push_client::PushClient::new(
            make_api(&srv.url()),
            journal.clone(),
            "dev-test".into(),
            crate::push_client::PushClientConfig {
                allowed_extensions: vec![".md".into(), ".canvas".into()],
                max_retry_attempts: 1,
                initial_backoff_ms: 1,
                max_backoff_ms: 2,
                ..Default::default()
            },
            vault.path().to_path_buf(),
        )
        .with_rejected_ledger(Arc::clone(&ledger));

        // T0, pass 1: nothing ledgered => queued, drained, rejected, ledgered.
        let r1 = vr.run().await.unwrap();
        assert_eq!(r1.modify_count, 1);
        assert_eq!(r1.rejected_skipped_count, 0);
        assert_eq!(journal.len(), 1);
        let out = client.drain_once().await;
        assert!(
            matches!(
                out[0].1,
                crate::push_client::PushOutcome::Skipped(
                    crate::push_client::SkipReason::ServerRejected { status: 400, .. }
                )
            ),
            "{:?}",
            out[0].1
        );
        assert_eq!(ledger.len(), 1);
        assert_eq!(ledger.get(rel).unwrap().last_seen, T0);

        // T0+1h, pass 2: same bytes inside the window => NOT queued.
        clock_t.store(T0 + 3600, Ordering::SeqCst);
        let r2 = vr.run().await.unwrap();
        assert_eq!(
            r2.modify_count, 0,
            "unchanged rejected bytes must not be re-queued at T0+1h"
        );
        assert_eq!(r2.rejected_skipped_count, 1);
        assert_eq!(journal.len(), 0);

        // T0+25h, pass 3: window expired => queued ONCE (second push attempt),
        // rejected again => last_seen / count update.
        clock_t.store(T0 + 25 * 3600, Ordering::SeqCst);
        let r3 = vr.run().await.unwrap();
        assert_eq!(r3.modify_count, 1, "retried once after 24h");
        assert_eq!(r3.rejected_skipped_count, 0);
        client.drain_once().await;
        let e = ledger.get(rel).unwrap();
        assert_eq!(e.count, 2);
        assert_eq!(e.first_seen, T0);
        assert_eq!(e.last_seen, T0 + 25 * 3600);
        assert_eq!(e.reason, "invalid path");

        // T0+26h, pass 4: the window restarted => NOT queued.
        clock_t.store(T0 + 26 * 3600, Ordering::SeqCst);
        let r4 = vr.run().await.unwrap();
        assert_eq!(r4.modify_count, 0, "re-rejection restarts the 24h window");
        assert_eq!(r4.rejected_skipped_count, 1);

        // T0+26h, pass 5: one byte changed => queued immediately (third attempt).
        write_file(vault.path(), rel, b"{\"nodes\":[ ]}");
        let r5 = vr.run().await.unwrap();
        assert_eq!(r5.modify_count, 1, "changed bytes retry immediately");
        assert_eq!(r5.rejected_skipped_count, 0);
        client.drain_once().await;
        push.assert_async().await; // exactly 3 push attempts across 5 passes
        let e = ledger.get(rel).unwrap();
        assert_eq!(e.count, 1, "new bytes => a fresh row for the new sha");
        assert_eq!(ledger.len(), 1, "one row per path");
    }

    #[tokio::test]
    async fn run_does_not_auto_delete_local_for_server_missing() {
        // A file the server has no row for comes back "missing-on-server":
        // we upload it, and we NEVER delete the local file. delete_count stays 0.
        let vault = TempDir::new().unwrap();
        let local_path = write_file(vault.path(), "notes/orphan.md", b"local-only");

        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(r#"{"deltas":[{"path":"notes/orphan.md","state":"missing-on-server"}]}"#)
            .create_async()
            .await;

        let (vr, journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let report = vr.run().await.unwrap();
        // No delete concept — counted as a push, not a delete.
        assert_eq!(report.delete_count, 0);
        assert_eq!(report.modify_count, 1);
        assert_eq!(report.modify_paths_sample, vec!["notes/orphan.md"]);
        // File still on disk — verify_repair never deletes.
        assert!(local_path.exists());
        // The local-only file is pushed up.
        let batch = {
            let j = journal.clone();
            assert_eq!(j.len(), 1);
            j.drain(10).unwrap()
        };
        assert_eq!(batch.len(), 1);
        // R4 / F-B3.2 (TKT-989ad5f2): missing-on-server → base_hash NoRow (sent
        // as "") so the server CREATEs the row. NoRow is distinct from Unknown,
        // so push_client never shadow-backfills a stale hash here (the pre-fix
        // None conflated the two → perpetual CAS-409 push loop).
        assert_eq!(batch[0].0.base_hash, PushBase::NoRow);
    }

    #[tokio::test]
    async fn run_match_state_is_noop_no_push() {
        // v0.4.10: reconcile-batch returns "match" for in-sync paths. A match
        // must enqueue nothing. (There is no "pull" outcome — reconcile-batch
        // only echoes paths we sent; server-only files are the SSE feed's job.)
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "notes/local.md", b"present");

        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(
                r#"{"deltas":[{"path":"notes/local.md","state":"match","server_hash":"abc"}]}"#,
            )
            .create_async()
            .await;

        let (vr, journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let report = vr.run().await.unwrap();
        assert_eq!(report.modify_count, 0);
        assert_eq!(report.add_count, 0);
        assert_eq!(report.files_in_sync, 1);
        let j = journal.clone();
        assert_eq!(j.len(), 0);
    }

    #[tokio::test]
    async fn report_samples_first_50_paths() {
        let vault = TempDir::new().unwrap();
        // Write 60 local files; server reports all 60 as drift. Seed the shadow
        // with each server hash so they classify as genuine local edits (push),
        // exercising the modify_paths_sample cap (fix/reconcile-server-wins-shadow).
        let sdir = TempDir::new().unwrap();
        let shadow = crate::sync_shadow::ShadowStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("shadow_hashes.json")),
        );
        let mut diff_entries = Vec::new();
        for i in 0..60 {
            let rel = format!("notes/f{i:03}.md");
            write_file(vault.path(), &rel, format!("body-{i}").as_bytes());
            shadow.record(&rel, &format!("h{i}")); // shadow == server hash → local edit → push
            diff_entries.push(format!(
                r#"{{"path":"{rel}","state":"drift","server_hash":"h{i}"}}"#
            ));
        }
        let body = format!(r#"{{"deltas":[{}]}}"#, diff_entries.join(","));
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(body)
            .create_async()
            .await;
        let (vr, _j, _jd) = make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let vr = vr.with_shadow(shadow);
        let report = vr.run().await.unwrap();
        assert_eq!(report.modify_count, 60);
        assert_eq!(report.modify_paths_sample.len(), SAMPLE_CAP);
    }

    #[tokio::test]
    async fn substrate_refused_count_is_zero_after_fence_lift() {
        // "substrate must sync" (2026-06-20): substrate is no longer refused.
        // Former-substrate files now manifest as content, so the counter is 0
        // and every file appears.
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "CLAUDE.md", b"x");
        write_file(v, "00_VAULT.md", b"x");
        write_file(v, "_rapport/groups/dev.md", b"x");
        write_file(v, "ok.md", b"x");
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let mut report = VerifyRepairReport::default();
        let m = vr.build_local_manifest_with_report(&mut report).unwrap();
        assert_eq!(report.substrate_refused_count, 0);
        assert_eq!(m.len(), 4, "all four files sync as content");
    }

    #[tokio::test]
    async fn report_elapsed_ms_is_set() {
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "x.md", b"hi");
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(r#"{"deltas":[]}"#)
            .create_async()
            .await;
        let (vr, _j, _jd) = make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let report = vr.run().await.unwrap();
        // Lower-bound is 0 (zero-duration walks are possible on fast hardware
        // — we just confirm the field was populated by the code path, i.e. it
        // didn't remain Default::default after the explicit Instant arithmetic).
        // Use the indirect signal: `files_scanned` is 1 (not Default::default 0),
        // so we know `run()` reached the end. elapsed_ms is non-deterministic
        // upper-bound; just confirm it didn't underflow to a wildly large u64.
        assert_eq!(report.files_scanned, 1);
        assert!(report.elapsed_ms < 60_000);
    }

    #[tokio::test]
    async fn modify_for_path_not_in_local_manifest_is_reported_as_error() {
        // Defensive guard: a delta references a path we never sent (shouldn't
        // happen — reconcile-batch echoes only sent paths — but must not crash).
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "real.md", b"x");

        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(r#"{"deltas":[{"path":"phantom.md","state":"missing-on-server"}]}"#)
            .create_async()
            .await;
        let (vr, _j, _jd) = make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let report = vr.run().await.unwrap();
        assert_eq!(report.modify_count, 1);
        assert!(!report.errors.is_empty());
        assert_eq!(report.errors[0].0, "phantom.md");
    }

    #[tokio::test]
    async fn reconcile_5xx_is_surfaced_as_error() {
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "a.md", b"x");
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(500)
            .create_async()
            .await;
        let (vr, _j, _jd) = make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let r = vr.run().await;
        assert!(matches!(r, Err(VerifyRepairError::Api(_))));
    }

    // ─── fix/reconcile-server-wins-shadow: decide_direction + pull ────────

    #[test]
    fn decide_direction_table() {
        // drift + shadow absent → Pull (stale local on a mirror host).
        assert_eq!(
            decide_direction("drift", "local", Some("srv"), None),
            Direction::Pull
        );
        // drift + shadow == server → Push (server unchanged → genuine local edit).
        assert_eq!(
            decide_direction("drift", "local", Some("srv"), Some("srv")),
            Direction::Push
        );
        // drift + shadow != server → Pull (server moved since we synced).
        assert_eq!(
            decide_direction("drift", "local", Some("srv-new"), Some("srv-old")),
            Direction::Pull
        );
        // drift + server_hash None (no current server hash) + shadow present →
        // not equal → Pull.
        assert_eq!(
            decide_direction("drift", "local", None, Some("anything")),
            Direction::Pull
        );
        // missing-on-server → Push (create), shadow irrelevant.
        assert_eq!(
            decide_direction("missing-on-server", "local", None, None),
            Direction::Push
        );
        assert_eq!(
            decide_direction("missing-on-server", "local", None, Some("x")),
            Direction::Push
        );
        // match → Noop.
        assert_eq!(
            decide_direction("match", "local", Some("srv"), Some("srv")),
            Direction::Noop
        );
        // unknown state → Noop (conservative).
        assert_eq!(
            decide_direction("weird", "local", Some("srv"), None),
            Direction::Noop
        );
        // P0 2026-08-26: deleted-on-server → DeleteLocal, NOT Noop.
        //
        // THE FIELD FAILURE. Pre-fix this fell through `_ => Noop`, logging
        // "reconcile-batch: unknown delta state — skipping (noop)" every 10
        // minutes forever while a deleted note sat undead on a peer. Since
        // pull_backfill only CREATES and live SSE is intermittently lossy
        // (MEASURED on icarus 2026-08-26: hourly backfill created=11/3/4 across
        // three windows), the reconcile backstop was the ONLY thing that could
        // converge a delete SSE dropped — and it did nothing.
        assert_eq!(
            decide_direction("deleted-on-server", "local", None, Some("srv-old")),
            Direction::DeleteLocal,
            "a server-retired note that is still local must converge by deleting local"
        );
        // Independent of shadow/server hash presence: the state alone decides.
        assert_eq!(
            decide_direction("deleted-on-server", "local", None, None),
            Direction::DeleteLocal
        );
        assert_eq!(
            decide_direction("deleted-on-server", "", Some("srv"), Some("srv")),
            Direction::DeleteLocal
        );
    }

    /// P0 2026-08-26 fail-safe: the cap that stops a server mis-report from
    /// sweeping a vault. This is the ONE place the reconciler removes local
    /// files on the server's word, so the bound is load-bearing.
    #[test]
    fn reconcile_local_delete_cap_is_a_sane_fail_safe() {
        // A cap of 0 would disable convergence entirely; an unbounded cap would
        // let one bad server response delete everything. Assert the property the
        // breaker relies on, so a later "tidy-up" cannot quietly remove it.
        // `const { assert!(..) }`: these are COMPILE-TIME gates, so a later edit
        // that widens or zeroes the cap fails the BUILD rather than a test run.
        const _: () = assert!(
            MAX_RECONCILE_LOCAL_DELETES > 0,
            "a zero cap would make the reconcile backstop unable to converge ANY delete"
        );
        const _: () = assert!(
            MAX_RECONCILE_LOCAL_DELETES <= 100,
            "the cap must stay small enough that a server mis-report is refused, not applied"
        );
        // The motivating incident (295 paths) must be refused outright.
        const _: () = assert!(
            295 > MAX_RECONCILE_LOCAL_DELETES,
            "the 2026-08-25 295-note event must trip the breaker, not execute"
        );
        // Runtime read so the test is not vacuous if the consts are ever removed.
        assert_eq!(MAX_RECONCILE_LOCAL_DELETES, 50);
    }

    /// End-to-end: a stale-local drift (shadow ABSENT) resolves server-wins —
    /// the daemon fetches the server canonical and overwrites local, enqueues
    /// NO push, and counts it under add_count.
    #[tokio::test]
    async fn run_pulls_stale_local_on_drift_no_shadow() {
        use crate::materializer::{Materializer, MaterializerConfig, MaterializerMode};

        let vault = TempDir::new().unwrap();
        let ws = TempDir::new().unwrap();
        // Local stale copy.
        write_file(vault.path(), "notes/a.md", b"stale-local-bytes");

        // Server canonical bytes + their sha256.
        let server_body = "server-canonical-bytes\n";
        let server_sha = hex::encode(Sha256::digest(server_body.as_bytes()));

        let mut srv = Server::new_async().await;
        let _rec = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(format!(
                r#"{{"deltas":[{{"path":"notes/a.md","state":"drift","server_hash":"{server_sha}"}}]}}"#
            ))
            .create_async()
            .await;
        // fetch_note returns the canonical, with enriched_body == hashed bytes.
        let note_body = format!(
            r#"{{"path":"notes/a.md","frontmatter":{{}},"body":{body},"sha256":"{server_sha}","modified":"2026-06-09T00:00:00Z","enriched_body":{body}}}"#,
            body = serde_json::to_string(server_body).unwrap()
        );
        let _note = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::UrlEncoded(
                "path".into(),
                "notes/a.md".into(),
            ))
            .with_status(200)
            .with_body(note_body)
            .create_async()
            .await;

        let (vr, journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        // Materializer rooted at the vault tree (Live), integrity ON.
        let mat = Materializer::new(
            vault.path().to_path_buf(),
            Some("shadow/".into()),
            MaterializerMode::Live,
            ws.path().to_path_buf(),
            "sub-test".into(),
            MaterializerConfig::default(),
        );
        // No shadow → drift must PULL.
        let vr = vr.with_materializer(mat);
        let report = vr.run().await.unwrap();

        // No push enqueued; one pull executed.
        assert_eq!(report.modify_count, 0, "stale local must NOT push");
        assert_eq!(report.add_count, 1, "stale local must pull (server-wins)");
        assert_eq!(report.add_paths_sample, vec!["notes/a.md"]);
        let j = journal.clone();
        assert_eq!(j.len(), 0, "no push journaled for a pull");
        drop(j);
        // Local file now holds the server canonical bytes.
        let on_disk = std::fs::read_to_string(vault.path().join("notes/a.md")).unwrap();
        assert_eq!(on_disk, server_body);
    }

    // ─── AR-003 (TKT-c41c2225) failure-honest accounting ─────────────────

    #[test]
    fn classify_pull_outcome_table() {
        use crate::materializer::{MaterializeOutcome as O, SkipReason as S};
        use std::path::PathBuf;
        // Errored fetch/materialize → Failed.
        assert_eq!(
            classify_pull_outcome(&Err("fetch: decode".into())),
            PullResultClass::Failed
        );
        // Post-write integrity failure → Failed.
        assert_eq!(
            classify_pull_outcome(&Ok(O::IntegrityFailed {
                path: PathBuf::from("x.md"),
                expected_sha: "a".into(),
                actual_sha: "b".into()
            })),
            PullResultClass::Failed
        );
        // Conflict-storm breaker skip → Deferred.
        assert_eq!(
            classify_pull_outcome(&Ok(O::Skipped(S::ConflictStormBreakerOpen))),
            PullResultClass::Deferred
        );
        // Materialized → Succeeded.
        assert_eq!(
            classify_pull_outcome(&Ok(O::Wrote {
                path: PathBuf::from("x.md")
            })),
            PullResultClass::Succeeded
        );
        // R2 / F-B1.2 (TKT-989ad5f2): a preserved-local REFUSAL is Deferred
        // (still divergent), NOT Succeeded. Benign in-sync skips remain
        // Succeeded.
        assert_eq!(
            classify_pull_outcome(&Ok(O::Skipped(S::LocalEditPreserved))),
            PullResultClass::Deferred
        );
        assert_eq!(
            classify_pull_outcome(&Ok(O::Skipped(S::GuardPreserveLocalPushUp {
                enqueued_push: true
            }))),
            PullResultClass::Deferred
        );
        assert_eq!(
            classify_pull_outcome(&Ok(O::Skipped(S::IdenticalToLocal))),
            PullResultClass::Succeeded
        );
    }

    /// T6a (R2 / F-B1.2): a preserved-local refusal classifies as Deferred, not
    /// Succeeded. FAILS on pre-fix code (which returned Succeeded — the
    /// false-green strand, AR-5).
    #[test]
    fn t6a_local_edit_preserved_is_deferred_not_succeeded() {
        use crate::materializer::{MaterializeOutcome as O, SkipReason as S};
        assert_eq!(
            classify_pull_outcome(&Ok(O::Skipped(S::LocalEditPreserved))),
            PullResultClass::Deferred,
            "a preserved-local refusal is still divergent (Deferred), never Succeeded"
        );
        assert_eq!(
            classify_pull_outcome(&Ok(O::Skipped(S::GuardPreserveLocalPushUp {
                enqueued_push: true
            }))),
            PullResultClass::Deferred,
            "the anti-strip ARM-1 preserve+push skip is still divergent (Deferred)"
        );
        // TKT-372e31b2 G2: a scope-suspect refusal is a NOT-converged outcome —
        // Deferred (still divergent), never a silently Succeeded pull.
        assert_eq!(
            classify_pull_outcome(&Ok(O::Skipped(S::ShadowScopeSuspect))),
            PullResultClass::Deferred,
            "a scope-suspect refusal is still divergent (Deferred), never Succeeded"
        );
    }

    /// T6b (R2 / F-B1.2): a pass whose only pull was a preserved-local refusal
    /// is cycle RED (still_divergent > 0) and NOT soak-eligible. This is the
    /// end-to-end consequence of T6a: on pre-fix code the same pass counted the
    /// refusal as Succeeded, `still_divergent` stayed 0, and the strand was
    /// falsely soak-eligible while divergence persisted.
    #[test]
    fn t6b_preserved_local_pull_makes_cycle_red_not_soak_eligible() {
        // Mimic the run() accounting: classify the outcome, then credit the
        // report the way the pull loop does.
        let outcome: Result<crate::materializer::MaterializeOutcome, String> =
            Ok(crate::materializer::MaterializeOutcome::Skipped(
                crate::materializer::SkipReason::LocalEditPreserved,
            ));
        let mut report = VerifyRepairReport {
            pulls_attempted: 1,
            ..Default::default()
        };
        match classify_pull_outcome(&outcome) {
            PullResultClass::Succeeded => report.pulls_succeeded += 1,
            PullResultClass::Deferred => report.pulls_deferred += 1,
            PullResultClass::Failed => report.pulls_failed += 1,
        }
        report.still_divergent = report.pulls_failed + report.pulls_deferred;
        assert_eq!(report.pulls_deferred, 1, "the refusal is a deferred pull");
        assert!(
            report.cycle_red(),
            "a preserved-local refusal must make the cycle RED"
        );
        assert!(
            !report.soak_eligible(),
            "a RED cycle must NOT be soak-eligible (AR-5)"
        );
    }

    /// T10 (R6 / F-A4.1): a symlink inside the vault scan path is SKIPPED but
    /// VISIBLE — counted in `report.symlinks_skipped` (and WARN-logged). FAILS
    /// on pre-fix code: the walker dropped symlinks at `!is_file() -> continue`
    /// with zero log and no counter (RC-A4).
    #[cfg(unix)]
    #[tokio::test]
    async fn t10_symlink_in_scan_path_is_counted_not_silently_dropped() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "notes/real.md", b"real body");
        // A symlink inside the vault (points at the real note).
        std::os::unix::fs::symlink(v.join("notes/real.md"), v.join("notes/link.md")).unwrap();

        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", test_config()).await;
        let mut report = VerifyRepairReport::default();
        let m = vr.build_local_manifest_with_report(&mut report).unwrap();

        let paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        assert!(paths.contains(&"notes/real.md"), "the real file is synced");
        assert!(
            !paths.contains(&"notes/link.md"),
            "the symlink itself is not synced"
        );
        assert_eq!(
            report.symlinks_skipped, 1,
            "the symlink must be COUNTED (was silently dropped pre-fix)"
        );
    }

    #[test]
    fn report_cycle_red_semantics() {
        let mut r = VerifyRepairReport::default();
        assert!(!r.cycle_red(), "empty pass is green");
        assert!(r.soak_eligible());

        r.pulls_attempted = 3;
        r.pulls_succeeded = 3;
        assert!(!r.cycle_red(), "all-succeeded is green");

        r.pulls_failed = 1;
        r.still_divergent = 1;
        assert!(r.cycle_red(), "any failure is RED");
        assert!(!r.soak_eligible(), "RED cycle is NOT soak-eligible");

        // Deferred-only (breaker) is still RED / not soak-eligible.
        let d = VerifyRepairReport {
            pulls_attempted: 1,
            pulls_deferred: 1,
            still_divergent: 1,
            ..Default::default()
        };
        assert!(d.cycle_red());
    }

    /// End-to-end regression for the live 00:58 false-green: a drift whose
    /// server-wins pull FAILS (the fetch decodes badly) must produce a RED cycle
    /// with failed=1 / still_divergent=1 and add_count=0 (NOT a clean summary),
    /// and the failed item must land in the durable retry ledger.
    ///
    /// RED ON OLD CODE: pre-fix `VerifyRepairReport` had no
    /// pulls_failed/still_divergent/cycle_red, `add_count` counted only
    /// successes, and there was no retry ledger - this test does not compile.
    #[tokio::test]
    async fn regression_ar003_failed_pull_is_red_not_false_green() {
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "notes/a.md", b"stale-local-bytes");

        let mut srv = Server::new_async().await;
        let _rec = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(
                r#"{"deltas":[{"path":"notes/a.md","state":"drift","server_hash":"deadbeef"}]}"#,
            )
            .create_async()
            .await;
        // fetch_note returns 200 JSON that is MISSING the required `body` field →
        // decode fails → the pull fails (mirrors the live decode defect class).
        let _note = srv
            .mock("GET", "/api/sync/note")
            .match_query(mockito::Matcher::UrlEncoded(
                "path".into(),
                "notes/a.md".into(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"path":"notes/a.md","frontmatter":{},"sha256":"deadbeef"}"#)
            .create_async()
            .await;

        let ws = TempDir::new().unwrap();
        let (vr, _journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let mat = crate::materializer::Materializer::new(
            vault.path().to_path_buf(),
            Some("shadow/".into()),
            crate::materializer::MaterializerMode::Live,
            ws.path().to_path_buf(),
            "sub-test".into(),
            crate::materializer::MaterializerConfig::default(),
        );
        let ledger_dir = TempDir::new().unwrap();
        let ledger = std::sync::Arc::new(crate::retry_ledger::RetryLedger::load(
            &crate::state_io::StateDir::for_test_scoped(
                ledger_dir.path(),
                crate::state_io::Scope::ConfigDir,
            ),
        ));
        let vr = vr
            .with_materializer(mat)
            .with_retry_ledger(std::sync::Arc::clone(&ledger));
        let report = vr.run().await.unwrap();

        assert_eq!(report.pulls_attempted, 1);
        assert_eq!(report.pulls_succeeded, 0);
        assert_eq!(report.pulls_failed, 1, "the bad-decode pull must be FAILED");
        assert_eq!(report.still_divergent, 1);
        assert_eq!(
            report.add_count, 0,
            "a failed pull must NOT inflate add_count"
        );
        assert!(report.cycle_red(), "a failed pull makes the cycle RED");
        assert!(!report.soak_eligible());
        assert!(!report.errors.is_empty());
        // Durable retry state recorded for the failed item.
        assert_eq!(ledger.len(), 1, "failed item must be in the retry ledger");
        assert_eq!(ledger.pending()[0].path, "notes/a.md");
        // Local bytes untouched (server winner never materialized).
        let on_disk = std::fs::read_to_string(vault.path().join("notes/a.md")).unwrap();
        assert_eq!(on_disk, "stale-local-bytes");
    }

    /// A drift with NO materializer wired must report the pull as DEFERRED and
    /// the cycle as RED (the pre-fix code counted it under add_count and looked
    /// green).
    #[tokio::test]
    async fn ar003_no_materializer_drift_is_deferred_and_red() {
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "notes/a.md", b"stale-local-bytes");
        let mut srv = Server::new_async().await;
        let _rec = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(
                r#"{"deltas":[{"path":"notes/a.md","state":"drift","server_hash":"deadbeef"}]}"#,
            )
            .create_async()
            .await;
        let (vr, _journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        // No materializer, no shadow → drift resolves to PULL but cannot execute.
        let report = vr.run().await.unwrap();
        assert_eq!(report.pulls_attempted, 1);
        assert_eq!(report.pulls_deferred, 1);
        assert_eq!(report.pulls_succeeded, 0);
        assert_eq!(report.add_count, 0);
        assert!(report.cycle_red(), "unexecuted pull → RED, not false green");
    }

    // ─── helper-fn micro-tests ───────────────────────────────────────────

    #[test]
    fn ext_allowed_matches_canvas() {
        let allowed = vec![".md".to_string(), ".canvas".to_string()];
        assert!(ext_allowed("foo.canvas", &allowed));
        assert!(ext_allowed("foo.MD", &allowed));
        assert!(!ext_allowed("foo.png", &allowed));
    }

    #[test]
    fn segment_match_helpers() {
        assert!(starts_with_or_contains_segment(
            ".obsidian/workspace.json",
            ".obsidian/"
        ));
        assert!(starts_with_or_contains_segment(
            "nested/.trash/old.md",
            ".trash/"
        ));
        assert!(!starts_with_or_contains_segment(
            "obsidiana/x.md",
            ".obsidian/"
        ));
    }

    // ─── B4: per-sync_root verify_repair tests ────────────────────────────

    /// B4 core: VerifyRepair walks only its own vault_root — paths in the
    /// manifest are relative to that root, not to any global container.
    ///
    /// Two roots (root_a, root_b) each contain different files. A
    /// VerifyRepair rooted at root_a must return ONLY root_a's entries;
    /// one rooted at root_b must return ONLY root_b's entries.
    #[tokio::test]
    async fn verify_repair_manifest_rooted_at_passed_sync_root() {
        let root_a = TempDir::new().unwrap();
        let root_b = TempDir::new().unwrap();

        write_file(root_a.path(), "a_note.md", b"content-a");
        write_file(root_b.path(), "b_note.md", b"content-b");

        let (vr_a, _ja, _jda) = make_vr(
            root_a.path().to_path_buf(),
            "http://127.0.0.1:1",
            test_config(),
        )
        .await;
        let (vr_b, _jb, _jdb) = make_vr(
            root_b.path().to_path_buf(),
            "http://127.0.0.1:1",
            test_config(),
        )
        .await;

        let manifest_a = vr_a.build_local_manifest().unwrap();
        let manifest_b = vr_b.build_local_manifest().unwrap();

        // root_a manifest must contain only a_note.md, no b_note.md.
        let paths_a: Vec<&str> = manifest_a.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(
            paths_a,
            vec!["a_note.md"],
            "root_a manifest wrong: {paths_a:?}"
        );

        // root_b manifest must contain only b_note.md, no a_note.md.
        let paths_b: Vec<&str> = manifest_b.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(
            paths_b,
            vec!["b_note.md"],
            "root_b manifest wrong: {paths_b:?}"
        );
    }

    /// B4: `roots_to_reconcile_pairs` returns one entry per sync_root with
    /// the correct subscriber ID priority:
    ///   1. Root's own subscriber_id when non-empty.
    ///   2. Fallback subscriber_id when root's field is empty.
    #[test]
    fn roots_to_reconcile_pairs_two_roots_correct_subscriber_ids() {
        use super::roots_to_reconcile_pairs;
        use crate::config::SyncRoot;

        let roots = vec![
            SyncRoot {
                path: PathBuf::from("/vault/MainFrame"),
                route: String::new(),
                subscriber_id: "sub-own".to_string(), // explicit
            },
            SyncRoot {
                path: PathBuf::from("/vault/Dev"),
                route: "dev".to_string(),
                subscriber_id: String::new(), // empty → use fallback
            },
        ];

        let pairs = roots_to_reconcile_pairs(&roots, "sub-fallback");
        assert_eq!(pairs.len(), 2, "must produce one pair per sync_root");

        // First root has its own subscriber_id.
        assert_eq!(pairs[0].0, PathBuf::from("/vault/MainFrame"));
        assert_eq!(
            pairs[0].1, "sub-own",
            "first root must use its own subscriber_id"
        );

        // Second root falls back.
        assert_eq!(pairs[1].0, PathBuf::from("/vault/Dev"));
        assert_eq!(
            pairs[1].1, "sub-fallback",
            "second root (empty subscriber_id) must use fallback"
        );
    }

    /// B4: `roots_to_reconcile_pairs` returns an empty Vec for an empty
    /// sync_roots list (no roots configured → no reconciliation pairs).
    #[test]
    fn roots_to_reconcile_pairs_empty_roots_returns_empty() {
        use super::roots_to_reconcile_pairs;
        let pairs = roots_to_reconcile_pairs(&[], "sub-fallback");
        assert!(pairs.is_empty());
    }

    /// B4: single legacy root with empty subscriber_id takes the fallback.
    #[test]
    fn roots_to_reconcile_pairs_single_legacy_root_uses_fallback() {
        use super::roots_to_reconcile_pairs;
        use crate::config::SyncRoot;

        let roots = vec![SyncRoot {
            path: PathBuf::from("/vaults/Mainframe"),
            route: String::new(),
            subscriber_id: String::new(), // back-compat: empty → fallback
        }];
        let pairs = roots_to_reconcile_pairs(&roots, "sub-legacy-123");
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].1, "sub-legacy-123");
    }

    // ---- TKT-a3e3ceb1: a chunk pseudo-path is never manifested / hashed / acted on ----

    #[tokio::test]
    async fn tkt_a3e3ceb1_manifest_excludes_chunk_pseudo_files() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "notes/Foo.md#chunk_3", b"residue from an old daemon");
        write_file(v, "notes/Foo.md", b"alpha");
        // Isolate the predicate: let the extension gate accept the chunk file
        // so ONLY the chunk policy can exclude it.
        let mut cfg = test_config();
        cfg.allowed_extensions.push("#chunk_3".into());
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", cfg).await;
        let m = vr.build_local_manifest().unwrap();
        let paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, vec!["notes/Foo.md"]);
    }

    #[tokio::test]
    async fn tkt_a3e3ceb1_server_advertised_chunk_delta_is_ignored_sibling_processed() {
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "notes/a.md", b"alpha-local");
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(
                r#"{"deltas":[{"path":"notes/a.md#chunk_1","state":"drift","server_hash":"cafe"},{"path":"notes/a.md","state":"drift","server_hash":"deadbeef"}]}"#,
            )
            .create_async()
            .await;
        let (vr, journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let sdir = TempDir::new().unwrap();
        let shadow = crate::sync_shadow::ShadowStore::load(
            &crate::state_io::StateDir::for_test_file(&sdir.path().join("shadow_hashes.json")),
        );
        shadow.record("notes/a.md", "deadbeef");
        // Shadow==server for the chunk path too, so WITHOUT the guard it would
        // resolve to a Push decision and surface as an error.
        shadow.record("notes/a.md#chunk_1", "cafe");
        let report = vr.with_shadow(shadow).run().await.unwrap();
        assert_eq!(report.modify_count, 1, "only the sibling is pushed");
        assert!(
            report.errors.is_empty(),
            "chunk delta must not even error: {:?}",
            report.errors
        );
        assert_eq!(journal.len(), 1);
    }

    // ---- TKT-dfbd1580, A-04: fail-closed filter -----------------------------

    /// A04-9.6, no silent widening on the reconcile walk: a configured list
    /// that would match everything (`""` is a suffix of every path) still
    /// manifests only text-lane paths; the rest count `nonmd_unrouted`.
    #[tokio::test]
    async fn a04_9_6_manifest_config_cannot_widen_past_the_text_lane() {
        let vault = TempDir::new().unwrap();
        let v = vault.path();
        write_file(v, "notes/a.md", b"alpha");
        write_file(v, "notes/b.canvas", b"{}");
        write_file(v, "notes/c.png", b"PNG");
        write_file(v, "notes/noext", b"x");
        let mut cfg = test_config();
        cfg.allowed_extensions = vec!["".into(), ".png".into(), ".md".into(), ".canvas".into()];
        let (vr, _j, _jd) = make_vr(v.to_path_buf(), "http://127.0.0.1:1", cfg).await;
        let mut report = VerifyRepairReport::default();
        let m = vr.build_local_manifest_with_report(&mut report).unwrap();
        let mut paths: Vec<&str> = m.iter().map(|e| e.path.as_str()).collect();
        paths.sort_unstable();
        assert_eq!(paths, vec!["notes/a.md", "notes/b.canvas"]);
        assert_eq!(report.nonmd_unrouted_count, 2);
        assert_eq!(report.extension_filtered_count, 2);
    }

    /// A04-7.2 negative test: a flag-off server answering
    /// `deleted-on-server`, `missing-on-server` and `drift` for a `.png`
    /// causes zero deletes, pushes or pulls and three counter increments.
    /// `Direction::DeleteLocal` is unreachable for a non-text-lane path.
    /// Mutation control: dropping the lane check makes `drift` pull and
    /// `deleted-on-server` soft-delete the local `.png`.
    #[tokio::test]
    async fn a04_7_2_note_vocabulary_answers_for_a_png_cause_no_action() {
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "notes/a.md", b"alpha");
        let png = write_file(vault.path(), "att/a.png", b"PNG-a");
        write_file(vault.path(), "att/b.png", b"PNG-b");
        write_file(vault.path(), "att/c.png", b"PNG-c");
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(
                r#"{"deltas":[{"path":"att/a.png","state":"deleted-on-server"},{"path":"att/b.png","state":"missing-on-server"},{"path":"att/c.png","state":"drift","server_hash":"cafe"},{"path":"notes/a.md","state":"match"}]}"#,
            )
            .create_async()
            .await;
        let (vr, journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let report = vr.run().await.unwrap();
        assert_eq!(journal.len(), 0, "no push queued");
        assert_eq!(report.modify_count, 0, "no push decided");
        assert_eq!(report.pulls_attempted, 0, "no pull decided");
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert!(png.exists(), "the local .png is untouched");
        let total: u64 = report.blob_note_vocab_answer.values().sum();
        assert_eq!(total, 3, "{:?}", report.blob_note_vocab_answer);
        for state in ["deleted-on-server", "missing-on-server", "drift"] {
            assert_eq!(
                report.blob_note_vocab_answer.get(state).copied(),
                Some(1),
                "{state}: {:?}",
                report.blob_note_vocab_answer
            );
        }
    }

    /// A04-7.1: an item carrying `lane` is never a note answer. A `lane:
    /// "blob"` item on a text path queues nothing (its `missing-on-server`
    /// would otherwise push); a well-formed blob answer for a `.png` is
    /// counted apart; a wrong-state or malformed `lane` counts as a
    /// vocabulary mismatch. The batch still decodes.
    #[tokio::test]
    async fn a04_7_1_items_with_a_lane_key_never_act_on_notes() {
        let vault = TempDir::new().unwrap();
        write_file(vault.path(), "notes/a.md", b"alpha");
        write_file(vault.path(), "notes/b.md", b"beta");
        let mut srv = Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(200)
            .with_body(
                r#"{"deltas":[{"path":"notes/a.md","state":"missing-on-server","lane":"blob"},{"path":"att/a.png","state":"drift","server_hash":"cafe","lane":"blob"},{"path":"att/b.png","state":"deleted-on-server","lane":"blob"},{"path":"att/c.png","state":"match","lane":7},{"path":"notes/b.md","state":"missing-on-server","lane":null}]}"#,
            )
            .create_async()
            .await;
        let (vr, journal, _jd) =
            make_vr(vault.path().to_path_buf(), &srv.url(), test_config()).await;
        let report = vr.run().await.unwrap();
        assert_eq!(
            journal.len(),
            1,
            "only notes/b.md (no lane) is a note answer"
        );
        assert_eq!(report.pulls_attempted, 0);
        assert_eq!(report.blob_answer_unrouted, 1, "att/a.png");
        assert_eq!(
            report.blob_note_vocab_answer.values().sum::<u64>(),
            3,
            "{:?}",
            report.blob_note_vocab_answer
        );
    }

    /// A04-7.2: the pure guard. A non-text-lane path never gets a direction
    /// other than Noop, for every state string; a text-lane path keeps the
    /// shipped table.
    #[test]
    fn a04_7_2_decide_direction_for_path_never_acts_on_non_text_lane() {
        for state in [
            "deleted-on-server",
            "missing-on-server",
            "drift",
            "match",
            "tombstoned_on_server",
            "missing_on_host",
            "anything",
        ] {
            assert_eq!(
                decide_direction_for_path("att/a.png", state, "l", Some("s"), Some("s")),
                None,
                "{state}"
            );
        }
        assert_eq!(
            decide_direction_for_path("n/a.md", "deleted-on-server", "l", None, None),
            Some(Direction::DeleteLocal)
        );
        assert_eq!(
            decide_direction_for_path("n/a.canvas", "missing-on-server", "l", None, None),
            Some(Direction::Push)
        );
    }

    /// TKT-dfbd1580 A04-7.2: the log dedup outlives one `VerifyRepair`
    /// (built per pass): every pass shares one process-wide set, whose
    /// once-per-path-per-day logic is `DropLogOnce` (tested in file_watcher).
    #[test]
    fn a04_7_2_vocab_answer_log_is_process_wide() {
        assert!(std::ptr::eq(vocab_answer_log(), vocab_answer_log()));
    }
}
