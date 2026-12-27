//! TKT-dfbd1580: the list-only ("observe") half of the blob lane (plan WP-3
//! item 6) and the fetch layer of the fail-closed filter (A04-9).
//!
//! [`Observer`] is one Optional task per subscriber. It polls the rollout
//! state; any doubt is `off` (A04-9.4). Only when the server puts this
//! publisher at `observe` or higher does it fetch the effective filter, and
//! only with a valid filter does it run a pass. A pass ([`run_pass`]) walks
//! the vault, classifies each path, hashes what a blob lane would carry, and
//! writes one manifest into the daemon's own state directory. It uploads
//! nothing and changes nothing in the vault, whatever the server says.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::Metadata;
use std::hash::{Hash, Hasher};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;

use crate::api_client::{ApiClient, RawReply};
use crate::blob_classify::{
    classify_on_disk, CompiledFilter, Decision, DropReason, FileKind, RuleClass,
};
use crate::blob_filter::{
    evaluate, is_text_lane, BlobFilterGate, Check, Evaluation, FilterCounters, HttpReply, Retry,
    IMPLEMENTED_GRAMMAR, MAX_REPRESENTATION_REFETCH,
};
use crate::blob_rollout::{
    clear_accept_request, parse_rollout, permits, read_accept_request, write_accept_request,
    EpochGate, EpochVerdict, Role, RolloutView, Verb,
};
use crate::ownership::{OwnershipSnapshot, RootSpec};
use crate::state_io::{self, Commit, NotCommitted, StateDir, StateFile};
use crate::supervise::{Host, Supervisor, TaskClass, TaskEnd, TaskSpec};
use crate::sync_health::{raise_state_event, StateHealthEvent};
use crate::tray_state::SharedTrayState;

/// Boot settles first; the note lane never waits for this module.
const INITIAL_DELAY: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_secs(120);
/// The server does not have the route (every server before WP-2).
const POLL_NO_ROUTE: Duration = Duration::from_secs(900);
/// While an operator may be waiting for `accept-epoch` to take effect.
const POLL_REGRESSED: Duration = Duration::from_secs(30);
const PASS_EVERY_SECS: i64 = 24 * 60 * 60;
const RETRY_AFTER_FAILURE: Duration = Duration::from_secs(60 * 60);

const ROLLOUT_ROUTE: &str = "/api/sync/rollout/state";

/// A04-10: the first bytes of an unfetched stub.
const STUB_MAGIC: &[u8] = b"NEXUS-UNFETCHED v1";
const CHUNK: usize = 1024 * 1024;
/// Pause after each [`CHUNK`] read and each [`WALK_BATCH`] entries.
const PACE: Duration = Duration::from_millis(20);
const WALK_BATCH: u64 = 256;
/// What opening a file counts as, so many small files are paced too.
const FILE_COST: usize = 64 * 1024;
/// Known hashes are appended after this many files or bytes, so an
/// interrupted pass loses at most one batch.
const CACHE_BATCH_ROWS: usize = 32;
const CACHE_BATCH_BYTES: u64 = 64 * 1024 * 1024;
/// A file modified this recently can change again inside one mtime tick.
const RACY_MTIME: Duration = Duration::from_secs(2);

// ---------------------------------------------------------------------------
// The manifest
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Count {
    pub count: u64,
    pub bytes: u64,
}

impl Count {
    fn add(&mut self, bytes: u64) {
        self.count += 1;
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

/// One path a blob lane would carry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileRow {
    pub root: String,
    pub path: String,
    pub sha256: String,
    pub size_bytes: u64,
}

/// A04-10.1: one entry of the standing not-carried list. The last two fields
/// need a live server ref, which this build never asks for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotCarried {
    pub path: String,
    pub size_bytes: u64,
    /// `over_cap` or `stub_magic_content`. (`grew_past_cap_live_ref` needs a
    /// live ref.)
    pub reason: String,
    pub since_seq: Option<u64>,
    pub live_ref_sha: Option<String>,
}

/// The result of one complete pass. Every regular file and special entry the
/// walk saw is in exactly one of: `carried`, `text_lane`, `held_by_note_lane`,
/// `chunk_pseudo`, `out_of_scope`, `rollout_off`, `per_rule`, `stub`,
/// `unstable`, `unreadable`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Manifest {
    pub generated_at: i64,
    /// Filter sha and publisher rows this pass ran under.
    pub basis: String,
    pub filter_version: u64,
    pub filter_sha: String,
    pub rollout_epoch: u64,

    pub carried: Count,
    pub text_lane: Count,
    /// Blob lane by A02-8.2 (case-sensitive split), but the shipped note gate
    /// still owns the path (`Foo.MD`).
    pub held_by_note_lane: Count,
    pub chunk_pseudo: Count,
    pub out_of_scope: Count,
    pub rollout_off: Count,
    pub stub: Count,
    /// Changed while it was hashed; the next pass takes it.
    pub unstable: Count,
    pub unreadable: Count,
    pub walk_errors: u64,
    /// The daemon's own runtime directory, never entered.
    pub skipped_runtime_dirs: u64,
    /// Sync roots with a named route: outside this lane.
    pub skipped_routed_roots: u64,

    /// Every Drop of `classify`, by rule (A02-8.5).
    pub per_rule: BTreeMap<String, Count>,
    /// Paths dropped by a credential / PHI rule. Counts only: no path, no
    /// pattern.
    pub credential_hits: u64,
    pub phi_hits: u64,
    /// The same rules run again over the carried list. Must be 0.
    pub carried_credential_hits: u64,
    pub carried_phi_hits: u64,

    pub hashed: u64,
    pub hashes_reused: u64,

    pub not_carried: Vec<NotCarried>,
    pub files: Vec<FileRow>,

    /// Against this host's previous manifest; empty when there was none.
    pub previous_generated_at: Option<i64>,
    pub new_since_previous: Vec<String>,
    pub changed_since_previous: Vec<String>,
    /// Need the server's refs, so a client alone cannot know them: `null`.
    pub new_on_hub: Option<Vec<String>>,
    pub divergent: Option<Vec<String>>,
}

/// Replace the manifest file.
pub fn store_manifest(sd: &StateDir, m: &Manifest) -> Result<(), String> {
    let bytes = serde_json::to_vec(m).map_err(|e| e.to_string())?;
    sd.replace_atomic(StateFile::BlobManifest, &bytes)
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// The last complete manifest; `None` when absent or unreadable (a new pass
/// then writes one).
pub fn load_manifest(sd: &StateDir) -> Option<Manifest> {
    let b = sd.read(StateFile::BlobManifest).ok()??;
    serde_json::from_slice(&b).ok()
}

// ---------------------------------------------------------------------------
// Known hashes
// ---------------------------------------------------------------------------

/// One line of the hash cache. A hash is reused only while size and mtime
/// are both unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CacheRow {
    root: String,
    path: String,
    size: u64,
    mtime_ns: i64,
    sha: String,
    stub: bool,
}

type CacheKey = (String, String);

/// Append already-terminated lines to the cache.
pub fn append_cache(sd: &StateDir, lines: &str) -> Result<Commit, NotCommitted> {
    sd.append(StateFile::BlobHashCache, lines.as_bytes())
}

/// The last row per path wins; a torn or foreign line is skipped (its file is
/// hashed again).
fn load_cache(sd: &StateDir) -> HashMap<CacheKey, CacheRow> {
    let bytes = match sd.read(StateFile::BlobHashCache) {
        Ok(b) => b.unwrap_or_default(),
        Err(e) => {
            tracing::warn!(error = %e, "blob_observe: hash cache unreadable; hashing again");
            Vec::new()
        }
    };
    bytes
        .split(|b| *b == b'\n')
        .filter_map(|l| serde_json::from_slice::<CacheRow>(l).ok())
        .map(|r| ((r.root.clone(), r.path.clone()), r))
        .collect()
}

fn cache_lines<'a>(rows: impl Iterator<Item = &'a CacheRow>) -> String {
    // The leading newline ends a line an earlier crash may have torn.
    let mut out = String::from("\n");
    for r in rows {
        if let Ok(l) = serde_json::to_string(r) {
            out.push_str(&l);
            out.push('\n');
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Drop log (A02-8.5: INFO once per path per day)
// ---------------------------------------------------------------------------

/// Paths already logged today, as 64-bit hashes. Lives as long as the process.
#[derive(Debug, Default)]
pub struct DropLog {
    day: i64,
    seen: HashSet<u64>,
}

impl DropLog {
    /// True the first time `path` is seen on `day`.
    fn first(&mut self, day: i64, path: &str) -> bool {
        if self.day != day {
            self.day = day;
            self.seen.clear();
        }
        let mut h = std::collections::hash_map::DefaultHasher::new();
        path.hash(&mut h);
        self.seen.insert(h.finish())
    }
}

fn log_drop(input: &PassInput, day: i64, path: &str, reason: &DropReason) {
    if !input
        .drops
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .first(day, path)
    {
        return;
    }
    let rule = reason.counter_key();
    // A link inside a PHI folder drops as `special`, before the PHI rule is
    // asked, so the rules are asked here whatever the reason was.
    if input.filter.hits(RuleClass::Credential, path) || input.filter.hits(RuleClass::Phi, path) {
        // The name itself can be the secret or name the patient.
        let id = hex::encode(&Sha256::digest(path.as_bytes())[..8]);
        tracing::info!(rule = %rule, path_id = %id, "blob_observe: not carried");
    } else {
        tracing::info!(rule = %rule, path = ?path, "blob_observe: not carried");
    }
}

// ---------------------------------------------------------------------------
// One pass
// ---------------------------------------------------------------------------

/// Why a pass wrote no manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PassEnd {
    /// The permission, the filter or the process went away. Hashes finished
    /// so far are kept.
    Cancelled,
    Failed(String),
}

/// Everything one pass runs under, fixed at its start.
pub struct PassInput {
    pub sd: Arc<StateDir>,
    pub roots: Vec<PathBuf>,
    pub skipped_routed_roots: u64,
    pub scope_roots: Vec<String>,
    pub scope_excludes: Vec<String>,
    pub view: RolloutView,
    pub filter: Arc<CompiledFilter>,
    pub filter_version: u64,
    pub filter_sha: String,
    pub basis: String,
    pub pace: Duration,
    pub drops: Arc<Mutex<DropLog>>,
    /// Called with the running count after each file that was really hashed.
    #[cfg(test)]
    pub after_hash: Option<Arc<dyn Fn(u64) + Send + Sync>>,
}

/// A file `classify` put into the blob lane.
struct Candidate {
    root: String,
    path: String,
    abs: PathBuf,
    meta: Metadata,
}

/// Walk, classify, hash, compare with the previous manifest, store.
pub fn run_pass(input: &PassInput, cancel: &AtomicBool) -> Result<Manifest, PassEnd> {
    let mut m = Manifest {
        generated_at: chrono::Utc::now().timestamp(),
        basis: input.basis.clone(),
        filter_version: input.filter_version,
        filter_sha: input.filter_sha.clone(),
        rollout_epoch: input.view.epoch,
        skipped_routed_roots: input.skipped_routed_roots,
        ..Manifest::default()
    };
    let mut todo = Vec::new();
    for root in &input.roots {
        walk_root(input, cancel, root, &mut m, &mut todo)?;
    }
    let live = hash_all(input, cancel, todo, &mut m)?;
    #[cfg(test)]
    crate::faults::point("blob_observe.before_store");

    if let Some(prev) = load_manifest(&input.sd) {
        let old: HashMap<(&str, &str), &str> = prev
            .files
            .iter()
            .map(|f| ((f.root.as_str(), f.path.as_str()), f.sha256.as_str()))
            .collect();
        for f in &m.files {
            match old.get(&(f.root.as_str(), f.path.as_str())) {
                None => m.new_since_previous.push(f.path.clone()),
                Some(sha) if *sha != f.sha256 => m.changed_since_previous.push(f.path.clone()),
                Some(_) => {}
            }
        }
        m.previous_generated_at = Some(prev.generated_at);
    }
    // The last look before the only visible effect.
    if cancel.load(Ordering::SeqCst) {
        return Err(PassEnd::Cancelled);
    }
    store_manifest(&input.sd, &m).map_err(PassEnd::Failed)?;
    // Drop cache rows of files that are gone. Losing this write only costs
    // space.
    if let Err(e) = input.sd.replace_atomic(
        StateFile::BlobHashCache,
        cache_lines(live.iter()).as_bytes(),
    ) {
        tracing::warn!(error = %e, "blob_observe: hash cache not compacted");
    }
    Ok(m)
}

/// `path` below `root` with forward slashes, exactly as it would be pushed;
/// `None` when a component is not UTF-8.
fn rel_path(root: &Path, abs: &Path) -> Option<String> {
    let rel = abs.strip_prefix(root).ok()?;
    let comps: Option<Vec<&str>> = rel.components().map(|c| c.as_os_str().to_str()).collect();
    Some(comps?.join("/"))
}

fn walk_root(
    input: &PassInput,
    cancel: &AtomicBool,
    root: &Path,
    m: &mut Manifest,
    todo: &mut Vec<Candidate>,
) -> Result<(), PassEnd> {
    // A root that is not there (unmounted disk) is a failed pass, never an
    // empty vault.
    let root = root
        .canonicalize()
        .map_err(|e| PassEnd::Failed(format!("sync root unavailable: {e}")))?;
    let root_label = root.to_string_lossy().into_owned();
    let day = m.generated_at.div_euclid(24 * 60 * 60);
    let mut seen = 0u64;
    let mut runtime_dirs = 0u64;
    let walk = walkdir::WalkDir::new(&root)
        .follow_links(false)
        .into_iter()
        .filter_entry(|e| {
            let own = e.depth() > 0
                && e.file_type().is_dir()
                && e.file_name() == state_io::layout::RUNTIME_DIR_NAME;
            runtime_dirs += u64::from(own);
            !own
        });
    for entry in walk {
        if cancel.load(Ordering::SeqCst) {
            return Err(PassEnd::Cancelled);
        }
        seen += 1;
        if seen.is_multiple_of(WALK_BATCH) {
            std::thread::sleep(input.pace);
        }
        let entry = match entry {
            Ok(e) => e,
            Err(e) if e.depth() == 0 => {
                return Err(PassEnd::Failed(format!("sync root unreadable: {e}")));
            }
            Err(_) => {
                m.walk_errors += 1;
                continue;
            }
        };
        if entry.file_type().is_dir() {
            continue;
        }
        // `lstat`: links are not followed.
        let Ok(meta) = entry.metadata() else {
            m.walk_errors += 1;
            continue;
        };
        let kind = if meta.file_type().is_file() {
            FileKind::Regular
        } else {
            FileKind::Other
        };
        let size = if kind == FileKind::Regular {
            meta.len()
        } else {
            0
        };
        let Some(path) = rel_path(&root, entry.path()) else {
            // No wire form exists for the name.
            let lossy = entry.path().to_string_lossy();
            count_drop(input, m, day, &lossy, size, &DropReason::Special);
            continue;
        };
        let state = input.view.resolve(Role::Publisher, &path);
        if !permits(Role::Publisher, state, Verb::Classify) {
            m.rollout_off.add(size);
            continue;
        }
        match classify_on_disk(&path, kind, size, Some(&input.filter)) {
            Decision::TextLane => m.text_lane.add(size),
            Decision::Drop(reason) => {
                if reason == DropReason::Size {
                    m.not_carried.push(not_carried(&path, size, "over_cap"));
                }
                count_drop(input, m, day, &path, size, &reason);
            }
            // A04-9.6: a path the note lane still owns is never listed here.
            Decision::BlobLane if is_text_lane(&path) => m.held_by_note_lane.add(size),
            Decision::BlobLane if crate::path_policy::is_chunk_pseudo_path(&path) => {
                m.chunk_pseudo.add(size);
            }
            // The route is empty, so the path is its own storage key.
            Decision::BlobLane
                if !crate::scope::path_in_scope(
                    &path,
                    &input.scope_roots,
                    &input.scope_excludes,
                ) =>
            {
                m.out_of_scope.add(size);
            }
            Decision::BlobLane => todo.push(Candidate {
                root: root_label.clone(),
                path,
                abs: entry.into_path(),
                meta,
            }),
        }
    }
    m.skipped_runtime_dirs += runtime_dirs;
    Ok(())
}

fn count_drop(
    input: &PassInput,
    m: &mut Manifest,
    day: i64,
    path: &str,
    size: u64,
    reason: &DropReason,
) {
    m.per_rule
        .entry(reason.counter_key())
        .or_default()
        .add(size);
    match reason.class() {
        Some(RuleClass::Credential) => m.credential_hits += 1,
        Some(RuleClass::Phi) => m.phi_hits += 1,
        _ => {}
    }
    log_drop(input, day, path, reason);
}

fn not_carried(path: &str, size: u64, reason: &str) -> NotCarried {
    NotCarried {
        path: path.to_string(),
        size_bytes: size,
        reason: reason.to_string(),
        since_seq: None,
        live_ref_sha: None,
    }
}

/// `mtime` in nanoseconds; `None` when it does not fit, and then the hash is
/// never reused.
fn mtime_ns(meta: &Metadata) -> Option<i64> {
    let d = meta.modified().ok()?.duration_since(UNIX_EPOCH).ok()?;
    i64::try_from(d.as_nanos()).ok()
}

/// The same file, unchanged, as far as the metadata can tell.
fn same_file(a: &Metadata, b: &Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if (a.dev(), a.ino()) != (b.dev(), b.ino()) {
            return false;
        }
    }
    b.file_type().is_file() && a.len() == b.len() && a.modified().ok() == b.modified().ok()
}

enum Hashed {
    Done { sha: String, stub: bool },
    Unstable,
    Unreadable,
}

/// Sleeps once per [`CHUNK`] of bytes read, across files.
struct Pacer {
    pace: Duration,
    read: usize,
}

impl Pacer {
    fn add(&mut self, n: usize) {
        self.read += n;
        if self.read >= CHUNK {
            self.read = 0;
            std::thread::sleep(self.pace);
        }
    }
}

fn hash_one(
    c: &Candidate,
    buf: &mut [u8],
    pacer: &mut Pacer,
    cancel: &AtomicBool,
) -> Result<Hashed, PassEnd> {
    pacer.add(FILE_COST);
    let Ok(mut file) = std::fs::File::open(&c.abs) else {
        return Ok(Hashed::Unreadable);
    };
    // The opened file must be the one the walk classified (a link or another
    // file may have taken the name since).
    match file.metadata() {
        Ok(now) if same_file(&c.meta, &now) => {}
        Ok(_) => return Ok(Hashed::Unstable),
        Err(_) => return Ok(Hashed::Unreadable),
    }
    let mut sha = Sha256::new();
    let mut head: Vec<u8> = Vec::with_capacity(STUB_MAGIC.len());
    let mut total = 0u64;
    loop {
        if cancel.load(Ordering::SeqCst) {
            return Err(PassEnd::Cancelled);
        }
        let n = match file.read(buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Ok(Hashed::Unreadable),
        };
        let want = STUB_MAGIC.len() - head.len();
        head.extend_from_slice(&buf[..n.min(want)]);
        sha.update(&buf[..n]);
        total += n as u64;
        // A file that grows without end must not hold the pass.
        if total > c.meta.len() {
            return Ok(Hashed::Unstable);
        }
        pacer.add(n);
    }
    match std::fs::symlink_metadata(&c.abs) {
        Ok(now) if total == c.meta.len() && same_file(&c.meta, &now) => Ok(Hashed::Done {
            sha: hex::encode(sha.finalize()),
            stub: head == STUB_MAGIC,
        }),
        _ => Ok(Hashed::Unstable),
    }
}

/// Hash (or reuse) every candidate and fill the manifest. Returns the cache
/// rows that are still live. New rows reach the disk in batches, also when
/// the pass is cancelled, so the next pass resumes.
fn hash_all(
    input: &PassInput,
    cancel: &AtomicBool,
    todo: Vec<Candidate>,
    m: &mut Manifest,
) -> Result<Vec<CacheRow>, PassEnd> {
    let mut known = load_cache(&input.sd);
    let mut live: Vec<CacheRow> = Vec::with_capacity(todo.len());
    let mut pending: Vec<CacheRow> = Vec::new();
    let mut pending_bytes = 0u64;
    let mut buf = vec![0u8; CHUNK];
    let mut pacer = Pacer {
        pace: input.pace,
        read: 0,
    };
    let flush = |rows: &mut Vec<CacheRow>| -> Result<(), PassEnd> {
        if rows.is_empty() {
            return Ok(());
        }
        // Either Commit will do: a cache row lost to a power cut costs one hash.
        let _ = append_cache(&input.sd, &cache_lines(rows.iter()))
            .map_err(|e| PassEnd::Failed(format!("hash cache: {e}")))?;
        rows.clear();
        Ok(())
    };
    let mut end = Ok(());
    for c in todo {
        if cancel.load(Ordering::SeqCst) {
            end = Err(PassEnd::Cancelled);
            break;
        }
        let size = c.meta.len();
        let mtime = mtime_ns(&c.meta);
        let cached = known
            .remove(&(c.root.clone(), c.path.clone()))
            .filter(|r| r.size == size && Some(r.mtime_ns) == mtime);
        let (sha, stub) = if let Some(r) = cached {
            m.hashes_reused += 1;
            let out = (r.sha.clone(), r.stub);
            live.push(r);
            out
        } else {
            let (sha, stub) = match hash_one(&c, &mut buf, &mut pacer, cancel) {
                Ok(Hashed::Done { sha, stub }) => (sha, stub),
                Ok(Hashed::Unstable) => {
                    m.unstable.add(size);
                    continue;
                }
                Ok(Hashed::Unreadable) => {
                    m.unreadable.add(size);
                    continue;
                }
                Err(e) => {
                    end = Err(e);
                    break;
                }
            };
            m.hashed += 1;
            let settled = c
                .meta
                .modified()
                .ok()
                .and_then(|t| SystemTime::now().duration_since(t).ok())
                .is_some_and(|age| age >= RACY_MTIME);
            if let (Some(mtime_ns), true) = (mtime, settled) {
                let row = CacheRow {
                    root: c.root.clone(),
                    path: c.path.clone(),
                    size,
                    mtime_ns,
                    sha: sha.clone(),
                    stub,
                };
                pending.push(row.clone());
                pending_bytes += size;
                live.push(row);
            }
            if pending.len() >= CACHE_BATCH_ROWS || pending_bytes >= CACHE_BATCH_BYTES {
                flush(&mut pending)?;
                pending_bytes = 0;
            }
            #[cfg(test)]
            {
                crate::faults::point("blob_observe.after_hash");
                if let Some(f) = &input.after_hash {
                    f(m.hashed);
                }
            }
            (sha, stub)
        };
        if stub {
            m.stub.add(size);
            m.not_carried
                .push(not_carried(&c.path, size, "stub_magic_content"));
            continue;
        }
        m.carried_credential_hits += u64::from(input.filter.hits(RuleClass::Credential, &c.path));
        m.carried_phi_hits += u64::from(input.filter.hits(RuleClass::Phi, &c.path));
        m.carried.add(size);
        m.files.push(FileRow {
            root: c.root,
            path: c.path,
            sha256: sha,
            size_bytes: size,
        });
    }
    flush(&mut pending)?;
    end.map(|()| live)
}

/// Lowest CPU priority for the calling thread. On Windows only the pacing
/// applies.
fn lower_thread_priority() {
    #[cfg(target_os = "linux")]
    // SAFETY: plain syscall wrapper, no pointers. On Linux `who` 0 is the
    // calling thread.
    let rc = unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 19) };
    #[cfg(target_os = "macos")]
    // SAFETY: as above; `PRIO_DARWIN_THREAD` with 0 is the calling thread, and
    // `PRIO_DARWIN_BG` also throttles its disk I/O.
    let rc = unsafe { libc::setpriority(libc::PRIO_DARWIN_THREAD, 0, libc::PRIO_DARWIN_BG) };
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if rc != 0 {
        tracing::warn!("blob_observe: thread priority not lowered; pacing still applies");
    }
}

// ---------------------------------------------------------------------------
// The status surface
// ---------------------------------------------------------------------------

/// What the observer of one subscriber last knew.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct BlobObserveStatus {
    /// The highest publisher state served, or `off`.
    pub state: String,
    /// Why `off`, or why no pass can run.
    pub reason: Option<String>,
    pub rollout_epoch: Option<u64>,
    pub filter_counters: FilterCounters,
    pub pass_running: bool,
    pub last_pass_at: Option<i64>,
    pub last_pass_error: Option<String>,
    pub carried: Count,
    pub per_rule: BTreeMap<String, Count>,
    pub credential_hits: u64,
    pub phi_hits: u64,
    pub not_carried: u64,
}

impl BlobObserveStatus {
    fn take_pass(&mut self, m: &Manifest) {
        self.last_pass_at = Some(m.generated_at);
        self.last_pass_error = None;
        self.carried = m.carried;
        self.per_rule = m.per_rule.clone();
        self.credential_hits = m.credential_hits;
        self.phi_hits = m.phi_hits;
        self.not_carried = m.not_carried.len() as u64;
    }
}

// ---------------------------------------------------------------------------
// The observer task
// ---------------------------------------------------------------------------

/// A pass on its own thread. Dropping it cancels the pass.
struct Running {
    basis: String,
    cancel: Arc<AtomicBool>,
    done: oneshot::Receiver<Result<Manifest, PassEnd>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::SeqCst);
    }
}

/// What an observer is built from.
pub struct ObserverParts {
    pub sub: String,
    /// The top-level subscriber: its filter state is the tray's.
    pub is_top: bool,
    pub api: ApiClient,
    pub sd: Arc<StateDir>,
    pub host: Arc<dyn Host>,
    pub tray: SharedTrayState,
    /// Roots with the empty route only.
    pub roots: Vec<PathBuf>,
    pub skipped_routed_roots: u64,
    pub scope_roots: Vec<String>,
    pub scope_excludes: Vec<String>,
}

pub struct Observer {
    p: ObserverParts,
    epoch: EpochGate,
    filter: BlobFilterGate,
    drops: Arc<Mutex<DropLog>>,
    running: Option<Running>,
    /// `(basis, generated_at)` of the manifest on disk. The outer `None` =
    /// not looked at yet.
    last: Option<Option<(String, i64)>>,
    retry_after: Option<Instant>,
    status: BlobObserveStatus,
    pace: Duration,
}

/// Why everything is `off`, and when to ask again.
struct Off {
    reason: String,
    wait: Duration,
}

impl Observer {
    pub fn new(p: ObserverParts) -> Self {
        let epoch = EpochGate::load(&p.sd);
        Self {
            p,
            epoch,
            filter: BlobFilterGate::new(),
            drops: Arc::default(),
            running: None,
            last: None,
            retry_after: None,
            status: BlobObserveStatus {
                state: "off".into(),
                reason: Some("not_asked_yet".into()),
                ..BlobObserveStatus::default()
            },
            pace: PACE,
        }
    }

    /// Poll for as long as the process lives.
    pub async fn run(mut self) -> TaskEnd {
        tokio::time::sleep(INITIAL_DELAY).await;
        loop {
            let wait = self.poll_once().await;
            let next = tokio::time::sleep(wait);
            tokio::pin!(next);
            loop {
                tokio::select! {
                    () = &mut next => break,
                    end = pass_end(&mut self.running) => self.finish(end),
                }
            }
        }
    }

    /// One full cycle: rollout state, permission, filter, and a pass if one
    /// is due. Returns the wait before the next cycle.
    async fn poll_once(&mut self) -> Duration {
        let wait = match self.refresh().await {
            Ok(view) => {
                self.start_pass_if_due(view).await;
                POLL
            }
            Err(off) => {
                // No permission or no filter: a running pass stops now.
                self.running = None;
                if self.status.reason.as_deref() != Some(off.reason.as_str()) {
                    tracing::info!(sub = %self.p.sub, reason = %off.reason, "blob_observe: idle");
                }
                self.status.reason = Some(off.reason);
                off.wait
            }
        };
        self.publish();
        wait
    }

    /// `Ok` only with a permitting rollout state AND a valid filter.
    async fn refresh(&mut self) -> Result<RolloutView, Off> {
        let view = self.read_rollout().await?;
        self.fetch_filter(view).await
    }

    /// A04-9.4: anything but one clean answer with a current epoch is `off`.
    async fn read_rollout(&mut self) -> Result<RolloutView, Off> {
        let off = |reason: String, wait| Off { reason, wait };
        self.status.state = "off".into();
        let r = match self.p.api.get_raw(ROLLOUT_ROUTE).await {
            Ok(r) => r,
            Err(_) => return Err(off("rollout_state: no answer".into(), POLL)),
        };
        let view = parse_rollout(r.status, &r.body, &self.p.sub).map_err(|e| {
            let wait = if r.status == 404 { POLL_NO_ROUTE } else { POLL };
            off(format!("rollout_state: {e}"), wait)
        })?;
        self.status.rollout_epoch = Some(view.epoch);

        let request = read_accept_request(&self.p.sd);
        let mut verdict = self.epoch.observe(view.epoch);
        if let Some(n) = request {
            let accepted = self.epoch.accept(n, view.epoch);
            if accepted {
                verdict = EpochVerdict::Current;
            }
            tracing::warn!(
                sub = %self.p.sub,
                requested = n,
                served = view.epoch,
                accepted,
                "rollout: accept-epoch request handled"
            );
            clear_accept_request(&self.p.sd);
        }
        match verdict {
            EpochVerdict::Current => {}
            EpochVerdict::NotPersisted => {
                return Err(off("rollout_epoch_not_persisted".into(), POLL));
            }
            EpochVerdict::Regressed { last_seen, page } => {
                if page {
                    self.page_epoch(last_seen, view.epoch);
                }
                return Err(off("rollout_epoch_regressed".into(), POLL_REGRESSED));
            }
        }
        let state = view.highest(Role::Publisher);
        self.status.state = state.label().into();
        if !permits(Role::Publisher, state, Verb::Classify) {
            return Err(off("rollout_state: publisher is off".into(), POLL));
        }
        Ok(view)
    }

    /// A04-9.1 and 9.1a: fetch both representations and evaluate them,
    /// refetching through a version race at most
    /// [`MAX_REPRESENTATION_REFETCH`] times.
    async fn fetch_filter(&mut self, mut view: RolloutView) -> Result<RolloutView, Off> {
        let base = format!("/api/sync/subscribers/{}/effective-filter", self.p.sub);
        let mut eval = Evaluation::FailedClosed(Check::VersionUnsettled);
        for attempt in 0..=MAX_REPRESENTATION_REFETCH {
            // No reply is status 0, which is not 200.
            let meta = self.p.api.get_raw(&base).await.unwrap_or_default();
            let resolved = self
                .p
                .api
                .get_raw(&format!("{base}/resolved"))
                .await
                .unwrap_or_default();
            eval = evaluate_replies(&meta, &resolved, view.policy_version);
            match &eval {
                Evaluation::Retry(r) => {
                    if *r == Retry::RereadRolloutState {
                        view = self.read_rollout().await?;
                    }
                    eval = Evaluation::FailedClosed(Check::VersionUnsettled);
                }
                Evaluation::FailedClosed(c)
                    if c.may_be_version_race() && attempt < MAX_REPRESENTATION_REFETCH => {}
                _ => break,
            }
        }
        let failed = match &eval {
            Evaluation::FailedClosed(c) => Some(*c),
            _ => None,
        };
        self.filter.apply(eval);
        self.status.filter_counters = self.filter.counters().clone();
        let Some(check) = failed else {
            self.epoch.filter_recovered();
            return Ok(view);
        };
        if check != Check::VersionUnsettled && self.epoch.should_page_filter() {
            self.page_filter(check);
        }
        Err(Off {
            reason: format!("filter_failed_closed: {}", check.label()),
            wait: POLL,
        })
    }

    /// A04-9.4: once per regression, both values, and the one action.
    fn page_epoch(&self, last_seen: u64, served: u64) {
        raise_state_event(StateHealthEvent::RolloutEpochRegressed {
            sub: self.p.sub.clone(),
            last_seen,
            served,
        });
        self.p.host.notify(
            "Nexus Sync: file rollout is held (epoch went back)",
            &format!(
                "rollout_epoch_regressed for {}: last seen {last_seen}, server now says {served}. \
                 Files other than notes are off; notes keep syncing. If the server was restored on \
                 purpose, run: vault-sync-daemon rollout accept-epoch {served}",
                self.p.sub
            ),
        );
    }

    /// A04-9.2: once per episode.
    fn page_filter(&self, check: Check) {
        raise_state_event(StateHealthEvent::BlobFilterFailedClosed {
            sub: self.p.sub.clone(),
            check: check.label().to_string(),
        });
        self.p.host.notify(
            "Nexus Sync: no valid file filter",
            &format!(
                "The effective filter for {} failed the check {:?}. Files other than notes are \
                 off; notes keep syncing. It lifts by itself when the server serves a valid filter.",
                self.p.sub,
                check.label()
            ),
        );
    }

    async fn start_pass_if_due(&mut self, view: RolloutView) {
        self.status.reason = None;
        let Some(f) = self.filter.valid_filter() else {
            return;
        };
        let (version, sha) = (f.version, f.sha.clone());
        let compiled = match CompiledFilter::compile(&f.rules) {
            Ok(c) => Arc::new(c),
            // `evaluate` compiled the same rules already.
            Err(e) => {
                self.status.last_pass_error = Some(e);
                return;
            }
        };
        let basis = basis_of(&sha, &view);
        if let Some(r) = &self.running {
            if r.basis == basis {
                return;
            }
            // The rules changed under the pass: stop it. Its hashes are kept.
            self.running = None;
        }
        let last = match &self.last {
            Some(l) => l.clone(),
            None => {
                let sd = Arc::clone(&self.p.sd);
                let m = tokio::task::spawn_blocking(move || load_manifest(&sd))
                    .await
                    .unwrap_or_default();
                if let Some(m) = &m {
                    self.status.take_pass(m);
                }
                let l = m.map(|m| (m.basis, m.generated_at));
                self.last = Some(l.clone());
                l
            }
        };
        let now = chrono::Utc::now().timestamp();
        let fresh =
            last.is_some_and(|(b, at)| b == basis && (0..PASS_EVERY_SECS).contains(&(now - at)));
        let backing_off = self.retry_after.is_some_and(|t| Instant::now() < t);
        if fresh || backing_off {
            return;
        }
        let input = PassInput {
            sd: Arc::clone(&self.p.sd),
            roots: self.p.roots.clone(),
            skipped_routed_roots: self.p.skipped_routed_roots,
            scope_roots: self.p.scope_roots.clone(),
            scope_excludes: self.p.scope_excludes.clone(),
            view,
            filter: compiled,
            filter_version: version,
            filter_sha: sha,
            basis: basis.clone(),
            pace: self.pace,
            drops: Arc::clone(&self.drops),
            #[cfg(test)]
            after_hash: None,
        };
        let cancel = Arc::new(AtomicBool::new(false));
        let (tx, done) = oneshot::channel();
        let flag = Arc::clone(&cancel);
        let spawned = std::thread::Builder::new()
            .name("blob-observe".into())
            .spawn(move || {
                lower_thread_priority();
                let end = run_pass(&input, &flag).map(|mut m| {
                    // It is on disk; do not carry the list around.
                    m.files = Vec::new();
                    m
                });
                let _ = tx.send(end);
            });
        match spawned {
            Ok(_) => {
                tracing::info!(sub = %self.p.sub, "blob_observe: list-only pass started");
                self.running = Some(Running {
                    basis,
                    cancel,
                    done,
                });
            }
            Err(e) => self.finish(Err(PassEnd::Failed(format!("thread: {e}")))),
        }
    }

    fn finish(&mut self, end: Result<Manifest, PassEnd>) {
        self.running = None;
        match end {
            Ok(m) => {
                self.retry_after = None;
                self.last = Some(Some((m.basis.clone(), m.generated_at)));
                self.status.take_pass(&m);
                tracing::info!(
                    sub = %self.p.sub,
                    carried = m.carried.count,
                    carried_bytes = m.carried.bytes,
                    credential_hits = m.credential_hits,
                    phi_hits = m.phi_hits,
                    not_carried = m.not_carried.len(),
                    hashed = m.hashed,
                    hashes_reused = m.hashes_reused,
                    "blob_observe: list-only pass done; nothing was uploaded"
                );
                if m.carried_credential_hits + m.carried_phi_hits > 0 {
                    tracing::error!(
                        credential = m.carried_credential_hits,
                        phi = m.carried_phi_hits,
                        "blob_observe: the carried list matches a credential or PHI rule"
                    );
                }
            }
            Err(PassEnd::Cancelled) => {}
            Err(PassEnd::Failed(e)) => {
                tracing::warn!(sub = %self.p.sub, error = %e, "blob_observe: pass failed");
                self.status.last_pass_error = Some(e);
                self.retry_after = Some(Instant::now() + RETRY_AFTER_FAILURE);
            }
        }
        self.publish();
    }

    fn publish(&mut self) {
        self.status.pass_running = self.running.is_some();
        if let Ok(mut t) = self.p.tray.write() {
            if self.p.is_top {
                t.sync_blob_filter_status(&self.filter);
            }
            t.blob_observe
                .insert(self.p.sub.clone(), self.status.clone());
        }
    }
}

/// The end of the running pass; never resolves when none runs.
async fn pass_end(running: &mut Option<Running>) -> Result<Manifest, PassEnd> {
    match running {
        Some(r) => (&mut r.done)
            .await
            // The sender is dropped unsent only by a panic in the pass.
            .unwrap_or_else(|_| Err(PassEnd::Failed("the pass thread died".into()))),
        None => std::future::pending().await,
    }
}

/// What a manifest was made under: a change of either part makes it stale.
fn basis_of(filter_sha: &str, view: &RolloutView) -> String {
    let mut rows: Vec<String> = view
        .rows
        .iter()
        .filter(|r| r.role == Role::Publisher)
        .map(|r| {
            let on = permits(Role::Publisher, r.state, Verb::Classify);
            format!("{:?}={on}", r.path_root)
        })
        .collect();
    rows.sort_unstable();
    rows.dedup();
    format!("{filter_sha}:{}", rows.join(","))
}

fn header_refs(r: &RawReply) -> Vec<(&str, &str)> {
    r.headers
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect()
}

fn evaluate_replies(meta: &RawReply, resolved: &RawReply, newest: Option<u64>) -> Evaluation {
    let (mh, rh) = (header_refs(meta), header_refs(resolved));
    evaluate(
        &HttpReply {
            status: meta.status,
            headers: &mh,
            body: &meta.body,
        },
        &HttpReply {
            status: resolved.status,
            headers: &rh,
            body: &resolved.body,
        },
        newest,
        IMPLEMENTED_GRAMMAR,
    )
}

// ---------------------------------------------------------------------------
// Wiring
// ---------------------------------------------------------------------------

/// What `run_boot` hands over.
pub struct ObserveBoot<'a> {
    pub sup: &'a Arc<Supervisor>,
    pub nexus_url: &'a str,
    pub top_sub: &'a str,
    pub roots: &'a [RootSpec],
    pub scope_roots: &'a [String],
    pub scope_excludes: &'a [String],
    pub tray: &'a SharedTrayState,
}

/// Per subscriber: its empty-route roots and the number of its other roots.
/// Subscribers without an empty-route root are left out.
fn observed_subs(roots: &[RootSpec]) -> BTreeMap<String, (Vec<PathBuf>, u64)> {
    let mut out: BTreeMap<String, (Vec<PathBuf>, u64)> = BTreeMap::new();
    for r in roots {
        let e = out.entry(r.eff_sub.clone()).or_default();
        if r.route.is_empty() {
            e.0.push(r.path.clone());
        } else {
            e.1 += 1;
        }
    }
    out.retain(|_, (paths, _)| !paths.is_empty());
    out
}

/// Start one observer per subscriber. A failure here never touches the note
/// lane.
pub fn spawn_observers(b: &ObserveBoot<'_>) {
    for (sub, (roots, skipped_routed_roots)) in observed_subs(b.roots) {
        let api = match crate::token_store::load(&sub) {
            Ok(Some(t)) => ApiClient::new(b.nexus_url, &t).map_err(|e| e.to_string()),
            Ok(None) => Err("no token".to_string()),
            Err(e) => Err(e.to_string()),
        };
        let sd = state_io::registry().get(&sub).map_err(|e| e.to_string());
        let (api, sd) = match (api, sd) {
            (Ok(api), Ok(sd)) => (api, sd),
            (Err(e), _) | (_, Err(e)) => {
                tracing::warn!(sub = %sub, "blob_observe: not started: {e}");
                continue;
            }
        };
        let observer = Observer::new(ObserverParts {
            is_top: sub == b.top_sub,
            api,
            sd,
            host: Arc::clone(b.sup.host()),
            tray: b.tray.clone(),
            roots,
            skipped_routed_roots,
            scope_roots: b.scope_roots.to_vec(),
            scope_excludes: b.scope_excludes.to_vec(),
            sub: sub.clone(),
        });
        b.sup.supervise(
            TaskSpec::new(format!("blob_observe:{sub}"), TaskClass::Optional),
            observer.run(),
        );
    }
}

/// `rollout accept-epoch <n>` (A04-9.4). Checks that every server answer
/// names `n` as the current epoch BEFORE it leaves any request; the running
/// daemon checks again and applies it, without a restart.
pub async fn accept_epoch_cli(n: u64) -> Result<String, String> {
    let cfg_path = crate::config::default_config_path();
    let bytes = std::fs::read(&cfg_path).map_err(|e| format!("cannot read the config: {e}"))?;
    let snap = OwnershipSnapshot::from_bytes(&cfg_path, &bytes).map_err(|e| e.to_string())?;
    let subs: Vec<String> = observed_subs(snap.roots()).into_keys().collect();
    if subs.is_empty() {
        return Err("no sync root with an empty route: nothing to accept".into());
    }
    for sub in &subs {
        let token = crate::token_store::load(sub)
            .map_err(|e| format!("cannot load the stored token: {e}"))?
            .ok_or("no stored token for this subscriber")?;
        let api = ApiClient::new(&snap.cfg().nexus_url, &token).map_err(|e| e.to_string())?;
        check_served_epoch(&api, sub, n).await?;
    }
    let config_dir = cfg_path.parent().unwrap_or(Path::new("."));
    let reg = state_io::bootstrap(
        &crate::commands::resolve_workspace_root(),
        &subs,
        config_dir,
    )
    .map_err(|e| e.to_string())?;
    for sub in &subs {
        let sd = reg.get(sub).map_err(|e| e.to_string())?;
        write_accept_request(&sd, n).map_err(|e| e.to_string())?;
    }
    Ok(format!(
        "accept-epoch {n} requested for {}; the running daemon applies it at its next check",
        subs.join(", ")
    ))
}

async fn check_served_epoch(api: &ApiClient, sub: &str, n: u64) -> Result<(), String> {
    let r = api
        .get_raw(ROLLOUT_ROUTE)
        .await
        .map_err(|e| e.to_string())?;
    let served = parse_rollout(r.status, &r.body, sub)?.epoch;
    if served != n {
        return Err(format!(
            "the server's current rollout epoch for {sub} is {served}, not {n}; nothing was changed"
        ));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::blob_classify::{fixtures, MAX_BLOB_BYTES};
    use crate::blob_rollout::{RolloutRow, RolloutState};
    use crate::cs3_tests::RecordingHost;
    use crate::tray_state::TrayState;
    use mockito::{Mock, Server, ServerGuard};
    use tempfile::TempDir;

    // ---- fixtures -----------------------------------------------------------

    fn put(root: &Path, rel: &str, body: &[u8]) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, body).unwrap();
        age(&p, 100);
    }

    /// Set the mtime `secs` into the past.
    fn age(p: &Path, secs: u64) {
        let f = std::fs::OpenOptions::new().write(true).open(p).unwrap();
        f.set_modified(SystemTime::now() - Duration::from_secs(secs))
            .unwrap();
    }

    fn view(rows: &[(&str, RolloutState)]) -> RolloutView {
        RolloutView {
            epoch: 1,
            policy_version: Some(1),
            rows: rows
                .iter()
                .map(|(root, state)| RolloutRow {
                    role: Role::Publisher,
                    path_root: root.to_string(),
                    state: *state,
                })
                .collect(),
        }
    }

    fn input(sd: &Arc<StateDir>, root: &Path) -> PassInput {
        PassInput {
            sd: Arc::clone(sd),
            roots: vec![root.to_path_buf()],
            skipped_routed_roots: 0,
            scope_roots: vec![],
            scope_excludes: vec![],
            view: view(&[("", RolloutState::Observe)]),
            filter: Arc::new(fixtures::compile(&fixtures::rules()).unwrap()),
            filter_version: 1,
            filter_sha: "f".repeat(64),
            basis: "b".into(),
            pace: Duration::ZERO,
            drops: Arc::default(),
            after_hash: None,
        }
    }

    fn pass(i: &PassInput) -> Result<Manifest, PassEnd> {
        run_pass(i, &AtomicBool::new(false))
    }

    /// Every entry below `root` with its size and mtime.
    fn tree(root: &Path) -> Vec<(PathBuf, u64, Option<SystemTime>)> {
        let mut v: Vec<_> = walkdir::WalkDir::new(root)
            .into_iter()
            .map(|e| {
                let e = e.unwrap();
                let m = e.metadata().unwrap();
                (e.path().to_path_buf(), m.len(), m.modified().ok())
            })
            .collect();
        v.sort();
        v
    }

    struct Dirs {
        vault: TempDir,
        _state: TempDir,
        sd: Arc<StateDir>,
    }

    fn dirs() -> Dirs {
        let state = TempDir::new().unwrap();
        Dirs {
            vault: TempDir::new().unwrap(),
            sd: StateDir::for_test(state.path()),
            _state: state,
        }
    }

    fn sha_hex(b: &[u8]) -> String {
        hex::encode(Sha256::digest(b))
    }

    fn paths(m: &Manifest) -> Vec<&str> {
        let mut v: Vec<&str> = m.files.iter().map(|f| f.path.as_str()).collect();
        v.sort_unstable();
        v
    }

    // ---- the pass -----------------------------------------------------------

    /// WP-3 item 6: every entry is counted once, the lists are right, no
    /// credential or PHI name is in the manifest, and the vault is untouched.
    #[test]
    fn wp3_6_a_pass_accounts_for_every_file_and_changes_nothing() {
        let d = dirs();
        let v = d.vault.path();
        put(v, "n/a.md", b"note");
        put(v, "n/b.canvas", b"{}");
        put(v, "n/Old.MD", b"upper");
        put(v, "img/p.png", b"png");
        put(v, "t/run.py", b"print()");
        put(v, "cfg/.env", b"KEY=1");
        put(v, "x/Operation Kiah/scan.png", b"scan");
        put(v, "x/node_modules/i.js", b"js");
        put(v, "t/setup.exe", b"MZ");
        put(v, "surface/tool.py", b"p");
        put(v, "img/q.png#chunk_3", b"chunk");
        put(v, "img/s.png", b"NEXUS-UNFETCHED v1\nsha256=0\n");
        put(v, "big/over.mp4", b"");
        std::fs::OpenOptions::new()
            .write(true)
            .open(v.join("big/over.mp4"))
            .unwrap()
            .set_len(MAX_BLOB_BYTES + 1)
            .unwrap();
        put(
            v,
            &format!("{}/s/x.bin", state_io::layout::RUNTIME_DIR_NAME),
            b"own",
        );
        let before = tree(v);

        let m = pass(&input(&d.sd, v)).unwrap();

        assert_eq!(tree(v), before, "the vault is read-only for a pass");
        assert_eq!(paths(&m), ["img/p.png", "t/run.py"]);
        assert_eq!(
            m.carried,
            Count {
                count: 2,
                bytes: 10
            }
        );
        assert_eq!(m.text_lane, Count { count: 2, bytes: 6 });
        assert_eq!(m.held_by_note_lane.count, 1);
        assert_eq!(m.chunk_pseudo.count, 1);
        assert_eq!(m.stub.count, 1);
        assert_eq!(m.skipped_runtime_dirs, 1);
        assert_eq!((m.credential_hits, m.phi_hits), (1, 1));
        assert_eq!((m.carried_credential_hits, m.carried_phi_hits), (0, 0));
        assert_eq!(m.per_rule["credential"], Count { count: 1, bytes: 5 });
        assert_eq!(m.per_rule["phi"].count, 1);
        assert_eq!(m.per_rule["junk:node_modules"].count, 1);
        assert_eq!(m.per_rule["exec-deny:*.exe"].count, 1);
        assert_eq!(m.per_rule["protected-pending:surface/**"].count, 1);
        assert_eq!(m.per_rule["size"].count, 1);
        let dropped: u64 = m.per_rule.values().map(|c| c.count).sum();
        // 13 files outside the runtime directory; none is silently missing.
        assert_eq!(dropped + 2 + 2 + 1 + 1 + 1, 13);

        let mut nc: Vec<(&str, &str)> = m
            .not_carried
            .iter()
            .map(|n| (n.path.as_str(), n.reason.as_str()))
            .collect();
        nc.sort_unstable();
        assert_eq!(
            nc,
            [
                ("big/over.mp4", "over_cap"),
                ("img/s.png", "stub_magic_content")
            ]
        );
        let png = m.files.iter().find(|f| f.path == "img/p.png").unwrap();
        assert_eq!(png.sha256, sha_hex(b"png"));

        assert_eq!(load_manifest(&d.sd).unwrap(), m);
        let raw = d.sd.read(StateFile::BlobManifest).unwrap().unwrap();
        let raw = String::from_utf8(raw).unwrap();
        for secret in ["Kiah", ".env", "scan.png"] {
            assert!(!raw.contains(secret), "{secret} leaked into the manifest");
        }
        assert!(raw.contains(r#""new_on_hub":null"#) && raw.contains(r#""divergent":null"#));
    }

    #[cfg(unix)]
    #[test]
    fn a02_8_2_links_are_special_and_never_followed() {
        let d = dirs();
        let outside = TempDir::new().unwrap();
        put(outside.path(), "secret.png", b"outside");
        put(d.vault.path(), "a.png", b"a");
        let link = |target: PathBuf, name: &str| {
            std::os::unix::fs::symlink(target, d.vault.path().join(name)).unwrap();
        };
        link(outside.path().join("secret.png"), "l.png");
        link(outside.path().to_path_buf(), "dir");
        link(outside.path().join("secret.png"), "l.md");
        let m = pass(&input(&d.sd, d.vault.path())).unwrap();
        assert_eq!(paths(&m), ["a.png"]);
        assert_eq!(m.per_rule["special"].count, 3);
        assert_eq!(m.text_lane.count, 0);
    }

    /// Per-path permission and the server scope both narrow the list.
    #[test]
    fn a02_1_19_paths_without_the_classify_verb_are_not_listed() {
        let d = dirs();
        let v = d.vault.path();
        for p in ["in/a.png", "off/b.png", "ex/c.png"] {
            put(v, p, b"x");
        }
        let mut i = input(&d.sd, v);
        i.view = view(&[("", RolloutState::Observe), ("off/", RolloutState::Off)]);
        i.scope_excludes = vec!["ex/".into()];
        let m = pass(&i).unwrap();
        assert_eq!(paths(&m), ["in/a.png"]);
        assert_eq!((m.rollout_off.count, m.out_of_scope.count), (1, 1));
    }

    /// An unmounted root is a failed pass: the old manifest stays.
    #[test]
    fn a_missing_root_is_a_failure_not_an_empty_vault() {
        let d = dirs();
        put(d.vault.path(), "a.png", b"a");
        let first = pass(&input(&d.sd, d.vault.path())).unwrap();
        let end = pass(&input(&d.sd, &d.vault.path().join("gone")));
        assert!(matches!(end, Err(PassEnd::Failed(_))), "{end:?}");
        assert_eq!(load_manifest(&d.sd).unwrap(), first);
    }

    // ---- hashes: reuse, resume, interrupt -----------------------------------

    #[test]
    fn known_hashes_are_reused_until_size_or_mtime_changes() {
        let d = dirs();
        let v = d.vault.path();
        put(v, "a.png", b"aaa");
        put(v, "b.png", b"bbb");
        let i = input(&d.sd, v);
        let m = pass(&i).unwrap();
        assert_eq!((m.hashed, m.hashes_reused), (2, 0));
        assert_eq!(m.previous_generated_at, None);
        assert!(m.new_since_previous.is_empty());

        let m = pass(&i).unwrap();
        assert_eq!((m.hashed, m.hashes_reused), (0, 2));
        assert!(m.previous_generated_at.is_some());

        // Same size, new mtime; and one new file.
        std::fs::write(v.join("a.png"), b"AAA").unwrap();
        age(&v.join("a.png"), 50);
        put(v, "c.png", b"c");
        let m = pass(&i).unwrap();
        assert_eq!((m.hashed, m.hashes_reused), (2, 1));
        assert_eq!(m.changed_since_previous, ["a.png"]);
        assert_eq!(m.new_since_previous, ["c.png"]);
        let a = m.files.iter().find(|f| f.path == "a.png").unwrap();
        assert_eq!(a.sha256, sha_hex(b"AAA"));
    }

    /// A file written a moment ago can change again without a new mtime.
    #[test]
    fn a_fresh_mtime_is_hashed_but_not_remembered() {
        let d = dirs();
        put(d.vault.path(), "a.png", b"a");
        age(&d.vault.path().join("a.png"), 0);
        let i = input(&d.sd, d.vault.path());
        assert_eq!(pass(&i).unwrap().hashed, 1);
        assert!(load_cache(&d.sd).is_empty());
    }

    /// Interrupted after two of five files: no manifest, and the next pass
    /// hashes only the other three. Mutation control: without the flush on
    /// cancel the second pass hashes five.
    #[test]
    fn an_interrupted_pass_writes_no_manifest_and_resumes() {
        let d = dirs();
        for n in 0..5 {
            put(d.vault.path(), &format!("{n}.png"), b"x");
        }
        let cancel = Arc::new(AtomicBool::new(false));
        let mut i = input(&d.sd, d.vault.path());
        let c = Arc::clone(&cancel);
        i.after_hash = Some(Arc::new(move |n| {
            if n == 2 {
                c.store(true, Ordering::SeqCst);
            }
        }));
        assert_eq!(run_pass(&i, &cancel), Err(PassEnd::Cancelled));
        assert!(load_manifest(&d.sd).is_none());
        i.after_hash = None;
        let m = pass(&i).unwrap();
        assert_eq!((m.hashed, m.hashes_reused), (3, 2));
        assert_eq!(m.carried.count, 5);
    }

    /// A file that changes between the walk and the hash is counted, not
    /// listed with a wrong hash.
    #[test]
    fn a_file_that_changes_under_the_pass_is_unstable() {
        let d = dirs();
        let v = d.vault.path().to_path_buf();
        put(&v, "a.png", b"a");
        put(&v, "b.png", b"b");
        let mut i = input(&d.sd, &v);
        i.after_hash = Some(Arc::new(move |n| {
            if n == 1 {
                // Whichever comes second has another size now.
                std::fs::write(v.join("a.png"), b"longer").unwrap();
                std::fs::write(v.join("b.png"), b"longer").unwrap();
            }
        }));
        let m = pass(&i).unwrap();
        assert_eq!((m.carried.count, m.unstable.count), (1, 1));
    }

    #[test]
    fn a_torn_cache_line_costs_one_hash_and_nothing_else() {
        let d = dirs();
        put(d.vault.path(), "a.png", b"a");
        let i = input(&d.sd, d.vault.path());
        pass(&i).unwrap();
        let _ = append_cache(&d.sd, r#"{"root":"/x","pa"#).unwrap();
        put(d.vault.path(), "b.png", b"b");
        let cancel = AtomicBool::new(false);
        let m = run_pass(&i, &cancel).unwrap();
        assert_eq!((m.hashed, m.hashes_reused), (1, 1));
        assert_eq!(load_cache(&d.sd).len(), 2);
    }

    #[test]
    fn a02_8_5_a_drop_is_logged_once_per_path_per_day() {
        let mut l = DropLog::default();
        assert!(l.first(1, "a"));
        assert!(!l.first(1, "a"));
        assert!(l.first(1, "b"));
        assert!(l.first(2, "a"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_pass_thread_runs_at_the_lowest_priority() {
        let nice = std::thread::spawn(|| {
            lower_thread_priority();
            // SAFETY: plain syscall wrapper, no pointers.
            unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) }
        })
        .join()
        .unwrap();
        assert_eq!(nice, 19);
    }

    // ---- the observer against a stubbed server ------------------------------

    const BASE: &str = "/api/sync/subscribers/sub-1/effective-filter";

    struct Rig {
        d: Dirs,
        srv: ServerGuard,
        host: Arc<RecordingHost>,
        tray: SharedTrayState,
    }

    impl Rig {
        async fn new() -> Self {
            let d = dirs();
            put(d.vault.path(), "a.png", b"a");
            Rig {
                d,
                srv: Server::new_async().await,
                host: Arc::new(RecordingHost::default()),
                tray: Arc::new(std::sync::RwLock::new(TrayState::new(
                    "sub-1".into(),
                    String::new(),
                    PathBuf::new(),
                ))),
            }
        }

        /// A new observer over the same state directory: a daemon restart.
        fn observer(&self) -> Observer {
            let mut o = Observer::new(ObserverParts {
                sub: "sub-1".into(),
                is_top: true,
                api: ApiClient::new(&self.srv.url(), "t").unwrap(),
                sd: Arc::clone(&self.d.sd),
                host: Arc::clone(&self.host) as Arc<dyn Host>,
                tray: self.tray.clone(),
                roots: vec![self.d.vault.path().to_path_buf()],
                skipped_routed_roots: 0,
                scope_roots: vec![],
                scope_excludes: vec![],
            });
            o.pace = Duration::ZERO;
            o
        }

        async fn rollout(&mut self, epoch: u64, version: u64, state: &str) -> Mock {
            self.srv
                .mock("GET", ROLLOUT_ROUTE)
                .with_body(format!(
                    r#"{{"subject":"sub-1","rollout_epoch":{epoch},"policy_version":{version},"acked_epoch":null,"reconcile_required":false,"resolved":[{{"role":"publisher","path_root":"","state":"{state}"}}]}}"#
                ))
                .create_async()
                .await
        }

        async fn metadata(&mut self, version: u64) -> Mock {
            let rules = fixtures::rules_json(&fixtures::rules());
            let sha = sha_hex(resolved_body().as_bytes());
            self.srv
                .mock("GET", BASE)
                .with_body(format!(
                    r#"{{"version":{version},"sha":"{sha}","state":"active","rules":{rules},"per_rule_drop_counters":{{}}}}"#
                ))
                .create_async()
                .await
        }

        fn resolved(&mut self, version: u64) -> Mock {
            let body = resolved_body();
            self.srv
                .mock("GET", format!("{BASE}/resolved").as_str())
                .with_header("content-type", "application/json")
                .with_header("etag", &sha_hex(body.as_bytes()))
                .with_header("x-nexus-filter-version", &version.to_string())
                .with_header("cache-control", "no-store")
                .with_body(body)
        }

        fn notices(&self) -> usize {
            self.host.notices.lock().unwrap().len()
        }
    }

    fn resolved_body() -> String {
        format!(
            r#"{{"grammar_version":1,"rules":{}}}"#,
            fixtures::rules_json(&fixtures::rules())
        )
    }

    /// "With no server support, behaviour is as today": one question, then
    /// nothing. No filter request, no pass, no page, no state file.
    #[tokio::test]
    async fn a04_9_4_a_server_without_the_route_means_off() {
        let mut r = Rig::new().await;
        let any_filter = r
            .srv
            .mock("GET", mockito::Matcher::Regex("effective-filter".into()))
            .expect(0)
            .create_async()
            .await;
        let _m = r
            .srv
            .mock("GET", ROLLOUT_ROUTE)
            .with_status(404)
            .create_async()
            .await;
        let mut o = r.observer();
        assert_eq!(o.poll_once().await, POLL_NO_ROUTE);
        any_filter.assert_async().await;
        assert!(o.running.is_none());
        assert_eq!(r.notices(), 0);
        for f in StateFile::ALL {
            if f.scope() == state_io::Scope::SyncState {
                assert!(!r.d.sd.exists(*f).unwrap(), "{f:?} was created");
            }
        }
    }

    /// Only `observe` or higher starts anything.
    #[tokio::test]
    async fn a04_9_4_state_off_or_a_bad_answer_asks_for_no_filter() {
        let mut r = Rig::new().await;
        for body_state in ["off", "everything"] {
            r.srv.reset();
            let filter = r
                .srv
                .mock("GET", mockito::Matcher::Regex("effective-filter".into()))
                .expect(0)
                .create_async()
                .await;
            let _m = r.rollout(1, 1, body_state).await;
            let mut o = r.observer();
            assert_eq!(o.poll_once().await, POLL);
            filter.assert_async().await;
            assert!(o.running.is_none(), "{body_state}");
            assert_eq!(o.status.state, "off");
        }
        assert_eq!(r.notices(), 0);
    }

    #[tokio::test]
    async fn observe_with_a_valid_filter_runs_one_pass_and_not_a_second() {
        let mut r = Rig::new().await;
        let _a = r.rollout(1, 1, "observe").await;
        let _b = r.metadata(1).await;
        let _c = r.resolved(1).create_async().await;
        let mut o = r.observer();
        assert_eq!(o.poll_once().await, POLL);
        assert_eq!(o.status.reason, None);
        assert!(o.running.is_some());
        let end = pass_end(&mut o.running).await;
        o.finish(end);
        let m = load_manifest(&r.d.sd).unwrap();
        assert_eq!(paths(&m), ["a.png"]);
        {
            let t = r.tray.read().unwrap();
            assert_eq!(
                t.blob_filter_status,
                crate::blob_filter::BlobFilterStatus::Valid
            );
            assert_eq!(t.blob_observe["sub-1"].carried.count, 1);
        }
        o.poll_once().await;
        assert!(o.running.is_none(), "the manifest is fresh");
        // A restart reads the manifest and does not start over either.
        let mut o = r.observer();
        o.poll_once().await;
        assert!(o.running.is_none());
        assert_eq!(r.notices(), 0);
    }

    /// A04-9.2: one page per episode, also across a restart; no pass.
    #[tokio::test]
    async fn a04_9_2_an_invalid_filter_pages_once_and_stops_the_pass() {
        let mut r = Rig::new().await;
        let _a = r.rollout(1, 1, "observe").await;
        let _b = r.metadata(1).await;
        let _c = r.resolved(1).with_status(503).create_async().await;
        let cancel = Arc::new(AtomicBool::new(false));
        let (_tx, done) = oneshot::channel();
        let mut o = r.observer();
        o.running = Some(Running {
            basis: "old".into(),
            cancel: Arc::clone(&cancel),
            done,
        });
        o.poll_once().await;
        assert!(o.running.is_none());
        assert!(cancel.load(Ordering::SeqCst), "the running pass is told");
        assert_eq!(
            o.status.reason.as_deref(),
            Some("filter_failed_closed: resolved_status")
        );
        assert_eq!(r.notices(), 1);
        o.poll_once().await;
        r.observer().poll_once().await;
        assert_eq!(r.notices(), 1);
    }

    /// A04-9.1a (f): a promotion between the two GETs is refetched and does
    /// not fail. Mutation control: without the refetch this pages.
    #[tokio::test]
    async fn a04_9_1a_f_a_version_race_is_refetched() {
        let mut r = Rig::new().await;
        let _a = r.rollout(1, 1, "observe").await;
        let _b = r.metadata(1).await;
        // mockito serves the first mock until it has its one hit.
        let early = r.resolved(2).expect(1).create_async().await;
        let _c = r.resolved(1).create_async().await;
        let mut o = r.observer();
        o.poll_once().await;
        early.assert_async().await;
        assert!(o.running.is_some());
        assert_eq!(o.filter.counters().failed_closed, 0);
        assert_eq!(r.notices(), 0);
    }

    #[tokio::test]
    async fn a04_9_1a_f_a_lasting_mismatch_fails_after_three_refetches() {
        let mut r = Rig::new().await;
        let _a = r.rollout(1, 1, "observe").await;
        let _b = r.metadata(1).await;
        let c = r.resolved(2).expect(4).create_async().await;
        let mut o = r.observer();
        o.poll_once().await;
        c.assert_async().await;
        assert_eq!(o.filter.last_failure(), Some(Check::VersionHeader));
        assert_eq!(r.notices(), 1);
    }

    /// A04-9.1 (f): newer metadata re-reads the rollout state; never a page.
    #[tokio::test]
    async fn a04_9_1_f_newer_metadata_rereads_the_rollout_state() {
        let mut r = Rig::new().await;
        let first = r.rollout(1, 1, "observe").await;
        let _second = r.rollout(2, 2, "observe").await;
        let _b = r.metadata(2).await;
        let _c = r.resolved(2).create_async().await;
        let mut o = r.observer();
        o.poll_once().await;
        first.assert_async().await;
        assert!(o.running.is_some());

        // A server that never settles: not valid, not a page.
        r.srv.reset();
        let _a = r.rollout(2, 1, "observe").await;
        let _b = r.metadata(2).await;
        let _c = r.resolved(2).create_async().await;
        o.poll_once().await;
        assert!(o.running.is_none());
        assert_eq!(o.filter.last_failure(), Some(Check::VersionUnsettled));
        assert_eq!(r.notices(), 0);
    }

    /// A04-9.4 / AR8-009 end to end: off and one page, across a restart,
    /// until the operator names the served epoch; then on, with no restart.
    #[tokio::test]
    async fn a04_9_4_a_regressed_epoch_is_off_until_accepted() {
        let mut r = Rig::new().await;
        EpochGate::load(&r.d.sd).observe(10);
        let _a = r.rollout(5, 1, "observe").await;
        let _b = r.metadata(1).await;
        let _c = r.resolved(1).create_async().await;
        let mut o = r.observer();
        assert_eq!(o.poll_once().await, POLL_REGRESSED);
        assert!(o.running.is_none());
        {
            let n = r.host.notices.lock().unwrap();
            assert_eq!(n.len(), 1);
            assert!(n[0].1.contains("last seen 10") && n[0].1.contains("says 5"));
        }
        let mut o = r.observer();
        assert_eq!(o.poll_once().await, POLL_REGRESSED);
        assert_eq!(r.notices(), 1);

        // The wrong epoch is refused and the request is used up.
        write_accept_request(&r.d.sd, 6).unwrap();
        assert_eq!(o.poll_once().await, POLL_REGRESSED);
        assert_eq!(read_accept_request(&r.d.sd), None);

        write_accept_request(&r.d.sd, 5).unwrap();
        assert_eq!(o.poll_once().await, POLL);
        assert!(o.running.is_some());
        assert_eq!(r.notices(), 1);
    }

    #[tokio::test]
    async fn a04_9_4_the_command_refuses_an_epoch_the_server_does_not_serve() {
        let mut r = Rig::new().await;
        let _a = r.rollout(5, 1, "observe").await;
        let api = ApiClient::new(&r.srv.url(), "t").unwrap();
        assert!(check_served_epoch(&api, "sub-1", 6).await.is_err());
        assert!(check_served_epoch(&api, "other", 5).await.is_err());
        assert!(check_served_epoch(&api, "sub-1", 5).await.is_ok());
    }

    /// A pass that dies (panic) backs off; the observer lives on.
    #[tokio::test]
    async fn a_dead_pass_backs_off() {
        let r = Rig::new().await;
        let mut o = r.observer();
        let (tx, done) = oneshot::channel();
        drop(tx);
        o.running = Some(Running {
            basis: "b".into(),
            cancel: Arc::default(),
            done,
        });
        let end = pass_end(&mut o.running).await;
        o.finish(end);
        assert!(o.running.is_none());
        assert!(o.retry_after.is_some());
        assert!(o.status.last_pass_error.is_some());
    }

    #[test]
    fn only_subscribers_with_an_empty_route_root_are_observed() {
        let root = |key: usize, route: &str, sub: &str| RootSpec {
            key,
            path: PathBuf::from(format!("/r{key}")),
            route: route.into(),
            eff_sub: sub.into(),
        };
        let got = observed_subs(&[
            root(0, "", "a"),
            root(1, "work", "a"),
            root(2, "memory", "b"),
        ]);
        assert_eq!(got.len(), 1);
        assert_eq!(got["a"], (vec![PathBuf::from("/r0")], 1));
    }
}
