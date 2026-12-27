use chrono::{DateTime, Utc};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;

/// S477 v0.3.8 (B): User-Agent + (C): daemon_version reporting helpers.
///
/// Single source of truth for "what version + platform am I" — used by both
/// the HTTP `User-Agent` header on every API call (so server logs stamp
/// every request with daemon version + host platform) AND by the daemon's
/// startup self-PATCH to `/api/sync/subscribers/me` (so the
/// `vault_subscribers` row carries the same values for admin observability).
pub fn daemon_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

pub fn daemon_platform() -> &'static str {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("windows", "x86_64") => "windows-x86_64",
        ("macos", "x86_64") => "macos-x86_64",
        ("macos", "aarch64") => "macos-aarch64",
        ("linux", "x86_64") => "linux-x86_64",
        ("linux", "aarch64") => "linux-aarch64",
        _ => "unknown",
    }
}

pub fn user_agent_string() -> String {
    format!(
        "lattice-vault-sync/{}/{}",
        daemon_version(),
        daemon_platform()
    )
}

/// RC-1 client half (TKT-a38b7c26): build the subscriber-registry heartbeat
/// PATCH body. Pure (no clock, no IO) so the field contract is unit-testable
/// without a mock server. `daemon_version`/`daemon_platform` mirror the startup
/// self-PATCH; `last_seen` is always present (RFC3339); `last_sync` is inserted
/// ONLY when known — a bare `null` could clobber a good `last_sync_at` on a
/// daemon that has not pushed since restart, so absence means "no update to
/// that column".
/// TKT-8fc0b2a4 (A6): `auth_failed_since` is inserted ONLY while an
/// auth-failure episode is open, same convention (omitted, never `null`).
fn heartbeat_body(
    last_seen: DateTime<Utc>,
    last_sync: Option<DateTime<Utc>>,
    auth_failed_since: Option<DateTime<Utc>>,
) -> serde_json::Value {
    let mut body = serde_json::json!({
        "daemon_version": daemon_version(),
        "daemon_platform": daemon_platform(),
        "last_seen": last_seen.to_rfc3339(),
    });
    if let Some(ls) = last_sync {
        body["last_sync"] = serde_json::Value::String(ls.to_rfc3339());
    }
    if let Some(afs) = auth_failed_since {
        body["auth_failed_since"] = serde_json::Value::String(afs.to_rfc3339());
    }
    body
}

/// AR-009 (TKT-c41c2225): deserialize a `200 OK` body into `T`, and on failure
/// produce a fully diagnosable `ApiError::Decode` instead of reqwest's opaque
/// "error decoding response body".
///
/// Forensics captured (no note-content leak): HTTP status, content-type, body
/// length, a request-id header if present, and the structural serde error
/// (field position + expected/found type). A bounded raw `body_sample` is
/// attached ONLY when the content-type is not JSON -- an HTML/proxy error page
/// is diagnostic and is not user content; a JSON structural mismatch means the
/// body IS the note, so it is never sampled.
pub(crate) async fn decode_json<T: serde::de::DeserializeOwned>(
    resp: reqwest::Response,
    context: &'static str,
) -> Result<T, ApiError> {
    let status = resp.status().as_u16();
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    // request-id, in preference order (server, then generic, then cloudflare).
    let request_id = ["x-request-id", "x-correlation-id", "cf-ray"]
        .iter()
        .find_map(|h| {
            resp.headers()
                .get(*h)
                .and_then(|v| v.to_str().ok())
                .map(|s| format!("{h}={s}"))
        });
    // Read the raw bytes ourselves so a decode failure keeps the forensics
    // (reqwest's `.json()` consumes the body and discards them).
    let bytes = resp.bytes().await?;
    let body_len = bytes.len();
    match serde_json::from_slice::<T>(&bytes) {
        Ok(v) => Ok(v),
        Err(e) => {
            let is_json = content_type.starts_with("application/json");
            let body_sample = if is_json {
                // The body is the (structurally-bad) note payload -- do NOT
                // sample it; the serde position/type carries the signal.
                None
            } else {
                // Non-JSON (HTML/proxy error page) -- a bounded prefix is safe
                // and diagnostic. Cap at 256 bytes, lossy-decoded.
                const SAMPLE_CAP: usize = 256;
                let end = bytes.len().min(SAMPLE_CAP);
                Some(String::from_utf8_lossy(&bytes[..end]).into_owned())
            };
            Err(ApiError::Decode(Box::new(DecodeDetail {
                context,
                status,
                content_type,
                body_len,
                request_id,
                serde_error: e.to_string(),
                body_sample,
            })))
        }
    }
}

/// AR-009 (TKT-c41c2225): forensics for a decode failure. Boxed inside
/// `ApiError::Decode` so the common-case `ApiError` stays small (clippy
/// `result_large_err`). See [`decode_json`] for the no-content-leak rules.
#[derive(Debug, Clone)]
pub struct DecodeDetail {
    pub context: &'static str,
    pub status: u16,
    pub content_type: String,
    pub body_len: usize,
    pub request_id: Option<String>,
    pub serde_error: String,
    pub body_sample: Option<String>,
}

#[derive(Debug, Error)]
pub enum ApiError {
    #[error("unauthorized — token rejected")]
    Unauthorized,
    #[error("forbidden — subscriber revoked")]
    Forbidden,
    #[error("not found: {0}")]
    NotFound(String),
    #[error("server error: HTTP {0}")]
    Server(u16),
    /// WS-A A1 (TKT-17fc22e5 / TKT-8fc0b2a4): HTTP 400 or 422 on push. A
    /// PERMANENT rejection: re-sending the same bytes can never succeed.
    /// R1 (gate-11 on PR #46, TKT-2eb6f5bf): ALSO an HTTP 403 whose body
    /// names a server-side POLICY rather than the credential — a read-only
    /// or shadow-mode subscriber on push, a path outside the subscriber's
    /// scope on `/note` — see [`forbidden_is_permanent_policy`]. Those are
    /// permanent for this path under this subscriber; retrying cannot pass
    /// and the token is VALID, so they must never open an auth episode. The
    /// server names the cause in its body on every such raise (FastAPI
    /// `{"detail": "..."}`); `detail` is that field, or the raw body when the
    /// body is not JSON, capped at [`REJECTED_DETAIL_CAP`] chars. A 4xx error
    /// body is not note content, but it is capped anyway.
    #[error("rejected permanently (HTTP {status}): {detail}")]
    Rejected { status: u16, detail: String },
    #[error("rate limited; retry after {retry_after_secs} seconds")]
    RateLimited { retry_after_secs: u64 },
    #[error("network error: {0}")]
    Network(#[from] reqwest::Error),
    /// AR-009 (TKT-c41c2225): the transport succeeded (HTTP 200) but the body
    /// could not be deserialized into the expected type. The bare
    /// `reqwest::Error` for this case Displays only as "error decoding response
    /// body", which is undiagnosable in a log. This variant captures the
    /// forensics WITHOUT leaking note content: HTTP status, content-type,
    /// body length, a request-id if the server/proxy set one, and the
    /// structural serde error (which names the field position + the
    /// expected-vs-found type, e.g. `invalid type: null, expected a string at
    /// line 1 column 4523` -- a position, never the note body). A bounded raw
    /// `body_sample` is attached ONLY when the content-type is NOT JSON (an
    /// HTML/proxy error page is diagnostic and is not user content); for a
    /// JSON structural mismatch the body IS the note, so no sample is taken.
    #[error(
        "decode error in {}: HTTP {} content-type={} body_len={} request_id={:?} serde=({}){}",
        .0.context, .0.status, .0.content_type, .0.body_len, .0.request_id, .0.serde_error,
        .0.body_sample.as_ref().map(|s| format!(" sample={s:?}")).unwrap_or_default()
    )]
    Decode(Box<DecodeDetail>),
    /// 409 Conflict — base_hash CAS mismatch on push. Server returns the
    /// hash it expected (current server-side content_hash) so the client
    /// can fetch+merge+replay. Per R2 + mandate §5 push contract.
    #[error("conflict — base_hash mismatch (expected={expected_hash:?})")]
    Conflict { expected_hash: Option<String> },
    /// HTTP 426 Upgrade Required — the server's Piece 1 min-daemon-version
    /// gate (`NEXUS_SYNC_MIN_DAEMON_VERSION`, spec S5) rejected this daemon as
    /// too old. PERMANENT until the binary is upgraded: the caller must fail
    /// loudly and back off, NEVER retry-loop. `detail` is the raw response
    /// body (the server names the required version in it).
    #[error("upgrade required - server min-daemon-version gate rejected this daemon: {detail}")]
    UpgradeRequired { detail: String },
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct HealthSnapshot {
    pub subscriber_id: String,
    pub scope_roots: Vec<String>,
    pub scope_excludes: Vec<String>,
    pub materializer_mode: String,
    pub shadow_path: Option<String>,
}

/// RC-1 client half (TKT-a38b7c26): result of the subscriber-registry
/// heartbeat PATCH. Distinguishes "the server accepted the freshness update"
/// from "this server predates the route" (HTTP 405) so the caller can tolerate
/// an older server with a single log line and never treat 405 as a crash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeartbeatOutcome {
    /// The server accepted the PATCH and refreshed the registry row.
    Acknowledged,
    /// HTTP 405 Method Not Allowed — the server does not mount the
    /// `PATCH /api/sync/subscribers/me` heartbeat route (pre-RC-1 server).
    /// NOT an error: the caller logs once and keeps beating so a later
    /// server upgrade starts refreshing the row without a daemon restart.
    Unsupported,
}

/// v0.3.2: response shape from `PATCH /api/sync/subscribers/me`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SubscriberSelfState {
    pub ok: bool,
    pub subscriber_id: String,
    pub materializer_mode: String,
    pub shadow_path: Option<String>,
    pub scope_roots: Vec<String>,
    pub scope_excludes: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NotePayload {
    pub path: String,
    pub frontmatter: serde_json::Value,
    pub body: String,
    pub sha256: String,
    // AR-009 (TKT-c41c2225): the server returns `modified: null` for notes whose
    // vault_notes.modified column is NULL (observed live on the 2026-07-04 Daily
    // note). Typed as a non-optional `String`, serde rejected `null` and every
    // fetch of such a note failed with the opaque "error decoding response body",
    // failing the server-wins pull every reconcile cycle. `Option` + serde(default)
    // matches the already-optional `file_mtime`/`created` and is back-compatible
    // with servers that send a real string. No code reads this field (it is
    // metadata only; the materializer restores times from `file_mtime`/`created`).
    #[serde(default)]
    pub modified: Option<String>,
    // Server returns file_mtime as a unix-timestamp float (vault_notes.file_mtime
    // is double precision), e.g. 1779300968.264 — NOT a string. Typing this as
    // Option<String> made every /api/sync/note body-fetch fail serde decode
    // ("error decoding response body"), breaking the entire pull path (S485 e2e).
    pub file_mtime: Option<f64>,
    // S486 BUG 2 fix: the server returns the EXACT bytes it hashed for `sha256`
    // as `enriched_body` (server cache_writer computes sha256(enriched_body);
    // on a cache miss enriched_body == body_raw == the sha256 basis). The
    // pull-path materializer writes THIS verbatim instead of re-serializing
    // frontmatter (serde_yaml can never reproduce the original bytes), so the
    // strict integrity check passes by construction and the note stays
    // byte-faithful. `serde(default)` keeps back-compat with older servers that
    // omit the field (materializer falls back to frontmatter reconstruction).
    #[serde(default)]
    pub enriched_body: Option<String>,
    // Canonical note creation time as a unix-timestamp float (vault_notes.created),
    // e.g. 1709825021.0. The materializer restores this onto the written file's
    // birthtime (macOS) so re-materialization no longer resets it to "now" — the
    // ctime-clobber that reordered the operator's "Created"-sorted note list
    // (2026-06-05). serde(default) keeps back-compat with servers that omit it.
    #[serde(default)]
    pub created: Option<f64>,
    // R7b (THESEUS AR-002, TKT-166e1c07): the server's monotonic version token
    // for this note (`vault_notes.change_seq`), returned by GET /api/sync/note
    // (sync_routes_p1.py, S549). This is the AUTHORITATIVE observed-seq source
    // for the pull leg: after the materializer byte-verifies the written bytes,
    // it records THIS value as the note's observed base_seq (R3 - observed seq
    // comes from the server response, never a local assumption). `serde(default)`
    // keeps back-compat with pre-R7b servers that omit it -> None -> the note
    // stays unobserved (fail-closed: the next push sends base_seq=null, R4/R5).
    #[serde(default)]
    pub change_seq: Option<i64>,
}

/// 4-state push outcome envelope (mandate §5, post-S473 amendments).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PushStatus {
    /// Server accepted the push and emitted a new SSE event.
    Accepted,
    /// Server detected a non-overlapping concurrent edit and merged it for
    /// the client. The merged content is returned in `merged_content`.
    Merged,
    /// Server detected an overlapping concurrent edit and produced a
    /// content stream containing `<<<<<<<` style markers. The marked-up
    /// content is returned in `merged_content` for the user to resolve.
    ConflictMarkers,
    /// Server hit a recoverable error (rate-limit, transient backend
    /// failure). `message` carries the reason.
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushApiAction {
    Create,
    Modify,
    Delete,
}

impl Serialize for PushApiAction {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let v = match self {
            PushApiAction::Create => "create",
            PushApiAction::Modify => "modify",
            PushApiAction::Delete => "delete",
        };
        s.serialize_str(v)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PushRequest<'a> {
    pub device_id: &'a str,
    pub path: &'a str,
    /// Server `SyncPushRequest` (nexus/api/sync_routes.py) names this field
    /// `content`, not `content_b64`. Mismatch → HTTP 422. Verified S473.
    /// Caller is responsible for b64-encoding raw bytes.
    #[serde(rename = "content")]
    pub content_b64: &'a str,
    /// Server requires `base_hash` as a NON-optional string (`Field(...)`).
    /// Sending `null` → HTTP 422. When the client has no known base (create,
    /// or a modify where it never pulled the server copy), send empty string;
    /// the server treats "" as "no known base" and either accepts (server has
    /// no row) or returns 409 conflict with its current hash. Verified S473.
    pub base_hash: &'a str,
    /// R7b proof-of-observation (THESEUS AR-002, TKT-166e1c07): the server
    /// `change_seq` of the version this daemon last OBSERVED for `path`, or
    /// `None` for unknown/empty lineage. Matches server `SyncPushRequest.base_seq:
    /// Optional[int]` (nexus core/sync/models.py). Serialized on EVERY push and
    /// delete (R1) - `null` when unknown so the wire always DECLARES a lineage
    /// (or its absence). Under NEXUS_FF_SYNC_CONVERGENCE the server fails the
    /// causal gate CLOSED on `None`-against-a-tracked-version (R4) and on a
    /// stale/forged seq (409), which the client routes to refetch/merge (R2).
    /// With the flag off, or against a pre-R7b server, the field is ignored
    /// (extra JSON field; Pydantic default-ignores it) so behavior is
    /// byte-identical to the legacy daemon (R5).
    pub base_seq: Option<i64>,
    pub action: PushApiAction,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PushResponse {
    pub status: PushStatus,
    pub seq: Option<u64>,
    pub content_hash: Option<String>,
    pub server_hash: Option<String>,
    pub server_seq: Option<u64>,
    pub merged_content: Option<String>,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct ConflictBody {
    expected_hash: Option<String>,
}

/// One entry in the `/api/sync/reconcile-batch` request. `fs_hash` is the
/// raw-file-bytes SHA-256 the server keeps in `vault_reconcile_state.fs_hash`
/// — the same hash `verify_repair` already computes during its manifest walk.
///
/// v0.4.10: migrated off the dead legacy `/api/sync/reconcile` endpoint, which
/// gated on the SQLite `sync_devices` table the v0.3+ subscriber daemon never
/// registers in (it registers as a `vault_subscribers` row via
/// `PATCH /subscribers/me`, never `POST /register`). Every legacy reconcile
/// call 404'd "Device not registered", so the backstop never functioned.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ReconcileBatchItem {
    pub path: String,
    pub fs_hash: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReconcileBatchRequest {
    pub paths: Vec<ReconcileBatchItem>,
}

/// One per-path delta in the `/api/sync/reconcile-batch` response.
/// `state` is the server vocabulary:
/// * `"match"`             — local fs_hash == server fs_hash; in sync, skip.
/// * `"drift"`             — local differs from server; client should push.
/// * `"missing-on-server"` — server has no row for this path; client should push.
///
/// The server only returns deltas for paths the client SENT, so there is no
/// "pull" outcome here — server-only files are surfaced by the SSE/changes
/// feed, not by reconcile-batch.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct ReconcileDelta {
    pub path: String,
    pub state: String,
    #[serde(default)]
    pub server_hash: Option<String>,
    /// TKT-dfbd1580 A04-7.1: `"blob"` on every blob-lane item, absent on
    /// every note-lane item. Kept as a raw value so a malformed `lane` can
    /// never fail the decode of a whole (note-lane) batch.
    #[serde(default)]
    pub lane: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct ReconcileBatchResponse {
    #[serde(default)]
    pub deltas: Vec<ReconcileDelta>,
}

/// One row from `GET /api/sync/changes` — a canonical note known to the
/// server, in `change_seq` order. The server returns `{path, file_mtime,
/// modified, indexed_at, lsn}` (NO content hash — clients compute their own FS
/// hash and use `/reconcile-batch` for server-side comparison). R6 uses only
/// `path` (to detect locally-missing canonical notes) and `lsn` (to page).
#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct ChangeRow {
    pub path: String,
    #[serde(default)]
    pub file_mtime: f64,
    #[serde(default)]
    pub modified: String,
    #[serde(default)]
    pub indexed_at: String,
    pub lsn: i64,
}

/// Response envelope for `GET /api/sync/changes`. `next_lsn` is the cursor to
/// pass as `since` on the next page; it advances past skipped (cross-route)
/// rows so a full enumeration always terminates.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct ChangesResponse {
    #[serde(default)]
    pub changes: Vec<ChangeRow>,
    #[serde(default)]
    pub next_lsn: i64,
}

/// An undecoded reply ([`ApiClient::get_raw`]).
#[derive(Debug, Clone, Default)]
pub struct RawReply {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

pub struct ApiClient {
    base_url: String,
    token: String,
    http: Client,
}

impl ApiClient {
    pub fn new(base_url: &str, token: &str) -> Result<Self, ApiError> {
        let http = Client::builder()
            .timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(4)
            .user_agent(user_agent_string())
            .build()?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            token: token.to_string(),
            http,
        })
    }

    pub async fn health(&self) -> Result<HealthSnapshot, ApiError> {
        let resp = self
            .http
            .get(format!("{}/api/sync/health", self.base_url))
            .bearer_auth(&self.token)
            .send()
            .await?;
        match resp.status() {
            StatusCode::OK => Ok(resp.json().await?),
            StatusCode::UNAUTHORIZED => Err(ApiError::Unauthorized),
            StatusCode::FORBIDDEN => Err(ApiError::Forbidden),
            StatusCode::SERVICE_UNAVAILABLE => {
                let retry = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(60);
                Err(ApiError::RateLimited {
                    retry_after_secs: retry,
                })
            }
            s => Err(ApiError::Server(s.as_u16())),
        }
    }

    pub async fn fetch_note(&self, path: &str) -> Result<NotePayload, ApiError> {
        let resp = self
            .http
            .get(format!("{}/api/sync/note", self.base_url))
            .query(&[("path", path)])
            .bearer_auth(&self.token)
            .send()
            .await?;
        match resp.status() {
            // AR-009: decode via the diagnosable helper, not `.json().await?`.
            // A structural mismatch now yields ApiError::Decode with forensics
            // instead of the opaque "error decoding response body".
            StatusCode::OK => decode_json(resp, "fetch_note").await,
            StatusCode::UNAUTHORIZED => Err(ApiError::Unauthorized),
            // R1: "path outside subscriber scope" (a reserved key served to a
            // bare-route subscriber) is a per-path policy refusal with a valid
            // token - carried as a permanent rejection, never an auth failure.
            StatusCode::FORBIDDEN => Err(classify_forbidden(resp).await),
            StatusCode::NOT_FOUND => Err(ApiError::NotFound(path.to_string())),
            StatusCode::SERVICE_UNAVAILABLE => {
                let retry = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(60);
                Err(ApiError::RateLimited {
                    retry_after_secs: retry,
                })
            }
            s => Err(ApiError::Server(s.as_u16())),
        }
    }

    /// `GET /api/sync/changes?since=<lsn>&limit=<n>` — one page of canonical
    /// notes whose `change_seq > since`, in ascending `lsn` order. Paging from
    /// `since=0` enumerates the ENTIRE server-side canonical set for this
    /// subscriber's route, which is what the R6 pull-backfill walks to discover
    /// notes that exist on the server but were never materialized locally
    /// (created elsewhere / while this daemon was down beyond the SSE replay
    /// window). The SSE feed only ever delivers notes that get a *fresh*
    /// enrichment event, so it can never surface these — hence the dedicated
    /// full enumeration here.
    pub async fn get_changes(&self, since: i64, limit: u32) -> Result<ChangesResponse, ApiError> {
        let resp = self
            .http
            .get(format!("{}/api/sync/changes", self.base_url))
            .query(&[("since", since.to_string()), ("limit", limit.to_string())])
            .bearer_auth(&self.token)
            // A page is metadata-only (no note bodies), but a 5000-row page on a
            // large vault is still a non-trivial pair; give it the same 120s
            // room the reconcile manifest pair gets rather than the 30s default.
            .timeout(Duration::from_secs(120))
            .send()
            .await?;
        match resp.status() {
            StatusCode::OK => Ok(resp.json().await?),
            StatusCode::UNAUTHORIZED => Err(ApiError::Unauthorized),
            StatusCode::FORBIDDEN => Err(ApiError::Forbidden),
            StatusCode::SERVICE_UNAVAILABLE => {
                let retry = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(60);
                Err(ApiError::RateLimited {
                    retry_after_secs: retry,
                })
            }
            s => Err(ApiError::Server(s.as_u16())),
        }
    }

    /// TKT-dfbd1580: one GET whose status, headers and body are all evidence
    /// (A04-9.1a), so nothing is mapped or decoded here. `Err` only when no
    /// reply arrived.
    pub async fn get_raw(&self, path: &str) -> Result<RawReply, ApiError> {
        let resp = self
            .http
            .get(format!("{}{path}", self.base_url))
            .bearer_auth(&self.token)
            .send()
            .await?;
        let status = resp.status().as_u16();
        let headers = resp
            .headers()
            .iter()
            .map(|(k, v)| {
                (
                    k.as_str().to_string(),
                    String::from_utf8_lossy(v.as_bytes()).into_owned(),
                )
            })
            .collect();
        let body = resp.bytes().await?.to_vec();
        Ok(RawReply {
            status,
            headers,
            body,
        })
    }

    /// POST a local edit to the server. Mandate §5 push contract. See module
    /// docs / `PushStatus` for the 4-state response envelope. Maps 409 to
    /// `ApiError::Conflict { expected_hash }` so the caller (conflict
    /// resolver) can re-fetch+merge+replay per R2.
    /// POST the local manifest to the server's reconcile endpoint and get back
    /// a per-path delta list (`match` / `drift` / `missing-on-server`).
    ///
    /// v0.4.10: targets `/api/sync/reconcile-batch` (the Postgres
    /// `vault_reconcile_state` contract, subscriber-bearer auth) — NOT the
    /// legacy `/api/sync/reconcile` (SQLite `sync_devices`), which 404'd
    /// "Device not registered" for every v0.3+ subscriber. Used by
    /// `verify_repair::VerifyRepair::run` for the reconciliation backstop.
    pub async fn reconcile_batch(
        &self,
        req: &ReconcileBatchRequest,
    ) -> Result<ReconcileBatchResponse, ApiError> {
        // 300s per-call timeout override. The client default (30s) is sized for
        // small request/response pairs (health, single push); a full-vault
        // manifest (tens of thousands of paths) produces a large pair that the
        // 30s wall-clock fired on mid-body-read, surfacing a spurious "network
        // error" even though the server logged 200 (verified S473 against a
        // 28k-entry plan). 300s gives the initial-pair on a huge vault room.
        let resp = self
            .http
            .post(format!("{}/api/sync/reconcile-batch", self.base_url))
            .bearer_auth(&self.token)
            .json(req)
            .timeout(Duration::from_secs(300))
            .send()
            .await?;
        match resp.status() {
            StatusCode::OK => Ok(resp.json().await?),
            StatusCode::UNAUTHORIZED => Err(ApiError::Unauthorized),
            StatusCode::FORBIDDEN => Err(ApiError::Forbidden),
            StatusCode::SERVICE_UNAVAILABLE => {
                let retry = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(60);
                Err(ApiError::RateLimited {
                    retry_after_secs: retry,
                })
            }
            StatusCode::UPGRADE_REQUIRED => {
                let detail: String = resp
                    .text()
                    .await
                    .unwrap_or_default()
                    .chars()
                    .take(300)
                    .collect();
                Err(ApiError::UpgradeRequired { detail })
            }
            s => Err(ApiError::Server(s.as_u16())),
        }
    }

    /// v0.3.2: PATCH /api/sync/subscribers/me to mutate the caller's OWN
    /// materializer_mode (or other self-configurable fields the server
    /// allows). Per-subscriber bearer auth; only mutates the row tied to
    /// the bearer presented. Used by the pairing wizard's mode picker.
    pub async fn patch_self_subscriber(
        &self,
        materializer_mode: Option<&str>,
    ) -> Result<SubscriberSelfState, ApiError> {
        let body = serde_json::json!({
            "materializer_mode": materializer_mode,
        });
        let resp = self
            .http
            .patch(format!("{}/api/sync/subscribers/me", self.base_url))
            .bearer_auth(&self.token)
            .json(&body)
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        match resp.status() {
            StatusCode::OK => Ok(resp.json().await?),
            StatusCode::BAD_REQUEST => Err(ApiError::Server(400)),
            StatusCode::UNAUTHORIZED => Err(ApiError::Unauthorized),
            StatusCode::FORBIDDEN => Err(ApiError::Forbidden),
            s => Err(ApiError::Server(s.as_u16())),
        }
    }

    /// S477 v0.3.8 (C): PATCH /api/sync/subscribers/me with the running
    /// daemon's version + platform. Fires on every daemon startup so the
    /// `vault_subscribers.daemon_version` + `daemon_platform` columns
    /// always reflect what's actually running -- not whatever was set at
    /// first-pair time and never updated. Pairs with (B): User-Agent on
    /// every API call also stamps version + platform, so server logs +
    /// admin DB query both agree on the answer to "what version is this
    /// host running?". Fire-and-forget contract: failure is non-fatal
    /// (caller logs + continues).
    pub async fn patch_self_version(&self) -> Result<SubscriberSelfState, ApiError> {
        let body = serde_json::json!({
            "daemon_version": daemon_version(),
            "daemon_platform": daemon_platform(),
        });
        let resp = self
            .http
            .patch(format!("{}/api/sync/subscribers/me", self.base_url))
            .bearer_auth(&self.token)
            .json(&body)
            .timeout(Duration::from_secs(15))
            .send()
            .await?;
        match resp.status() {
            StatusCode::OK => Ok(resp.json().await?),
            StatusCode::BAD_REQUEST => Err(ApiError::Server(400)),
            StatusCode::UNAUTHORIZED => Err(ApiError::Unauthorized),
            StatusCode::FORBIDDEN => Err(ApiError::Forbidden),
            s => Err(ApiError::Server(s.as_u16())),
        }
    }

    /// RC-1 client half (TKT-a38b7c26): the periodic subscriber-registry
    /// HEARTBEAT. PATCHes `/api/sync/subscribers/me` with the running daemon's
    /// version + platform (same source as [`patch_self_version`]) PLUS wall-clock
    /// `last_seen` (now) and `last_sync` (the last time an upstream sync actually
    /// landed, or omitted when none has). This keeps the `vault_subscribers` row
    /// fresh while the daemon is alive; before this, the row went stale even
    /// though the daemon and the server route were both live (the RC-1 client
    /// gap).
    ///
    /// * Timestamps are serialized RFC3339 (matching the `_at` timestamp columns
    ///   and the push-journal convention); `last_sync` is omitted entirely when
    ///   `None` so the server never records a fabricated sync time.
    /// * HTTP 405 (an older server without the route) returns
    ///   [`HeartbeatOutcome::Unsupported`], NOT an error — the caller tolerates
    ///   it (log-once, then a periodic escalated WARN if the 405 persists past
    ///   the tolerance window; see `heartbeat::unsupported_log_action`) and
    ///   keeps beating (a later server upgrade then starts refreshing the row
    ///   without a daemon restart). Every other non-200 maps to the usual
    ///   [`ApiError`]; the caller treats those as non-fatal too.
    /// * The response body is intentionally ignored: the heartbeat is a
    ///   fire-and-observe freshness ping, and tolerating an empty or differently
    ///   shaped body keeps it compatible across server versions that do mount
    ///   the route.
    /// * TKT-8fc0b2a4 (A6): `auth_failed_since` (the start of an open SSE/push
    ///   auth-failure episode) rides along when set, omitted otherwise, so the
    ///   registry can see a revoked daemon that is alive and retrying.
    pub async fn patch_self_heartbeat(
        &self,
        last_seen: DateTime<Utc>,
        last_sync: Option<DateTime<Utc>>,
        auth_failed_since: Option<DateTime<Utc>>,
    ) -> Result<HeartbeatOutcome, ApiError> {
        let body = heartbeat_body(last_seen, last_sync, auth_failed_since);
        let resp = self
            .http
            .patch(format!("{}/api/sync/subscribers/me", self.base_url))
            .bearer_auth(&self.token)
            .json(&body)
            .timeout(Duration::from_secs(15))
            .send()
            .await?;
        match resp.status() {
            StatusCode::OK => Ok(HeartbeatOutcome::Acknowledged),
            // Older server without the RC-1 route: tolerated, not fatal.
            StatusCode::METHOD_NOT_ALLOWED => Ok(HeartbeatOutcome::Unsupported),
            StatusCode::BAD_REQUEST => Err(ApiError::Server(400)),
            StatusCode::UNAUTHORIZED => Err(ApiError::Unauthorized),
            StatusCode::FORBIDDEN => Err(ApiError::Forbidden),
            s => Err(ApiError::Server(s.as_u16())),
        }
    }

    pub async fn push(&self, req: &PushRequest<'_>) -> Result<PushResponse, ApiError> {
        let resp = self
            .http
            .post(format!("{}/api/sync/push", self.base_url))
            .bearer_auth(&self.token)
            .json(req)
            .send()
            .await?;
        let status = resp.status();
        match status {
            StatusCode::OK | StatusCode::CREATED => Ok(resp.json().await?),
            StatusCode::CONFLICT => {
                let body: ConflictBody = resp.json().await.unwrap_or(ConflictBody {
                    expected_hash: None,
                });
                Err(ApiError::Conflict {
                    expected_hash: body.expected_hash,
                })
            }
            StatusCode::UNAUTHORIZED => Err(ApiError::Unauthorized),
            // R1: a 403 is an auth failure ONLY when the server did not name a
            // policy. "subscriber is read-only" / "shadow-mode" are per-
            // subscriber write policies: the token is valid, the push can
            // never pass, so it is the permanent-reject class (ledger + WARN +
            // ack), never a cooldown/auth episode.
            StatusCode::FORBIDDEN => Err(classify_forbidden(resp).await),
            StatusCode::NOT_FOUND => Err(ApiError::NotFound(req.path.to_string())),
            StatusCode::SERVICE_UNAVAILABLE => {
                let retry = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(60);
                Err(ApiError::RateLimited {
                    retry_after_secs: retry,
                })
            }
            StatusCode::UPGRADE_REQUIRED => {
                let detail: String = resp
                    .text()
                    .await
                    .unwrap_or_default()
                    .chars()
                    .take(300)
                    .collect();
                Err(ApiError::UpgradeRequired { detail })
            }
            // WS-A A1: 400 / 422 are permanent rejections whose cause the
            // server names in the body. Carry it; never drop it again.
            StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => {
                let body = resp.text().await.unwrap_or_default();
                Err(ApiError::Rejected {
                    status: status.as_u16(),
                    detail: rejection_detail(&body),
                })
            }
            s => Err(ApiError::Server(s.as_u16())),
        }
    }
}

/// R1 (gate-11 on PR #46, TKT-2eb6f5bf): the server's 403 `detail` strings
/// that name a POLICY, not the credential. Each is the exact prefix of the
/// `HTTPException(status_code=403, detail=...)` raised in Nexus
/// `sync_routes_p1.py` (`/push`: read-only, shadow-mode; `/note`: scope).
/// Matched as prefixes so a server that appends context (e.g. the path)
/// still classifies. Anything else on a 403 — "Device revoked", an empty
/// body, a proxy page — stays [`ApiError::Forbidden`] = the auth episode.
pub const FORBIDDEN_POLICY_DETAILS: &[&str] = &[
    "subscriber is read-only",
    "subscriber is shadow-mode",
    "path outside subscriber scope",
];

/// R1: true iff a 403 `detail` names a server-side policy (see
/// [`FORBIDDEN_POLICY_DETAILS`]) rather than a rejected credential.
pub fn forbidden_is_permanent_policy(detail: &str) -> bool {
    let d = detail.trim();
    FORBIDDEN_POLICY_DETAILS.iter().any(|p| d.starts_with(p))
}

/// R1: read a 403 body and classify it — a named policy becomes
/// `Rejected { status: 403, detail }` (the permanent per-path class); any
/// other 403 is `Forbidden` (the credential was rejected). A body that
/// cannot be read is treated as empty = `Forbidden` (fail toward the loud,
/// bounded path, never toward silently ledgering a revoked token).
async fn classify_forbidden(resp: reqwest::Response) -> ApiError {
    let body = resp.text().await.unwrap_or_default();
    let detail = rejection_detail(&body);
    if forbidden_is_permanent_policy(&detail) {
        ApiError::Rejected {
            status: 403,
            detail,
        }
    } else {
        ApiError::Forbidden
    }
}

/// WS-A A1: cap on the carried rejection reason (chars). Long enough for the
/// server's worst message (the NUL-byte reason names the path), short enough
/// that a log line and a ledger row stay bounded.
pub const REJECTED_DETAIL_CAP: usize = 512;

/// WS-A A1: extract the human-readable reason from a 400/422 response body.
///
/// FastAPI raises carry `{"detail": "<reason>"}`; a validation 422 carries
/// `{"detail": [ {...}, ... ]}` (kept as its JSON text so the field names
/// survive); anything else (HTML from a proxy, plain text) is carried raw.
/// Always trimmed and capped at [`REJECTED_DETAIL_CAP`] chars; an empty body
/// becomes `"<empty body>"` so the log line never reads `reason=`.
pub fn rejection_detail(body: &str) -> String {
    let picked: String = match serde_json::from_str::<serde_json::Value>(body) {
        Ok(serde_json::Value::Object(map)) => match map.get("detail") {
            Some(serde_json::Value::String(s)) => s.clone(),
            Some(serde_json::Value::Null) | None => body.to_string(),
            Some(other) => other.to_string(),
        },
        _ => body.to_string(),
    };
    let trimmed = picked.trim();
    if trimmed.is_empty() {
        return "<empty body>".to_string();
    }
    if trimmed.chars().count() <= REJECTED_DETAIL_CAP {
        trimmed.to_string()
    } else {
        trimmed.chars().take(REJECTED_DETAIL_CAP).collect()
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;

    /// R1: the three policy details classify as permanent; the credential
    /// details (and junk) do not. Exact strings from Nexus sync_routes*.py.
    #[test]
    fn forbidden_policy_classifier_matches_server_details_only() {
        assert!(forbidden_is_permanent_policy("subscriber is read-only"));
        assert!(forbidden_is_permanent_policy(
            "subscriber is shadow-mode (observer); pushes not accepted"
        ));
        assert!(forbidden_is_permanent_policy(
            "path outside subscriber scope"
        ));
        assert!(
            forbidden_is_permanent_policy("  subscriber is read-only\n"),
            "whitespace-tolerant"
        );
        assert!(!forbidden_is_permanent_policy("Device revoked"));
        assert!(!forbidden_is_permanent_policy(
            "Device is frozen (read-only)"
        ));
        assert!(!forbidden_is_permanent_policy("admin auth required"));
        assert!(!forbidden_is_permanent_policy("<empty body>"));
        assert!(!forbidden_is_permanent_policy(""));
        assert!(!forbidden_is_permanent_policy("<html>403 Forbidden</html>"));
    }

    /// WS-A A1: the reason extractor handles every body shape the server sends.
    #[test]
    fn rejection_detail_extracts_fastapi_detail_or_raw_body() {
        assert_eq!(
            rejection_detail(r#"{"detail":"invalid path"}"#),
            "invalid path"
        );
        assert_eq!(
            rejection_detail(
                r#"{"detail":"content contains NUL bytes; not storable in the text bare core (path=a.md)"}"#
            ),
            "content contains NUL bytes; not storable in the text bare core (path=a.md)"
        );
        // Validation 422: detail is a list; its JSON text is carried.
        let v =
            rejection_detail(r#"{"detail":[{"loc":["body","content"],"msg":"field required"}]}"#);
        assert!(v.contains("field required"), "got {v}");
        // Non-JSON body: raw, trimmed.
        assert_eq!(
            rejection_detail("  Invalid base64 content \n"),
            "Invalid base64 content"
        );
        // JSON without detail: raw body.
        assert_eq!(rejection_detail(r#"{"error":"x"}"#), r#"{"error":"x"}"#);
        // Empty: a sentinel, never an empty reason.
        assert_eq!(rejection_detail(""), "<empty body>");
        assert_eq!(rejection_detail("   "), "<empty body>");
        // Cap at 512 chars on a char boundary (multi-byte safe).
        let long = "é".repeat(2000);
        let capped = rejection_detail(&long);
        assert_eq!(capped.chars().count(), REJECTED_DETAIL_CAP);
    }

    /// v0.4.30 ship gate: the self-reported daemon_version (User-Agent + the
    /// startup PATCH /subscribers/me the server's S5 min-version gate reads)
    /// must be the control-plane P0 version. Guards against shipping under a
    /// version string the fleet would mistake for an older release. Bumped for
    /// the 0.4.38 managed-instance-mode release (spec §5, 2026-08-08).
    #[test]
    fn daemon_version_tracks_the_crate_and_shapes_the_user_agent() {
        // 2026-08-26: this test used to pin a LITERAL version ("0.4.38"), which
        // added no safety — `daemon_version()` IS `env!("CARGO_PKG_VERSION")`, so
        // the literal could only ever restate the manifest — while guaranteeing a
        // red main on every release bump. It rotted at least twice: the 0.4.35
        // bump (fixed in the 0.4.36 release commit) and the 0.4.39 bump, which
        // left main red for ~5.5h. Assert the INVARIANT instead of the value:
        // the UA is derived from the crate version and is well-formed.
        assert_eq!(daemon_version(), env!("CARGO_PKG_VERSION"));
        assert!(
            !daemon_version().is_empty(),
            "a blank version would ship an unattributable User-Agent"
        );
        let ua = user_agent_string();
        assert_eq!(
            ua,
            format!(
                "lattice-vault-sync/{}/{}",
                daemon_version(),
                daemon_platform()
            ),
            "the UA must stay <product>/<version>/<platform> — the server parses it"
        );
        assert!(ua.starts_with(&format!("lattice-vault-sync/{}/", daemon_version())));
        // Guard the shape the server actually relies on: exactly three segments.
        assert_eq!(ua.split('/').count(), 3, "UA must have exactly 3 segments");
    }

    /// v0.4.10 contract guard: deserialize the EXACT `/api/sync/reconcile-batch`
    /// response body (`{"deltas":[{path,state,server_hash?}]}`) and assert every
    /// state-vocabulary variant parses, including the optional `server_hash`.
    #[test]
    fn reconcile_batch_response_deserializes_live_server_contract() {
        let body = r#"{
            "deltas": [
                {"path": "a.md", "state": "drift", "server_hash": "deadbeef"},
                {"path": "b.md", "state": "missing-on-server"},
                {"path": "c.md", "state": "match", "server_hash": "abc123"}
            ]
        }"#;

        let resp: ReconcileBatchResponse =
            serde_json::from_str(body).expect("must parse live reconcile-batch contract");

        assert_eq!(resp.deltas.len(), 3);
        assert_eq!(resp.deltas[0].path, "a.md");
        assert_eq!(resp.deltas[0].state, "drift");
        assert_eq!(resp.deltas[0].server_hash.as_deref(), Some("deadbeef"));
        // `missing-on-server` carries no server_hash → defaults to None.
        assert_eq!(resp.deltas[1].state, "missing-on-server");
        assert_eq!(resp.deltas[1].server_hash, None);
        assert_eq!(resp.deltas[2].state, "match");
        assert_eq!(resp.deltas[2].server_hash.as_deref(), Some("abc123"));
    }

    /// An empty / absent `deltas` array deserializes to an empty Vec (the
    /// in-sync case where every sent path matched but the server returned none).
    #[test]
    fn reconcile_batch_empty_deltas_parses() {
        let resp: ReconcileBatchResponse = serde_json::from_str(r#"{"deltas": []}"#).unwrap();
        assert!(resp.deltas.is_empty());
        let resp2: ReconcileBatchResponse = serde_json::from_str(r#"{}"#).unwrap();
        assert!(resp2.deltas.is_empty());
    }

    /// Request serializes to the server-expected `{"paths":[{path,fs_hash}]}`.
    #[test]
    fn reconcile_batch_request_serializes_paths_fs_hash() {
        let req = ReconcileBatchRequest {
            paths: vec![ReconcileBatchItem {
                path: "notes/a.md".into(),
                fs_hash: "abc".into(),
            }],
        };
        let j = serde_json::to_string(&req).unwrap();
        assert!(j.contains("\"paths\""));
        assert!(j.contains("\"path\":\"notes/a.md\""));
        assert!(j.contains("\"fs_hash\":\"abc\""));
        // No device_id / manifest leftovers from the legacy contract.
        assert!(!j.contains("device_id"));
        assert!(!j.contains("manifest"));
    }

    /// S5 client half (v0.4.28): HTTP 426 from the server's min-daemon-version
    /// gate must map to the DISTINCT ApiError::UpgradeRequired carrying the
    /// server's detail body, not the generic Server(426) (which the push
    /// client would treat as transient and retry-loop against a gate that can
    /// never pass without an upgrade).
    #[tokio::test]
    async fn push_maps_426_to_upgrade_required() {
        let mut srv = mockito::Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/push")
            .with_status(426)
            // The FROZEN server body shape (server plan Task 9). The mapping
            // must tolerate any body, so the assertion is contains(), not parse.
            .with_body(
                r#"{"detail":{"error":"daemon_version_below_minimum","minimum":"0.4.28","reported":"0.4.27"}}"#,
            )
            .create_async()
            .await;
        let api = ApiClient::new(&srv.url(), "vsk_test").unwrap();
        let req = PushRequest {
            device_id: "dev",
            path: "a.md",
            content_b64: "eA==",
            base_hash: "",
            base_seq: None,
            action: PushApiAction::Modify,
        };
        match api.push(&req).await {
            Err(ApiError::UpgradeRequired { detail }) => {
                assert!(
                    detail.contains("0.4.28"),
                    "detail must carry the server body naming the required version, got: {detail}"
                );
            }
            other => panic!("expected UpgradeRequired, got {other:?}"),
        }
    }

    /// Same mapping on the reconcile endpoint (the gate covers mutating +
    /// reconcile endpoints, spec S5).
    #[tokio::test]
    async fn reconcile_batch_maps_426_to_upgrade_required() {
        let mut srv = mockito::Server::new_async().await;
        let _m = srv
            .mock("POST", "/api/sync/reconcile-batch")
            .with_status(426)
            // reported:null exercises the fail-closed never-reported case.
            .with_body(
                r#"{"detail":{"error":"daemon_version_below_minimum","minimum":"0.4.28","reported":null}}"#,
            )
            .create_async()
            .await;
        let api = ApiClient::new(&srv.url(), "vsk_test").unwrap();
        let req = ReconcileBatchRequest { paths: vec![] };
        match api.reconcile_batch(&req).await {
            Err(ApiError::UpgradeRequired { detail }) => {
                assert!(detail.contains("0.4.28"), "got: {detail}");
            }
            other => panic!("expected UpgradeRequired, got {other:?}"),
        }
    }

    // --- RC-1 client half: subscriber-registry heartbeat (TKT-a38b7c26) ---

    /// (Deliverable 3b) The heartbeat ISSUES `PATCH /api/sync/subscribers/me`
    /// carrying daemon version + platform + `last_seen` + `last_sync`, and a
    /// 200 maps to `Acknowledged`. The mock only matches when the wire body
    /// contains every required field, so a green assert PROVES the PATCH was
    /// issued with the freshness fields (the RC-1 gap was that it was never
    /// issued at all).
    #[tokio::test]
    async fn heartbeat_issues_patch_with_version_and_timestamps() {
        let mut srv = mockito::Server::new_async().await;
        let m = srv
            .mock("PATCH", "/api/sync/subscribers/me")
            // Body must carry the daemon version, both timestamps, and platform.
            .match_body(mockito::Matcher::AllOf(vec![
                mockito::Matcher::Regex(r#""daemon_version":"#.into()),
                mockito::Matcher::Regex(r#""daemon_platform":"#.into()),
                mockito::Matcher::Regex(r#""last_seen":"2026-08-02T"#.into()),
                mockito::Matcher::Regex(r#""last_sync":"2026-08-02T"#.into()),
            ]))
            .with_status(200)
            .with_body("{}")
            .expect(1)
            .create_async()
            .await;
        let api = ApiClient::new(&srv.url(), "vsk_test").unwrap();

        let last_seen = DateTime::parse_from_rfc3339("2026-08-02T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let last_sync = DateTime::parse_from_rfc3339("2026-08-02T09:59:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let out = api
            .patch_self_heartbeat(last_seen, Some(last_sync), None)
            .await
            .expect("heartbeat succeeds");
        assert_eq!(out, HeartbeatOutcome::Acknowledged);
        m.assert_async().await; // the PATCH was actually issued with the fields
    }

    /// A daemon that has not landed an upstream sync since restart passes
    /// `last_sync: None`; the field is then OMITTED entirely (never sent as a
    /// bare `null`) so it cannot clobber a good `last_sync_at` server-side.
    /// Asserted on the pure body builder (Rust's `regex` has no lookahead, so a
    /// mock "body must NOT contain last_sync" matcher is not expressible).
    #[test]
    fn heartbeat_body_omits_last_sync_when_unknown_and_includes_it_when_known() {
        let last_seen = DateTime::parse_from_rfc3339("2026-08-02T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        // Unknown => key absent entirely (not null).
        let absent = heartbeat_body(last_seen, None, None);
        assert!(absent.get("last_seen").is_some());
        assert!(
            absent.get("last_sync").is_none(),
            "last_sync must be OMITTED when unknown, not sent as null: {absent}"
        );
        assert_eq!(absent["daemon_version"], daemon_version());
        // Known => present as an RFC3339 string.
        let last_sync = DateTime::parse_from_rfc3339("2026-08-02T09:59:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let present = heartbeat_body(last_seen, Some(last_sync), None);
        assert_eq!(present["last_sync"], "2026-08-02T09:59:00+00:00");
    }

    /// TKT-8fc0b2a4 (A6): `auth_failed_since` follows the same convention -
    /// OMITTED while auth is healthy (never `null`), present as RFC3339 while
    /// an auth-failure episode is open.
    #[test]
    fn heartbeat_body_omits_auth_failed_since_when_healthy_and_includes_it_when_failed() {
        let last_seen = DateTime::parse_from_rfc3339("2026-08-02T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let healthy = heartbeat_body(last_seen, None, None);
        assert!(
            healthy.get("auth_failed_since").is_none(),
            "auth_failed_since must be OMITTED while healthy: {healthy}"
        );
        let since = DateTime::parse_from_rfc3339("2026-08-02T09:30:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let failed = heartbeat_body(last_seen, None, Some(since));
        assert_eq!(failed["auth_failed_since"], "2026-08-02T09:30:00+00:00");
        // Independent of last_sync: both may be present together.
        let both = heartbeat_body(last_seen, Some(since), Some(since));
        assert!(both.get("last_sync").is_some());
        assert!(both.get("auth_failed_since").is_some());
    }

    /// (Deliverable 3c) An OLDER server that does not mount the route answers
    /// HTTP 405. That maps to `Unsupported`, NOT an error — the caller tolerates
    /// it (log-once, no crash). The API layer must never surface 405 as a
    /// hard `ApiError` here.
    #[tokio::test]
    async fn heartbeat_tolerates_405_from_older_server() {
        let mut srv = mockito::Server::new_async().await;
        let _m = srv
            .mock("PATCH", "/api/sync/subscribers/me")
            .with_status(405)
            .with_body("Method Not Allowed")
            .create_async()
            .await;
        let api = ApiClient::new(&srv.url(), "vsk_test").unwrap();
        let last_seen = DateTime::parse_from_rfc3339("2026-08-02T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let out = api
            .patch_self_heartbeat(last_seen, None, None)
            .await
            .expect("405 is tolerated, not an error");
        assert_eq!(
            out,
            HeartbeatOutcome::Unsupported,
            "405 must map to Unsupported so the caller keeps beating"
        );
    }

    // --- R7b base_seq daemon leg (THESEUS AR-002, TKT-166e1c07) ---

    /// R1: the daemon DECLARES base_seq on the wire of EVERY push/delete. A
    /// known lineage serializes the integer; an unknown lineage serializes
    /// explicit `null` (so the absence of a lineage is still declared). Fails on
    /// pre-R7b code where `PushRequest` has no `base_seq` field at all.
    #[test]
    fn push_request_serializes_base_seq() {
        let with_seq = PushRequest {
            device_id: "dev",
            path: "01_Notes/x.md",
            content_b64: "eA==",
            base_hash: "abc",
            base_seq: Some(4242),
            action: PushApiAction::Modify,
        };
        let json = serde_json::to_string(&with_seq).unwrap();
        assert!(
            json.contains(r#""base_seq":4242"#),
            "base_seq must be declared on the wire, got: {json}"
        );

        let unknown = PushRequest {
            device_id: "dev",
            path: "01_Notes/x.md",
            content_b64: "",
            base_hash: "",
            base_seq: None,
            action: PushApiAction::Delete,
        };
        let json = serde_json::to_string(&unknown).unwrap();
        assert!(
            json.contains(r#""base_seq":null"#),
            "unknown lineage must serialize explicit null (declared on delete too), got: {json}"
        );
    }

    /// R3 source + R5 back-compat: NotePayload captures the server's change_seq
    /// (the observed-seq authority for the pull leg) when present, and degrades
    /// to None (never a decode error) when a pre-R7b server omits it. Fails on
    /// pre-R7b code where NotePayload has no `change_seq` field.
    #[test]
    fn note_payload_captures_change_seq_and_tolerates_absence() {
        let with_seq = r#"{
            "path":"01_Notes/x.md","frontmatter":{},"body":"b","sha256":"aa",
            "modified":null,"file_mtime":null,"created":null,"change_seq":9012
        }"#;
        let p: NotePayload = serde_json::from_str(with_seq).unwrap();
        assert_eq!(p.change_seq, Some(9012));

        // Pre-R7b server: field absent entirely -> None, no decode error (R5).
        let legacy = r#"{"path":"01_Notes/x.md","frontmatter":{},"body":"b","sha256":"aa"}"#;
        let p: NotePayload = serde_json::from_str(legacy).unwrap();
        assert_eq!(p.change_seq, None);
    }

    /// R5: a push RESPONSE from a server that omits server_seq (flag off /
    /// pre-R7b) still deserializes cleanly with server_seq == None, so the
    /// daemon degrades without error spam and simply records no observation.
    #[test]
    fn push_response_without_server_seq_degrades() {
        let body = r#"{"status":"accepted","seq":1,"content_hash":"aa","server_hash":"aa","merged_content":null,"message":null}"#;
        let r: PushResponse = serde_json::from_str(body).unwrap();
        assert_eq!(r.server_seq, None);
        assert_eq!(r.status, PushStatus::Accepted);
    }
}
