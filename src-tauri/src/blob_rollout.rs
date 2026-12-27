//! TKT-dfbd1580: the daemon side of the rollout state (Amendment A-02
//! sections 1.3 and 2, Amendment A-04 rule A04-9.4).
//!
//! * [`permits`]: the one (role, state, verb) table (A02-1.19, A02-1.20).
//! * [`parse_rollout`]: a strict read of `GET /api/sync/rollout/state`.
//!   Every doubt is an error, and an error means `off` for every role.
//! * [`EpochGate`]: the last-seen epoch, persisted so that a restart cannot
//!   adopt a lower one by itself, and the operator's `accept-epoch` exit.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::blob_filter::{field, parse_strict, Json};
use crate::state_io::{NotCommitted, StateDir, StateFile};

/// A02-1.2: the ordered state set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum RolloutState {
    Off,
    Observe,
    Canary,
    Additive,
    Updates,
    Deletes,
}

impl RolloutState {
    pub const ALL: [RolloutState; 6] = [
        RolloutState::Off,
        RolloutState::Observe,
        RolloutState::Canary,
        RolloutState::Additive,
        RolloutState::Updates,
        RolloutState::Deletes,
    ];

    pub fn label(self) -> &'static str {
        match self {
            RolloutState::Off => "off",
            RolloutState::Observe => "observe",
            RolloutState::Canary => "canary",
            RolloutState::Additive => "additive",
            RolloutState::Updates => "updates",
            RolloutState::Deletes => "deletes",
        }
    }

    fn from_label(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|v| v.label() == s)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Publisher,
    Recipient,
    Hub,
}

impl Role {
    fn label(self) -> &'static str {
        match self {
            Role::Publisher => "publisher",
            Role::Recipient => "recipient",
            Role::Hub => "hub",
        }
    }

    fn from_label(s: &str) -> Option<Self> {
        [Role::Publisher, Role::Recipient, Role::Hub]
            .into_iter()
            .find(|r| r.label() == s)
    }
}

/// A02-1.3: every blob-lane action is exactly one of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    Classify,
    Upload,
    RefCreate,
    RefRevise,
    RefTombstone,
    Receive,
    Fetch,
    Create,
    Replace,
    Delete,
}

/// A02-1.19: may `role` do `verb` in `state`? The table holds the lowest
/// state at which a verb enters a role's column, so the sets are cumulative
/// by construction (A02-1.20) and `canary` equals `additive` (A02-1.21).
/// `None` = the verb is not in that role's column at any state.
pub fn permits(role: Role, state: RolloutState, verb: Verb) -> bool {
    use RolloutState::{Canary, Deletes, Observe, Updates};
    let enters = match (role, verb) {
        (Role::Publisher | Role::Hub, Verb::Classify) => Some(Observe),
        (Role::Publisher, Verb::Upload | Verb::RefCreate) => Some(Canary),
        (Role::Publisher, Verb::RefRevise) => Some(Updates),
        (Role::Publisher, Verb::RefTombstone) => Some(Deletes),
        (Role::Recipient, Verb::Receive | Verb::Fetch) => Some(Canary),
        (Role::Recipient | Role::Hub, Verb::Create) => Some(Canary),
        (Role::Recipient | Role::Hub, Verb::Replace) => Some(Updates),
        (Role::Recipient | Role::Hub, Verb::Delete) => Some(Deletes),
        _ => None,
    };
    enters.is_some_and(|e| state >= e)
}

// ---------------------------------------------------------------------------
// GET /api/sync/rollout/state
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolloutRow {
    pub role: Role,
    /// `""` (the whole vault) or a directory prefix ending in `/`.
    pub path_root: String,
    pub state: RolloutState,
}

/// One valid answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolloutView {
    pub epoch: u64,
    /// `None` when the server has no active policy version (JSON `null`).
    pub policy_version: Option<u64>,
    pub rows: Vec<RolloutRow>,
}

impl RolloutView {
    /// The state of `role` for `path`: the entry with the LONGEST `path_root`
    /// that contains it, `off` when none does. Each entry is the server's own
    /// A02-2.2 answer AT that root (the minimum over the scoped rows there, or
    /// the default), and the rows that match a path are exactly those that match
    /// the longest listed root, so no row is overridden here (A02-2.3). Taking
    /// the minimum over the entries would hold a canary folder at the `observe`
    /// default (A02-2.6). Two entries for one root: the lower state.
    pub fn resolve(&self, role: Role, path: &str) -> RolloutState {
        self.rows
            .iter()
            // `path_root` ends in `/`, so a prefix match is a component match.
            .filter(|r| r.role == role && path.starts_with(r.path_root.as_str()))
            .max_by_key(|r| (r.path_root.len(), std::cmp::Reverse(r.state)))
            .map_or(RolloutState::Off, |r| r.state)
    }

    /// The highest state any row gives `role`: is there anything to do at all?
    pub fn highest(&self, role: Role) -> RolloutState {
        self.rows
            .iter()
            .filter(|r| r.role == role)
            .map(|r| r.state)
            .max()
            .unwrap_or(RolloutState::Off)
    }
}

/// A04-9.4: any non-200, unparseable body, missing field or unknown state is
/// an error, and the caller treats every role and path as `off`. The error
/// text names the check. Additional keys are tolerated (additive wire).
pub fn parse_rollout(status: u16, body: &[u8], own_sub: &str) -> Result<RolloutView, String> {
    if status != 200 {
        return Err(format!("status {status}"));
    }
    let Ok(Json::Obj(o)) = parse_strict(body) else {
        return Err("not one strict JSON object".into());
    };
    let need = |k: &str| field(&o, k).ok_or_else(|| format!("missing {k}"));
    let int = |k: &str, null_ok: bool| match need(k)? {
        Json::Int(v) => u64::try_from(*v)
            .map(Some)
            .map_err(|_| format!("{k} out of range")),
        Json::Null if null_ok => Ok(None),
        _ => Err(format!("{k} is not an integer")),
    };
    match need("subject")? {
        Json::Str(s) if s == own_sub => {}
        _ => return Err("subject is not this subscriber".into()),
    }
    let epoch = int("rollout_epoch", false)?.ok_or("rollout_epoch is null")?;
    let policy_version = int("policy_version", true)?;
    int("acked_epoch", true)?;
    if !matches!(need("reconcile_required")?, Json::Bool(_)) {
        return Err("reconcile_required is not a boolean".into());
    }
    let Json::Arr(items) = need("resolved")? else {
        return Err("resolved is not an array".into());
    };
    let mut rows = Vec::with_capacity(items.len());
    for it in items {
        let Json::Obj(r) = it else {
            return Err("resolved entry is not an object".into());
        };
        let text = |k: &str| match field(r, k) {
            Some(Json::Str(s)) => Ok(s.as_str()),
            _ => Err(format!("resolved entry: missing or bad {k}")),
        };
        let path_root = text("path_root")?;
        if !path_root.is_empty() && (!path_root.ends_with('/') || path_root.starts_with('/')) {
            return Err("resolved entry: path_root is not a directory prefix".into());
        }
        rows.push(RolloutRow {
            role: Role::from_label(text("role")?).ok_or("unknown role")?,
            path_root: path_root.to_string(),
            state: RolloutState::from_label(text("state")?).ok_or("unknown state")?,
        });
    }
    Ok(RolloutView {
        epoch,
        policy_version,
        rows,
    })
}

// ---------------------------------------------------------------------------
// The epoch gate (A04-9.4)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Persisted {
    last_seen_epoch: Option<u64>,
    /// The current regression has been paged.
    epoch_paged: bool,
    /// The current filter `failed_closed` episode has been paged.
    filter_paged: bool,
}

/// What one served epoch means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EpochVerdict {
    /// Equal to or above the last seen one, and recorded.
    Current,
    /// Lower than the last seen one: every role is `off`. `page` is true
    /// exactly once per regression.
    Regressed { last_seen: u64, page: bool },
    /// The record could not be written, so a restart could adopt a lower
    /// epoch unseen: treated as `off`.
    NotPersisted,
}

/// The persisted last-seen epoch and the once-only page marks.
#[derive(Debug)]
pub struct EpochGate {
    sd: Arc<StateDir>,
    p: Persisted,
}

impl EpochGate {
    /// An absent record is a first run. A record that exists but cannot be
    /// read or parsed counts as "every epoch is lower" (`u64::MAX`), so only
    /// the operator's command gets out of it.
    pub fn load(sd: &Arc<StateDir>) -> Self {
        let lost = || Persisted {
            last_seen_epoch: Some(u64::MAX),
            ..Persisted::default()
        };
        let p = match sd.read(StateFile::BlobRollout) {
            Ok(None) => Persisted::default(),
            Ok(Some(b)) => serde_json::from_slice(&b).unwrap_or_else(|_| lost()),
            Err(_) => lost(),
        };
        Self {
            sd: Arc::clone(sd),
            p,
        }
    }

    /// Write `next`, then adopt it. A failed write adopts nothing.
    fn commit(&mut self, next: Persisted) -> bool {
        if next == self.p {
            return true;
        }
        let ok = serde_json::to_vec(&next)
            .is_ok_and(|b| self.sd.replace_atomic(StateFile::BlobRollout, &b).is_ok());
        if ok {
            self.p = next;
        } else {
            tracing::warn!("rollout: the last-seen epoch record could not be written");
        }
        ok
    }

    pub fn last_seen(&self) -> Option<u64> {
        self.p.last_seen_epoch
    }

    /// Fold one served epoch in. Never lowers the last-seen epoch.
    pub fn observe(&mut self, served: u64) -> EpochVerdict {
        let mut next = self.p.clone();
        match self.p.last_seen_epoch {
            Some(last_seen) if served < last_seen => {
                let page = !self.p.epoch_paged;
                next.epoch_paged = true;
                if !self.commit(next) {
                    // Still pages once in this process.
                    self.p.epoch_paged = true;
                }
                EpochVerdict::Regressed { last_seen, page }
            }
            _ => {
                next.last_seen_epoch = Some(served);
                next.epoch_paged = false;
                if self.commit(next) {
                    EpochVerdict::Current
                } else {
                    EpochVerdict::NotPersisted
                }
            }
        }
    }

    /// The operator's `accept-epoch <n>`: valid only during a regression and
    /// only for the epoch the server serves right now. Returns true iff the
    /// last-seen epoch was set to `n`.
    ///
    /// A04-9.4 also abandons every held token and runs the A-02 section 3.5
    /// reconciliation before a destructive action. This build holds no token
    /// and has no destructive blob action; the token PR must add both HERE.
    pub fn accept(&mut self, n: u64, served: u64) -> bool {
        if n != served || self.p.last_seen_epoch.is_none_or(|last| served >= last) {
            return false;
        }
        self.commit(Persisted {
            last_seen_epoch: Some(n),
            epoch_paged: false,
            ..self.p.clone()
        })
    }

    /// True exactly once per `failed_closed` episode of the filter (A04-9.2).
    pub fn should_page_filter(&mut self) -> bool {
        if self.p.filter_paged {
            return false;
        }
        let next = Persisted {
            filter_paged: true,
            ..self.p.clone()
        };
        if !self.commit(next) {
            self.p.filter_paged = true;
        }
        true
    }

    /// The filter is valid again: the next failure is a new episode.
    pub fn filter_recovered(&mut self) {
        self.commit(Persisted {
            filter_paged: false,
            ..self.p.clone()
        });
    }
}

/// Leave `n` for the running daemon, which checks it against the epoch the
/// server serves at its next read.
pub fn write_accept_request(sd: &StateDir, n: u64) -> Result<(), NotCommitted> {
    sd.replace_atomic(StateFile::BlobAcceptEpoch, format!("{n}\n").as_bytes())
        .map(|_| ())
}

/// The pending request, if a well-formed one exists.
pub fn read_accept_request(sd: &StateDir) -> Option<u64> {
    let b = sd.read(StateFile::BlobAcceptEpoch).ok()??;
    std::str::from_utf8(&b).ok()?.trim().parse().ok()
}

/// Remove the request, used or refused.
pub fn clear_accept_request(sd: &StateDir) {
    if let Err(e) = sd.remove(StateFile::BlobAcceptEpoch) {
        tracing::warn!(error = %e, "rollout: the accept-epoch request could not be removed");
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use tempfile::TempDir;
    use RolloutState::*;
    use Verb::*;

    const VERBS: [Verb; 10] = [
        Classify,
        Upload,
        RefCreate,
        RefRevise,
        RefTombstone,
        Receive,
        Fetch,
        Create,
        Replace,
        Verb::Delete,
    ];
    const ROLES: [Role; 3] = [Role::Publisher, Role::Recipient, Role::Hub];

    /// A02-1.20 required test: every (role, state, verb) triple against the
    /// text's table, written out here as literal sets.
    #[test]
    fn a02_1_20_every_triple_matches_the_table() {
        let del = Verb::Delete;
        let want = |role: Role, s: RolloutState| -> Vec<Verb> {
            match (role, s) {
                (_, Off) | (Role::Recipient, Observe) => vec![],
                (Role::Publisher | Role::Hub, Observe) => vec![Classify],
                (Role::Publisher, Canary | Additive) => vec![Classify, Upload, RefCreate],
                (Role::Publisher, Updates) => vec![Classify, Upload, RefCreate, RefRevise],
                (Role::Publisher, Deletes) => {
                    vec![Classify, Upload, RefCreate, RefRevise, RefTombstone]
                }
                (Role::Recipient, Canary | Additive) => vec![Receive, Fetch, Create],
                (Role::Recipient, Updates) => vec![Receive, Fetch, Create, Replace],
                (Role::Recipient, Deletes) => vec![Receive, Fetch, Create, Replace, del],
                (Role::Hub, Canary | Additive) => vec![Classify, Create],
                (Role::Hub, Updates) => vec![Classify, Create, Replace],
                (Role::Hub, Deletes) => vec![Classify, Create, Replace, del],
            }
        };
        for role in ROLES {
            for (i, s) in RolloutState::ALL.into_iter().enumerate() {
                for v in VERBS {
                    let got = permits(role, s, v);
                    assert_eq!(got, want(role, s).contains(&v), "{role:?} {s:?} {v:?}");
                    // Act(role, s) is a subset of Act(role, t) for s < t.
                    for t in &RolloutState::ALL[i..] {
                        assert!(!got || permits(role, *t, v), "{role:?} {s:?}<{t:?} {v:?}");
                    }
                }
            }
        }
    }

    fn body(epoch: &str, resolved: &str) -> String {
        format!(
            r#"{{"subject":"sub-1","rollout_epoch":{epoch},"policy_version":7,"acked_epoch":1,"reconcile_required":false,"resolved":{resolved}}}"#
        )
    }

    const OBSERVE: &str = r#"[{"role":"publisher","path_root":"","state":"observe"}]"#;

    fn parse(b: &str) -> Result<RolloutView, String> {
        parse_rollout(200, b.as_bytes(), "sub-1")
    }

    #[test]
    fn a04_9_4_a_valid_answer_parses() {
        let v = parse(&body("1042", OBSERVE)).unwrap();
        assert_eq!((v.epoch, v.policy_version), (1042, Some(7)));
        assert_eq!(v.resolve(Role::Publisher, "a/b.png"), Observe);
        assert_eq!(v.resolve(Role::Recipient, "a/b.png"), Off);
        assert_eq!(v.highest(Role::Publisher), Observe);
        // Additive keys are tolerated; a null policy version is "none".
        let b = body("1", OBSERVE).replacen('{', r#"{"new":1,"#, 1);
        assert!(parse(&b).is_ok());
        let b = body("1", OBSERVE).replace(r#""policy_version":7"#, r#""policy_version":null"#);
        assert_eq!(parse(&b).unwrap().policy_version, None);
    }

    #[test]
    fn a04_9_4_every_doubtful_answer_is_refused() {
        let good = body("5", OBSERVE);
        for status in [0, 204, 404, 409, 500, 503] {
            assert!(parse_rollout(status, good.as_bytes(), "sub-1").is_err());
        }
        assert!(parse_rollout(200, good.as_bytes(), "sub-2").is_err());
        for key in [
            "subject",
            "rollout_epoch",
            "policy_version",
            "acked_epoch",
            "reconcile_required",
            "resolved",
        ] {
            let b = good.replace(&format!("\"{key}\":"), &format!("\"x_{key}\":"));
            assert!(parse(&b).is_err(), "missing {key}");
        }
        for bad in [
            "".to_string(),
            "[]".to_string(),
            format!("{good}x"),
            body("-1", OBSERVE),
            body("1.0", OBSERVE),
            body("null", OBSERVE),
            body("\"5\"", OBSERVE),
            body("5", "{}"),
            body("5", "[1]"),
            body("5", r#"[{"role":"publisher","path_root":""}]"#),
            body("5", &OBSERVE.replace("observe", "Observe")),
            body("5", &OBSERVE.replace("observe", "everything")),
            body("5", &OBSERVE.replace("publisher", "owner")),
            body(
                "5",
                &OBSERVE.replace(r#""path_root":"""#, r#""path_root":"a""#),
            ),
            body(
                "5",
                &OBSERVE.replace(r#""path_root":"""#, r#""path_root":"/""#),
            ),
            good.replacen('{', r#"{"rollout_epoch":9,"#, 1),
        ] {
            assert!(parse(&bad).is_err(), "{bad}");
        }
    }

    /// A02-2.1 component boundary; the longest listed root decides.
    #[test]
    fn a02_2_1_rows_match_on_a_component_boundary_and_the_longest_root_decides() {
        let v = parse(&body(
            "5",
            r#"[{"role":"publisher","path_root":"","state":"canary"},{"role":"publisher","path_root":"a/b/","state":"off"}]"#,
        ))
        .unwrap();
        assert_eq!(v.resolve(Role::Publisher, "a/b/c.png"), Off);
        assert_eq!(v.resolve(Role::Publisher, "a/bc.png"), Canary);
        assert_eq!(v.highest(Role::Publisher), Canary);
        let none = parse(&body("5", "[]")).unwrap();
        assert_eq!(none.resolve(Role::Publisher, "a.png"), Off);
    }

    /// A02-2.6: the defaults stay `observe` and only the canary folder is open.
    #[test]
    fn a02_2_6_a_canary_folder_is_open_under_an_observe_default() {
        let v = parse(&body(
            "5",
            r#"[{"role":"publisher","path_root":"","state":"observe"},{"role":"publisher","path_root":"_synctest/nonmd/","state":"canary"}]"#,
        ))
        .unwrap();
        assert_eq!(v.resolve(Role::Publisher, "_synctest/nonmd/x.png"), Canary);
        assert_eq!(v.resolve(Role::Publisher, "_synctest/y.png"), Observe);
        assert_eq!(v.resolve(Role::Recipient, "_synctest/nonmd/x.png"), Off);
    }

    // ---- A04-9.4: the epoch gate --------------------------------------------

    /// AR8-009, daemon half: a lower epoch is never adopted, pages once with
    /// both values, survives a restart, and ends only by the command naming
    /// the served epoch. Mutation control: adopting the lower epoch makes the
    /// second `observe` return `Current`.
    #[test]
    fn a04_9_4_a_regressed_epoch_waits_for_the_operator() {
        let d = TempDir::new().unwrap();
        let sd = StateDir::for_test(d.path());
        let mut g = EpochGate::load(&sd);
        assert_eq!(g.observe(10), EpochVerdict::Current);
        assert_eq!(g.observe(12), EpochVerdict::Current);
        let regressed = |page| EpochVerdict::Regressed {
            last_seen: 12,
            page,
        };
        assert_eq!(g.observe(5), regressed(true));
        assert_eq!(g.observe(6), regressed(false), "one page per regression");
        let mut g = EpochGate::load(&sd);
        assert_eq!(g.last_seen(), Some(12));
        assert_eq!(g.observe(6), regressed(false), "a restart adopts nothing");
        assert!(!g.accept(5, 6), "must name the current epoch");
        assert_eq!(g.observe(6), regressed(false));
        assert!(g.accept(6, 6));
        assert_eq!(g.observe(6), EpochVerdict::Current);
        assert_eq!(g.observe(7), EpochVerdict::Current);
        assert_eq!(
            g.observe(6),
            EpochVerdict::Regressed {
                last_seen: 7,
                page: true
            }
        );
    }

    #[test]
    fn a04_9_4_accept_outside_a_regression_changes_nothing() {
        let d = TempDir::new().unwrap();
        let sd = StateDir::for_test(d.path());
        let mut g = EpochGate::load(&sd);
        assert!(!g.accept(3, 3), "first run");
        g.observe(10);
        assert!(!g.accept(10, 10));
        assert!(!g.accept(11, 11));
        assert_eq!(g.last_seen(), Some(10));
    }

    #[test]
    fn a04_9_4_a_corrupt_record_adopts_nothing_by_itself() {
        let d = TempDir::new().unwrap();
        let sd = StateDir::for_test(d.path());
        let _ = sd.replace_atomic(StateFile::BlobRollout, b"{torn").unwrap();
        let mut g = EpochGate::load(&sd);
        assert_eq!(
            g.observe(5),
            EpochVerdict::Regressed {
                last_seen: u64::MAX,
                page: true
            }
        );
        assert!(g.accept(5, 5));
        assert_eq!(EpochGate::load(&sd).last_seen(), Some(5));
    }

    #[test]
    fn a04_9_2_one_filter_page_per_episode_across_restarts() {
        let d = TempDir::new().unwrap();
        let sd = StateDir::for_test(d.path());
        let mut g = EpochGate::load(&sd);
        g.filter_recovered();
        assert!(g.should_page_filter());
        assert!(!g.should_page_filter());
        assert!(!EpochGate::load(&sd).should_page_filter());
        g.filter_recovered();
        assert!(g.should_page_filter());
    }

    #[test]
    fn a04_9_4_the_request_file_round_trips_and_ignores_garbage() {
        let d = TempDir::new().unwrap();
        let sd = StateDir::for_test(d.path());
        assert_eq!(read_accept_request(&sd), None);
        write_accept_request(&sd, 41).unwrap();
        assert_eq!(read_accept_request(&sd), Some(41));
        clear_accept_request(&sd);
        assert_eq!(read_accept_request(&sd), None);
        let _ = sd
            .replace_atomic(StateFile::BlobAcceptEpoch, b"-3")
            .unwrap();
        assert_eq!(read_accept_request(&sd), None);
    }
}
