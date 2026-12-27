//! TKT-dfbd1580, Amendment A-02 section 8: the ONE carriage classifier (C1).
//!
//! [`classify`] is pure: path, `lstat` kind and size, and a filter compiled
//! from the SERVED rules ([`CompiledFilter`]). It holds no list of its own
//! (A02-8.8): with no filter it puts nothing into the blob lane (A02-8.9).
//! The precedence of A02-8.2 is the order of the statements in [`classify`].
//!
//! ## The rule grammar (PROPOSED, version 1)
//!
//! A-02 and A-04 leave the rule object to the WP-2 rulebook (A02-8.14,
//! A04-9.1a (b)), which has not shipped. [`GrammarV1`] is this build's reading:
//! each rule is an object with exactly the keys `class` and `pattern`, both
//! strings, `class` one of `credential`, `phi`, `protected-pending`, `junk`,
//! `include`, `exec-deny`. Anything else is invalid and the filter fails
//! closed (A04-9.1 (e)), so a server that ships another shape carries nothing.
//!
//! A filter that lacks what every resolution must contain also fails closed
//! instead of being patched with a compiled-in copy: the non-removable junk
//! entries (A02-8.6, A04-3.4), the exec-deny list of A02-8.2 step 8, and at
//! least one `credential` and one `phi` rule. The check probes behaviour, not
//! spelling, so an equivalent pattern form passes.

use std::sync::Arc;

use unicode_normalization::UnicodeNormalization;

use crate::blob_filter::{Json, RuleGrammar};

/// A02-8.2 step 9 (E18): strictly above this is Drop(`size`); equality passes.
pub const MAX_BLOB_BYTES: u64 = 512 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Globs (contract section 6 as amended by A02-8.11, A02-8.12)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GlobKind {
    /// No `/`: any single component matches.
    AnyComponent,
    /// `DIR/**`: a consecutive component run, with at least one component
    /// after it.
    Under,
    /// Any other pattern with `/`: the path's trailing components.
    Suffix,
}

/// One compiled pattern. Metacharacters are `*` and `?` only, neither
/// crosses `/`, and matching is case-sensitive.
#[derive(Debug, Clone)]
pub struct Glob {
    raw: Arc<str>,
    comps: Vec<Vec<char>>,
    kind: GlobKind,
}

impl Glob {
    /// Compile `pattern`, or say why it is not in the grammar.
    pub fn parse(pattern: &str) -> Result<Self, String> {
        if pattern.is_empty() || pattern.contains('\0') {
            return Err("empty pattern or NUL".into());
        }
        // A02-8.11: rejected, never interpreted.
        if let Some(c) = pattern
            .chars()
            .find(|c| matches!(c, '[' | ']' | '{' | '}' | '\\'))
        {
            return Err(format!("metacharacter {c:?} is not in the grammar"));
        }
        let (body, kind) = match pattern.strip_suffix("/**") {
            Some(dir) => (dir, GlobKind::Under),
            None if pattern.contains('/') => (pattern, GlobKind::Suffix),
            None => (pattern, GlobKind::AnyComponent),
        };
        // A02-8.12: `**` only as the trailing component.
        if body.contains("**") {
            return Err("`**` is allowed only as the trailing component".into());
        }
        if body.split('/').any(|c| matches!(c, "" | "." | "..")) {
            return Err("empty, `.` or `..` component".into());
        }
        Ok(Self {
            raw: Arc::from(pattern),
            comps: body.split('/').map(|c| c.chars().collect()).collect(),
            kind,
        })
    }

    fn matches(&self, path: &[Vec<char>]) -> bool {
        let n = self.comps.len();
        let run = |start: usize| {
            self.comps
                .iter()
                .zip(&path[start..start + n])
                .all(|(p, c)| wildcard(p, c))
        };
        match self.kind {
            GlobKind::AnyComponent => path.iter().any(|c| wildcard(&self.comps[0], c)),
            GlobKind::Suffix => path.len() >= n && run(path.len() - n),
            // `start + n < len` leaves at least one component after the run.
            GlobKind::Under => (0..path.len())
                .take_while(|start| start + n < path.len())
                .any(run),
        }
    }
}

/// Whole-component match of `*` (any run, also empty) and `?` (one character).
fn wildcard(pat: &[char], text: &[char]) -> bool {
    let (mut p, mut t) = (0, 0);
    // The last `*` seen: (its position, the text position it is tried from).
    let mut star: Option<(usize, usize)> = None;
    while t < text.len() {
        if p < pat.len() && pat[p] == '*' {
            star = Some((p, t));
            p += 1;
        } else if p < pat.len() && (pat[p] == '?' || pat[p] == text[t]) {
            p += 1;
            t += 1;
        } else if let Some((sp, st)) = star {
            star = Some((sp, st + 1));
            p = sp + 1;
            t = st + 1;
        } else {
            return false;
        }
    }
    pat[p..].iter().all(|c| *c == '*')
}

fn split_path(path: &str) -> Vec<Vec<char>> {
    path.split('/').map(|c| c.chars().collect()).collect()
}

// ---------------------------------------------------------------------------
// The compiled filter and its grammar
// ---------------------------------------------------------------------------

/// The rule classes of A02-8.2 steps 3-8.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleClass {
    Credential,
    Phi,
    ProtectedPending,
    Junk,
    Include,
    ExecDeny,
}

impl RuleClass {
    /// The wire name.
    pub fn label(self) -> &'static str {
        match self {
            RuleClass::Credential => "credential",
            RuleClass::Phi => "phi",
            RuleClass::ProtectedPending => "protected-pending",
            RuleClass::Junk => "junk",
            RuleClass::Include => "include",
            RuleClass::ExecDeny => "exec-deny",
        }
    }

    fn from_label(s: &str) -> Option<Self> {
        [
            RuleClass::Credential,
            RuleClass::Phi,
            RuleClass::ProtectedPending,
            RuleClass::Junk,
            RuleClass::Include,
            RuleClass::ExecDeny,
        ]
        .into_iter()
        .find(|c| c.label() == s)
    }
}

/// Paths every resolved filter must junk (A02-8.6; the last one A04-3.4).
const MUST_BE_JUNK: &[&str] = &[
    ".sync-tmp/p",
    ".nexus-trash/p",
    ".git",
    ".git/p",
    "a/.git",
    "a/.git/p",
    ".lattice-sync",
    ".lattice-sync/p",
    "a/.lattice-sync",
    "a/.lattice-sync/p",
    "node_modules",
    "node_modules/p",
    "a/node_modules",
    "a/node_modules/p",
    "harness-memory",
    "harness-memory/p",
    "a/harness-memory",
    "a/harness-memory/p",
    "p.conflict-from-h-1.bin",
    "a/p.conflict-from-h-1.bin",
    "p.nexus-unfetched",
    "a/p.nexus-unfetched",
];

/// Paths every resolved filter must exec-deny (A02-8.2 step 8).
const MUST_BE_EXEC_DENIED: &[&str] = &[
    "a/p.exe",
    "a/p.dll",
    "a/p.so",
    "a/p.dylib",
    "a/p.msi",
    "a/p.AppImage",
    "p.app/p",
    "a/p.app/p",
    "a/p.bat",
    "a/p.cmd",
    "a/p.ps1",
];

/// The served rules, compiled. Built only from a filter that passed
/// `blob_filter::evaluate`, or (in tests) from rule values directly.
#[derive(Debug, Clone)]
pub struct CompiledFilter {
    rules: Vec<(RuleClass, Glob)>,
}

impl CompiledFilter {
    /// Compile `rules` under grammar version 1. `Err` on any rule outside
    /// the grammar and on any missing mandatory behaviour (module docs).
    pub fn compile(rules: &[Json]) -> Result<Self, String> {
        let mut out = Vec::with_capacity(rules.len());
        for (i, r) in rules.iter().enumerate() {
            let Json::Obj(entries) = r else {
                return Err(format!("rule {i}: not an object"));
            };
            let (mut class, mut pattern) = (None, None);
            for (k, v) in entries {
                match (k.as_str(), v) {
                    ("class", Json::Str(s)) => {
                        class = Some(
                            RuleClass::from_label(s)
                                .ok_or_else(|| format!("rule {i}: unknown class {s:?}"))?,
                        );
                    }
                    ("pattern", Json::Str(s)) => {
                        pattern = Some(Glob::parse(s).map_err(|e| format!("rule {i}: {e}"))?);
                    }
                    _ => return Err(format!("rule {i}: unknown key or bad value for {k:?}")),
                }
            }
            match (class, pattern) {
                (Some(c), Some(p)) => out.push((c, p)),
                _ => return Err(format!("rule {i}: `class` and `pattern` are both required")),
            }
        }
        let f = Self { rules: out };
        for (class, probes) in [
            (RuleClass::Junk, MUST_BE_JUNK),
            (RuleClass::ExecDeny, MUST_BE_EXEC_DENIED),
        ] {
            for p in probes {
                if f.first_match(class, &split_path(p)).is_none() {
                    return Err(format!(
                        "no {} rule covers the mandatory shape {p:?}",
                        class.label()
                    ));
                }
            }
        }
        for class in [RuleClass::Credential, RuleClass::Phi] {
            if !f.rules.iter().any(|(c, _)| *c == class) {
                return Err(format!("no {} rule at all", class.label()));
            }
        }
        Ok(f)
    }

    /// Does any rule of `class` match `path` as given, composed or
    /// decomposed? The observe manifest's own check of its carried list,
    /// independent of the precedence in [`classify`].
    pub fn hits(&self, class: RuleClass, path: &str) -> bool {
        let forms = [
            path.to_string(),
            path.nfc().collect::<String>(),
            path.nfd().collect::<String>(),
        ];
        forms
            .iter()
            .any(|p| self.first_match(class, &split_path(p)).is_some())
    }

    fn first_match(&self, class: RuleClass, comps: &[Vec<char>]) -> Option<Arc<str>> {
        self.rules
            .iter()
            .find(|(c, g)| *c == class && g.matches(comps))
            .map(|(_, g)| Arc::clone(&g.raw))
    }
}

/// The rule grammar this build implements (module docs).
#[derive(Debug, Clone, Copy)]
pub struct GrammarV1;

impl RuleGrammar for GrammarV1 {
    fn grammar_version(&self) -> i128 {
        1
    }
    fn check_rules(&self, rules: &[Json]) -> Result<(), String> {
        CompiledFilter::compile(rules).map(|_| ())
    }
}

// ---------------------------------------------------------------------------
// classify (A02-8.2)
// ---------------------------------------------------------------------------

/// What `lstat` (no-follow) says the path is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileKind {
    Regular,
    /// Symlink, directory, FIFO, socket or device.
    Other,
}

/// Why a path is not carried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DropReason {
    /// Step 1: NUL, empty, absolute, `..`, `.` or an empty component.
    Containment,
    /// Step 1: not a regular file.
    Special,
    /// A02-8.9 / A04-9.2: no valid filter, so nothing enters the blob lane.
    FailedClosed,
    /// Steps 3-6 and 8.
    Rule { class: RuleClass, pattern: Arc<str> },
    /// Step 9.
    Size,
}

impl DropReason {
    /// The per-rule counter key (A02-8.5). A credential or PHI rule is named
    /// by class only: its pattern can itself name a person or a secret.
    pub fn counter_key(&self) -> String {
        match self {
            DropReason::Containment => "containment".into(),
            DropReason::Special => "special".into(),
            DropReason::FailedClosed => "failed_closed".into(),
            DropReason::Rule { class, pattern } => match class {
                RuleClass::Credential | RuleClass::Phi => class.label().into(),
                _ => format!("{}:{pattern}", class.label()),
            },
            DropReason::Size => "size".into(),
        }
    }

    /// The matched rule class, if a rule decided.
    pub fn class(&self) -> Option<RuleClass> {
        match self {
            DropReason::Rule { class, .. } => Some(*class),
            _ => None,
        }
    }
}

/// The carriage decision for one path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// `.md` / `.canvas`: the existing note lane's own filter decides.
    TextLane,
    BlobLane,
    Drop(DropReason),
}

/// A02-8.2, first decision wins. `path` is vault-relative with forward
/// slashes, exactly as it would be pushed. The text split is case-SENSITIVE,
/// as the text states it; see [`crate::blob_filter::is_text_lane`] for the
/// shipped, case-insensitive note gate. A caller must not route a path the
/// note lane still owns.
pub fn classify(
    path: &str,
    kind: FileKind,
    size_bytes: u64,
    filter: Option<&CompiledFilter>,
) -> Decision {
    // 1. containment / special.
    if path.contains('\0') || path.split('/').any(|c| matches!(c, "" | "." | "..")) {
        return Decision::Drop(DropReason::Containment);
    }
    if kind != FileKind::Regular {
        return Decision::Drop(DropReason::Special);
    }
    // 2. text-lane split.
    if path.ends_with(".md") || path.ends_with(".canvas") {
        return Decision::TextLane;
    }
    let Some(f) = filter else {
        return Decision::Drop(DropReason::FailedClosed);
    };
    let comps = split_path(path);
    let hit = |class: RuleClass| {
        f.first_match(class, &comps)
            .map(|pattern| Decision::Drop(DropReason::Rule { class, pattern }))
    };
    // 3-6. credential, PHI, protected-pending, junk: nothing lifts these.
    for class in [
        RuleClass::Credential,
        RuleClass::Phi,
        RuleClass::ProtectedPending,
        RuleClass::Junk,
    ] {
        if let Some(d) = hit(class) {
            return d;
        }
    }
    // 7-8. a named include lifts exec-deny, and only that (A02-8.4).
    if f.first_match(RuleClass::Include, &comps).is_none() {
        if let Some(d) = hit(RuleClass::ExecDeny) {
            return d;
        }
    }
    // 9. size cap; equality passes.
    if size_bytes > MAX_BLOB_BYTES {
        return Decision::Drop(DropReason::Size);
    }
    // 10.
    Decision::BlobLane
}

/// [`classify`] for a name read from this host's disk. Paths classify
/// byte-preserving, but macOS hands back decomposed names, which a composed
/// credential or PHI pattern would miss. So the composed and decomposed
/// spellings are classified too, and a Drop of either one wins.
pub fn classify_on_disk(
    path: &str,
    kind: FileKind,
    size_bytes: u64,
    filter: Option<&CompiledFilter>,
) -> Decision {
    let raw = classify(path, kind, size_bytes, filter);
    if raw != Decision::BlobLane || path.is_ascii() {
        return raw;
    }
    let nfc: String = path.nfc().collect();
    let nfd: String = path.nfd().collect();
    for form in [nfc, nfd] {
        if form != path {
            let d = classify(&form, kind, size_bytes, filter);
            if d != Decision::BlobLane {
                return d;
            }
        }
    }
    raw
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Rule fixtures shared with the observe tests.
#[cfg(test)]
pub(crate) mod fixtures {
    /// `(class, pattern)` for a filter that satisfies every mandatory shape.
    pub(crate) fn rules() -> Vec<(&'static str, &'static str)> {
        vec![
            ("credential", ".env*"),
            ("credential", "*.pem"),
            ("credential", "*secret*"),
            ("phi", "Operation Kiah/**"),
            ("protected-pending", "surface/**"),
            ("protected-pending", "Protocols/Skills/**"),
            ("junk", ".sync-tmp/**"),
            ("junk", ".nexus-trash/**"),
            ("junk", ".git"),
            ("junk", ".lattice-sync"),
            ("junk", "node_modules"),
            ("junk", "harness-memory"),
            ("junk", "*.conflict-from-*"),
            ("junk", "*.nexus-unfetched"),
            ("junk", "*.deleted-*"),
            ("junk", "*.tmp"),
            ("include", "surface/**"),
            ("include", "Protocols/Skills/**"),
            ("exec-deny", "*.exe"),
            ("exec-deny", "*.dll"),
            ("exec-deny", "*.so"),
            ("exec-deny", "*.dylib"),
            ("exec-deny", "*.msi"),
            ("exec-deny", "*.AppImage"),
            ("exec-deny", "*.app/**"),
            ("exec-deny", "*.bat"),
            ("exec-deny", "*.cmd"),
            ("exec-deny", "*.ps1"),
        ]
    }

    /// The canonical JSON array of `rules` (keys already in byte order).
    pub(crate) fn rules_json(rules: &[(&str, &str)]) -> String {
        let items: Vec<String> = rules
            .iter()
            .map(|(c, p)| format!(r#"{{"class":"{c}","pattern":"{p}"}}"#))
            .collect();
        format!("[{}]", items.join(","))
    }

    pub(crate) fn compile(rules: &[(&str, &str)]) -> Result<super::CompiledFilter, String> {
        match crate::blob_filter::parse_strict(rules_json(rules).as_bytes()).unwrap() {
            crate::blob_filter::Json::Arr(items) => super::CompiledFilter::compile(&items),
            other => panic!("not an array: {other:?}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fixtures::{compile, rules};
    use super::*;

    fn full() -> CompiledFilter {
        compile(&rules()).unwrap()
    }

    /// The full set after WP-6 cleared both protected roots.
    fn unprotected() -> CompiledFilter {
        let r: Vec<_> = rules()
            .into_iter()
            .filter(|(c, _)| *c != "protected-pending")
            .collect();
        compile(&r).unwrap()
    }

    fn key(d: Decision) -> String {
        match d {
            Decision::TextLane => "text".into(),
            Decision::BlobLane => "blob".into(),
            Decision::Drop(r) => r.counter_key(),
        }
    }

    fn on(f: &CompiledFilter, path: &str, size: u64) -> String {
        key(classify(path, FileKind::Regular, size, Some(f)))
    }

    // ---- glob grammar -------------------------------------------------------

    #[test]
    fn a02_8_11_and_8_12_patterns_outside_the_grammar_are_rejected() {
        for p in [
            "[ab].bin",
            "a]",
            "*.{tmp,bak}",
            "a}",
            r"a\*.bin",
            "**/x",
            "a/**/b",
            "**",
            "a**",
            "/**",
            "/a",
            "a/",
            "a//b",
            "./a",
            "../a",
            "a/./b",
            "",
            "a\0",
        ] {
            assert!(Glob::parse(p).is_err(), "{p:?} must be rejected");
        }
    }

    #[test]
    fn contract_6_glob_semantics() {
        let hit = |p: &str, path: &str| Glob::parse(p).unwrap().matches(&split_path(path));
        // No slash: any single component, anchored to the whole component.
        assert!(hit("*.tmp", "a/b.tmp"));
        assert!(hit("*.tmp", "x.tmp/b.png"));
        assert!(!hit("*.tmp", "draft.tmp.png"));
        assert!(hit(".DS_Store", "a/b/.DS_Store"));
        // `DIR/**`: at least one component after the run, at any depth.
        assert!(hit(".git/**", "a/.git/config"));
        assert!(!hit(".git/**", "a/.git"));
        assert!(hit("a/b/**", "x/a/b/c"));
        assert!(!hit("a/b/**", "a/x/b/c"));
        // Any other slash pattern: the trailing components.
        assert!(hit(".obsidian/workspace*", "sub/.obsidian/workspace.json"));
        assert!(!hit(".obsidian/workspace*", "workspace.json"));
        assert!(!hit("a/b", "a/b/c"));
        // `*` and `?` never cross `/`; matching is case-sensitive.
        assert!(!hit("a*c", "a/c"));
        assert!(hit("?.png", "\u{e9}.png"));
        assert!(!hit("?.png", "ab.png"));
        assert!(!hit("*.PEM", "k.pem"));
        assert!(hit("*a*b*", "xxaxxbxx"));
        assert!(!hit("*a*b", "xxaxxbxx"));
    }

    // ---- grammar version 1 --------------------------------------------------

    #[test]
    fn a04_9_1_e_unknown_class_key_or_missing_field_is_invalid() {
        let with = |extra: &str| {
            let mut s = fixtures::rules_json(&rules());
            s.truncate(s.len() - 1);
            let s = format!("{s},{extra}]");
            match crate::blob_filter::parse_strict(s.as_bytes()).unwrap() {
                Json::Arr(items) => GrammarV1.check_rules(&items),
                _ => unreachable!(),
            }
        };
        assert!(with(r#"{"class":"junk","pattern":"*.x"}"#).is_ok());
        for bad in [
            r#"{"class":"mystery","pattern":"*.x"}"#,
            r#"{"class":"size","pattern":"*.x"}"#,
            r#"{"class":"junk","pattern":"*.x","note":"n"}"#,
            r#"{"class":"junk"}"#,
            r#"{"pattern":"*.x"}"#,
            r#"{"class":"junk","pattern":1}"#,
            r#"{"class":"junk","pattern":"[a]"}"#,
            r#""junk""#,
        ] {
            assert!(with(bad).is_err(), "{bad}");
        }
    }

    /// A02-8.6, A04-3.4, A02-8.2 step 8: remove any one mandatory rule and
    /// the filter fails closed. Mutation control: without the probes each of
    /// these compiles and carries the shape.
    #[test]
    fn a02_8_6_a_filter_without_a_mandatory_rule_fails_closed() {
        let all = rules();
        for (i, (class, pattern)) in all.iter().enumerate() {
            // The fixture has exactly one phi rule, so it is mandatory too.
            let mandatory = matches!(*class, "exec-deny" | "phi")
                || (*class == "junk" && !matches!(*pattern, "*.deleted-*" | "*.tmp"));
            let mut less = all.clone();
            less.remove(i);
            assert_eq!(compile(&less).is_err(), mandatory, "{class}:{pattern}");
        }
        for gone in ["credential", "phi"] {
            let less: Vec<_> = all.iter().copied().filter(|(c, _)| *c != gone).collect();
            assert!(compile(&less).is_err(), "no {gone} rule");
        }
        assert!(compile(&[]).is_err());
    }

    // ---- precedence (A02-8.2) -----------------------------------------------

    #[test]
    fn a02_8_2_step_1_containment_then_special() {
        let f = full();
        for p in [
            "", "/a.png", "../a.png", "a/../b", "./a", "a//b", "a/", "a\0.md",
        ] {
            assert_eq!(on(&f, p, 1), "containment", "{p:?}");
        }
        // A symlink named `*.md` is special, never text.
        assert_eq!(
            classify("n/a.md", FileKind::Other, 1, Some(&f)),
            Decision::Drop(DropReason::Special)
        );
    }

    #[test]
    fn a02_8_2_step_2_text_split_precedes_every_rule_and_is_case_sensitive() {
        let f = full();
        for p in [
            "n/a.md",
            "n/b.canvas",
            "surface/x.md",
            "a.conflict-from-h-1.md",
        ] {
            assert_eq!(on(&f, p, u64::MAX), "text", "{p}");
        }
        assert_eq!(on(&f, "n/A.MD", 1), "blob");
        // The text lane continues with no filter (A02-8.9).
        assert_eq!(
            classify("n/a.md", FileKind::Regular, 1, None),
            Decision::TextLane
        );
    }

    #[test]
    fn a02_8_9_no_filter_classifies_nothing_into_the_blob_lane() {
        for p in ["a.png", "a", "x/y.pdf", "surface/a.py"] {
            assert_eq!(
                classify(p, FileKind::Regular, 1, None),
                Decision::Drop(DropReason::FailedClosed)
            );
        }
    }

    #[test]
    fn a02_8_2_steps_3_to_6_in_order() {
        let f = full();
        // Each path also matches every LATER class named in its comment.
        // credential over phi, protected, junk, exec.
        assert_eq!(
            on(&f, "surface/Operation Kiah/node_modules/.env.exe", 1),
            "credential"
        );
        assert_eq!(on(&f, "surface/skills/media-gen/.env", 1), "credential");
        // phi over protected, junk.
        assert_eq!(on(&f, "surface/Operation Kiah/scan.tmp", 1), "phi");
        // protected over junk and exec.
        assert_eq!(
            on(&f, "surface/node_modules/x.exe", 1),
            "protected-pending:surface/**"
        );
        assert_eq!(
            on(&f, "surface/scripts/x.py", 1),
            "protected-pending:surface/**"
        );
        // junk over exec and size.
        assert_eq!(on(&f, "a/x.exe.tmp", u64::MAX), "junk:*.tmp");
        assert_eq!(on(&f, "a/node_modules/x.exe", 1), "junk:node_modules");
    }

    #[test]
    fn a02_8_4_an_include_lifts_exec_deny_and_nothing_else() {
        let f = unprotected();
        assert_eq!(on(&f, "surface/bin/x.exe", 1), "blob");
        assert_eq!(on(&f, "tools/x.exe", 1), "exec-deny:*.exe");
        assert_eq!(on(&f, "surface/.env", 1), "credential");
        assert_eq!(on(&f, "surface/Operation Kiah/a.exe", 1), "phi");
        assert_eq!(on(&f, "surface/a.tmp", 1), "junk:*.tmp");
        assert_eq!(on(&f, "surface/a.bin", MAX_BLOB_BYTES + 1), "size");
        // Protected while both rules are present: the include does not lift it.
        assert_eq!(
            on(&full(), "surface/bin/x.exe", 1),
            "protected-pending:surface/**"
        );
    }

    #[test]
    fn a02_8_2_step_8_scripts_are_carried_native_executables_are_not() {
        let f = full();
        for p in ["t/x.py", "t/x.sh", "t/x.jpg"] {
            assert_eq!(on(&f, p, 1), "blob", "{p}");
        }
        for p in ["t/x.dll", "t/X.app/Contents/Info.plist", "t/x.AppImage"] {
            assert!(on(&f, p, 1).starts_with("exec-deny:"), "{p}");
        }
    }

    #[test]
    fn a02_8_2_step_9_size_equality_passes() {
        let f = full();
        assert_eq!(on(&f, "a/x.mp4", MAX_BLOB_BYTES), "blob");
        assert_eq!(on(&f, "a/x.mp4", MAX_BLOB_BYTES + 1), "size");
    }

    #[test]
    fn a02_8_6_nested_git_worktree_and_state_dirs_are_junk() {
        let f = full();
        for p in [
            "a/repo/.git",
            "a/repo/.git/config",
            ".lattice-sync/x",
            "x/harness-memory/y.json",
            ".sync-tmp/part",
            ".nexus-trash/a.png",
            "a/photo.png.nexus-unfetched",
            "a/photo.conflict-from-link-9.png",
        ] {
            assert!(on(&f, p, 1).starts_with("junk:"), "{p}");
        }
    }

    /// A decomposed on-disk name must not slip past a composed pattern, and
    /// the other way round. Mutation control: `classify` alone says blob.
    #[test]
    fn a_name_in_either_unicode_form_meets_the_deny_rules() {
        let (nfc, nfd) = ("caf\u{e9}", "cafe\u{301}");
        for (pat, disk) in [(nfc, nfd), (nfd, nfc)] {
            let pattern = format!("{pat}/**");
            let mut r = rules();
            r.push(("phi", pattern.as_str()));
            let f = compile(&r).unwrap();
            let p = format!("{disk}/scan.png");
            assert_eq!(on(&f, &p, 1), "blob");
            assert_eq!(
                key(classify_on_disk(&p, FileKind::Regular, 1, Some(&f))),
                "phi"
            );
        }
    }

    #[test]
    fn counter_keys_never_name_a_credential_or_phi_pattern() {
        let f = full();
        assert_eq!(on(&f, "x/Operation Kiah/a.png", 1), "phi");
        assert_eq!(on(&f, "x/my-secret-thing.bin", 1), "credential");
    }
}
