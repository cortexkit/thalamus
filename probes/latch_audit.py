#!/usr/bin/env python3
"""List every one-shot slot in shipped code and say which ones hold a verdict.

A slot that is written once and read forever turns a temporary failure into a
permanent one. That is only a hazard when the slot holds a VERDICT about whether
something works; two shapes look identical in the type system and are not hazards:

  · a repeatedly-assigned diagnostic means "most recent", so the next occurrence
    replaces it and a transient condition clears itself
  · a publication slot holds a HANDLE rather than a verdict, written once because the
    thing it publishes is created once, so there is no failure in it to latch

The remainder are verdict latches, and each needs a reason it may never clear: a
condition that genuinely cannot resolve within the process, or a classification that
is derived exactly once by construction.

Written because the same audit done by hand produced the right answer and an artefact
that could not be rechecked. A list of fourteen goes stale the moment someone adds a
fifteenth, and nothing announces it; this re-derives the list on demand.
"""

import argparse
import glob
import os
import re
import sys
import tempfile

# A field declaration, not a struct literal that initializes one: `flag: AtomicBool,` is a
# slot, `flag: AtomicBool::new(false),` in a constructor is the same slot again and would be
# counted twice.
SLOT = re.compile(
    r"^\s*(?:pub(?:\(crate\))?\s+)?(\w+)\s*:\s*"
    r"(Mutex<Option<|RwLock<Option<|OnceCell<|OnceLock<|AtomicBool(?!\s*::))"
)

# Slots whose verdict latching is intended, with the reason it may never clear.
# A slot listed here still appears in the output; the reason is printed beside it so a
# reader checks the justification rather than trusting the absence of a warning.
KNOWN_VERDICT_LATCHES = {
    "value_leg": "set at install, revoked by a deferred structural role answer; "
    "a failed install or structural mismatch cannot repair itself in-process",
    "value_leg_detail": "carries the value_leg reason, including deferred role revocation",
    "attach_check": "unreachable is re-derived by one owned task until the first "
    "answered verdict; that verdict describes this attach, not continuous peer health",
}


# Slots that hold a live state rewritten on every transition, keyed by file and name
# because the name alone ("control") says nothing about whether it latches.
LIVE_STATES = {
    ("crates/thalamus-harness-module/src/spool_digest.rs", "write_guard"): "replaceable disk-space policy handle, not a cached verdict; every head append queries available space again",
    ("crates/thalamus-module/src/cc_step_lane.rs", "descent"): "configured observation/store "
    "handles, not a verdict about provider health or an individual lineage",
    ("crates/thalamus-module/src/async_compaction/bus/live.rs", "connection"): "renewable "
    "credentialed NATS handle: renews before expiry, retries a failed renewal on the next "
    "use and clears after a failed publish; not a cached provider-health verdict",
    ("crates/thalamus-harness-module/src/bridge.rs", "ui"): "per-launch UI session handle: "
    "replaced and closed on scoped rebind, revoked at launch end; not a health verdict",
    ("crates/thalamus-harness-module/src/bridge.rs", "ui_binding"): "admitted scope/project/harness "
    "binding: replaced by module lifecycle, never selected by the UI caller",
    ("crates/thalamus-harness-module/src/bridge.rs", "ui_workers"): "published default-off UI "
    "worker/store handle for this launch, not a cached provider availability verdict",
    ("crates/thalamus-harness-module/src/mc_ui/route.rs", "route"): "cached scoped UI route: "
    "reopened after a transport failure and closed when its session is replaced or dropped",
    ("crates/thalamus-harness-module/src/mc_ui.rs", "closed"): "per-scoped-session revocation "
    "signal: permanent for that session only; a new binding gets a fresh worker",
    ("crates/thalamus-harness-module/src/mc_ui.rs", "connection"): "replaceable streaming "
    "generation: incremented on every open, closes the previous stream, not job health",
    ("crates/thalamus-harness-module/src/claude.rs", "gateway"): "published opt-in "
    "gateway client, not a cached availability verdict; every registration, admission "
    "report and renewal performs a bounded RPC and failures stop that child",
    ("crates/thalamus-harness-module/src/health.rs", "control"): "daemon connection "
    "state: set true on connect and false on disconnect, never held after it changes",
    ("crates/thalamus-harness-module/src/native_tools.rs", "route"): "cached route handle: "
    "reopened after disconnect and cleared on close, never a verdict that the owner is healthy",
    ("crates/thalamus-harness-module/src/session_events/live.rs", "credentials"): "cached "
    "credential RPC handle, not an availability verdict: failed initialization leaves it "
    "empty and the next attempt retries",
    ("crates/thalamus-harness-module/src/session_events/live.rs", "connected"): "renewable "
    "NATS connection handle, not an availability verdict: renews before exp, clears on "
    "every publish failure and reconnects on the next publish",
    ("crates/thalamus-harness-module/src/agent_data/opencode.rs", "activating"): "in-flight "
    "activation marker: set when an activation starts and cleared by a drop guard when it "
    "ends on any path, so status never reads a stale verdict",
    ("crates/thalamus-harness-module/src/bridge/shim.rs", "journal"): "lazily opened journal "
    "handle: set on the first successful open; a failed open returns the error and the next "
    "shim request tries again, so it never holds a verdict that the store is unavailable",
    ("crates/thalamus-harness-module/src/bridge/shim_v4.rs", "ingest"): "published window "
    "ingest handle: installed when the bridge attaches the runner and replaced when a runner is reopened; "
    "until then each shim request is refused shim_unavailable and the next one looks again",
    ("crates/thalamus-harness-module/src/compaction/service.rs", "ttl"): "per-ride capture: "
    "holds the cache lifetime from one rewrite ride's answer and is dropped with that ride, "
    "never read by a later ride",
    ("crates/thalamus-harness-module/src/bridge/shim.rs", "system_store"): "lazily opened "
    "runner-store handle: installed only after successful migration/open; failures leave "
    "it empty so the next system request retries, not a cached availability verdict",
    ("crates/thalamus-module/src/upstream_credential/vault.rs", "roster"): "watched roster snapshot: re-listed once for the first fingerprint and each changed view; healthy watches suppress timed list refreshes; refused or unknown watches use 55 s polling, with one delayed reopen after an accepted watch ends",
    ("crates/thalamus-module/src/upstream_credential/vault.rs", "codex_roster"): "shared watched inventory snapshot: updated with the Anthropic roster on the first fingerprint and each changed view; healthy watches suppress timed list refreshes; refused or unknown watches use 55 s polling, with one delayed reopen after an accepted watch ends",
    ("crates/thalamus-module/src/upstream_credential/vault.rs", "watch_started"): "per-client lifecycle flag: set when renewal starts and retained until the client is discarded; it gates request readiness, not vault health",
    ("crates/thalamus-module/src/upstream_credential/vault.rs", "watch_ready"): "initialization latch: set after the first fingerprint, polling fallback, or a request's readiness timeout and direct-list attempt, so roster requests never wait on startup again",
    ("crates/thalamus-module/src/upstream_credential/vault.rs", "watch_healthy"): "live watch state: true after an accepted fingerprint and false when the route closes or polling fallback begins; only a healthy route suppresses roster timers",
    ("crates/thalamus-module/src/upstream_credential/vault.rs", "watch_reconnecting"): "live reconnect state: keeps the current snapshot usable during the single delayed reopen; cleared when the watch returns or polling begins",
    ("crates/thalamus-module/src/upstream_credential/vault.rs", "polling"): "live fallback state: enabled after refusal, exhausted reopen or request readiness timeout and disabled when a watch is accepted; it selects 55 s roster refreshes",
    ("crates/thalamus-core/src/upstream_credential/registry.rs", "codex_source"): "source handle is replaced on publish, not a cached health verdict",
    ("crates/thalamus-harness-module/src/claude.rs", "allowed"): "per-child launch state: "
    "revoked on init refusal, confirmed exit or close; every launch gets a fresh state",
    ("crates/thalamus-harness-module/src/claude.rs", "initialized"): "per-child init state: "
    "set only after validating that child's init, never reused by another launch; "
    "the paired launch permission is revoked at stop",
    ("crates/thalamus-harness-module/src/claude.rs", "runner"): "published session handle: "
    "installed for one child and cleared on exit or close, not a cached health verdict",
    ("crates/thalamus-harness-module/src/claude.rs", "admission"): "published per-child "
    "admission handle: its launch permission is revoked at stop and the handle is "
    "discarded on close, never reused across launches",
    ("crates/thalamus-harness-module/src/app_reader/broca.rs", "resolver"): "Entorhinal "
    "lookup handle installed once when the source is created, not a health verdict",
    ("crates/thalamus-harness-module/src/app_reader/broca.rs", "retired"): "end-of-life mark "
    "for one source whose Entorhinal binding changed: the registry replaces it with a new "
    "source, so no later read uses a retired one",
    ("crates/thalamus-harness-module/src/app_reader/broca.rs", "activity"): "latest run "
    "activity from Broca's live events, replaced on each event and cleared when the feed is lost",
    ("crates/thalamus-harness-module/src/app_reader/broca.rs", "feed_live"): "live "
    "subscription state: true when Broca's feed starts and false when it is lost or retired",
}

# UI lifecycle handles use Option/watch rather than the one-shot containers above.
# Match only type declarations, not constructors, and keep the file/name pair in
# the classification so a similarly named field elsewhere cannot inherit it.
UI_FIELD = re.compile(
    r"^ {4}(?:pub(?:\(crate\))?\s+)?(ui|ui_binding|ui_workers|connection|closed)\s*:\s*"
    r"(Option<|watch::Sender<)"
)
UI_FILES = {"crates/thalamus-harness-module/src/bridge.rs",
            "crates/thalamus-harness-module/src/mc_ui.rs"}


TEST_MARKER = "#[cfg(test)]"


def _skip_literal(text, i):
    """If a comment, string or char literal starts at `i`, the index just past it.

    Braces inside literals and comments must not count toward an item's extent: test
    modules here hold JSON fixtures in raw strings, and one unbalanced brace in a
    fixture would otherwise end (or run past) the module.
    """
    if text.startswith("//", i):
        end = text.find("\n", i)
        return len(text) if end < 0 else end
    if text.startswith("/*", i):
        end = text.find("*/", i + 2)
        return len(text) if end < 0 else end + 2
    raw = re.match(r'b?r(#*)"', text[i:i + 12])
    if raw and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")):
        close = '"' + raw.group(1)
        end = text.find(close, i + raw.end())
        return len(text) if end < 0 else end + len(close)
    if text[i] == '"' or text.startswith('b"', i):
        j = i + (2 if text[i] == "b" else 1)
        while j < len(text) and text[j] != '"':
            j += 2 if text[j] == "\\" else 1
        return j + 1
    # A char literal, told apart from a lifetime by its closing quote.
    char = re.match(r"'(?:\\.[^']*|[^'\\])'", text[i:i + 12])
    if char:
        return i + char.end()
    return None


def bracket_end(text, open_at):
    """The index just past the bracket that closes the one at `open_at`."""
    depth, i = 0, open_at
    while i < len(text):
        past = _skip_literal(text, i)
        if past is not None:
            i = past
            continue
        if text[i] in "([{":
            depth += 1
        elif text[i] in ")]}":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return len(text)


def find_marker(text, i):
    """The next `#[cfg(test)]` at or after `i` that is code, not inside a comment or literal."""
    while i < len(text):
        past = _skip_literal(text, i)
        if past is not None:
            i = past
            continue
        if text.startswith(TEST_MARKER, i):
            return i
        i += 1
    return -1


def item_end(text, start):
    """Where the item that begins at `start` ends: past its body, `;`, or `,`.

    The item is whatever a `#[cfg(test)]` annotates: a module, a function, a `use`, a
    struct field, a statement. It ends at the brace that closes its first top-level
    block, or at a `;` or `,` outside any bracket. Running into a closing bracket that
    opened before the item (the last field of a struct) ends it without consuming it.
    """
    depth, i, opened_block = 0, start, False
    while i < len(text):
        past = _skip_literal(text, i)
        if past is not None:
            i = past
            continue
        c = text[i]
        if c in "([{":
            if c == "{" and depth == 0:
                opened_block = True
            depth += 1
        elif c in ")]}":
            if depth == 0:
                return i
            depth -= 1
            if depth == 0 and c == "}" and opened_block:
                return i + 1
        elif c in ";," and depth == 0:
            return i + 1
        i += 1
    return len(text)


def strip_test_items(text):
    """Source with each `#[cfg(test)]` item removed and everything else kept.

    Removes only the item each marker annotates. Cutting at the first marker, as an
    earlier version did, threw away the rest of the file: six files here have shipped
    code after an item-level marker, `thalamus-module/src/main.rs` among them with the
    gateway's own verdict slots, so the audit reported on a fraction of the source.
    """
    out, i = [], 0
    while True:
        at = find_marker(text, i)
        if at < 0:
            out.append(text[i:])
            return "".join(out)
        out.append(text[i:at])
        j = at + len(TEST_MARKER)
        removed_from = at
        # Further attributes on the same item belong to it.
        while True:
            k = j
            while k < len(text) and text[k].isspace():
                k += 1
            if not text.startswith("#[", k):
                break
            j = bracket_end(text, k + 1)
        i = item_end(text, j)
        # Keep the removed item's line breaks so reported line numbers stay true.
        out.append("\n" * text.count("\n", removed_from, i))


def parent_module_file(path):
    """The file that declares `path` as a module (`mod <stem>;`), or None for a crate root."""
    directory, base = os.path.split(path)
    stem = os.path.splitext(base)[0]
    if stem in {"lib", "main", "mod"} or os.path.basename(os.path.dirname(path)) == "bin":
        return None, stem
    if base == "mod.rs":
        return None, stem
    for candidate in (directory + ".rs", os.path.join(directory, "mod.rs"),
                      os.path.join(directory, "lib.rs"), os.path.join(directory, "main.rs")):
        if os.path.isfile(candidate):
            return candidate, stem
    return None, stem


def declared_test_only(parent_text, stem):
    """Whether `parent_text` declares module `stem` only under `#[cfg(test)]`.

    A file such as `runner/tests.rs`, pulled in by `#[cfg(test)] mod tests;`, is test code
    as a whole; nothing in it ships, so its fakes are not slots in shipped code.
    """
    shipped = strip_test_items(parent_text)
    declared = re.compile(r"(?m)^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+" + re.escape(stem) + r"\s*;")
    return bool(declared.search(parent_text)) and not declared.search(shipped)


def path_declarers(path):
    """Files that pull `path` in with `#[path = "<its file name>"] mod <name>;`.

    Rust lets any module name its file this way, so a test fixture `m/fixture_tests.rs` can
    be declared from the test-only `m/tests.rs` instead of from its conventional parent
    `m.rs`. Only the file's siblings and its conventional parent are searched, which is
    where such declarations live in this tree.
    """
    directory, base = os.path.split(path)
    declaration = re.compile(r'#\[path\s*=\s*"' + re.escape(base) + r'"\]')
    candidates = [os.path.join(directory, name) for name in sorted(os.listdir(directory))
                  if name.endswith(".rs") and name != base]
    if os.path.isfile(directory + ".rs"):
        candidates.append(directory + ".rs")
    return [c for c in candidates if declaration.search(open(c).read())], declaration


def inline_module_parent(path):
    """The file that may declare `path` inside an inline module, or None.

    `x.rs` can declare `#[cfg(test)] mod tests { mod helper; }` with no `x/tests.rs`
    file; the module file `x/tests/helper.rs` then belongs to that inline block, so `x.rs`
    (or `x/mod.rs`) decides whether it ships.
    """
    grand = os.path.dirname(os.path.dirname(path))
    for candidate in (grand + ".rs", os.path.join(grand, "mod.rs")):
        if os.path.isfile(candidate):
            return candidate
    return None


def shipped_source(path, seen=frozenset()):
    """The file's source with its test-only items removed; empty for a test-only file.

    A file is test-only when its conventional parent declares it under `#[cfg(test)]`, or
    when every `#[path]` declaration of it sits in test code: inside a test-only file, or
    under `#[cfg(test)]` in a shipped one. A file with no parent file is looked up in the
    inline module that declares it, if any.
    """
    parent, stem = parent_module_file(path)
    if parent is None and stem not in {"lib", "main", "mod"}:
        parent = inline_module_parent(path)
    if parent is not None and declared_test_only(open(parent).read(), stem):
        return ""
    declarers, declaration = path_declarers(path)
    declarers = [d for d in declarers if d not in seen]
    if declarers and not any(
            declaration.search(shipped_source(d, seen | {path})) for d in declarers):
        return ""
    return strip_test_items(open(path).read())


def classify(path, body, name):
    """Which of the three shapes this slot is."""
    if name in KNOWN_VERDICT_LATCHES:
        return "verdict", KNOWN_VERDICT_LATCHES[name]
    if (path, name) in LIVE_STATES:
        return "live", LIVE_STATES[(path, name)]
    if name.startswith("last_"):
        return "diagnostic", "most-recent semantics: the next occurrence replaces it"
    if name.endswith("_stats") or name in {"storage", "store_guard", "command_store", "high_water"}:
        return "publication", "holds a handle created once, not a verdict about health"
    if (path, name) == ("crates/thalamus-module/src/main.rs", "runner_read"):
        return "publication", "publishes the shared transcript-store reader after boot; availability is checked by each read"
    if (path, name) == ("crates/thalamus-module/src/main.rs", "replay_lane"):
        # Compiled only with the test-only replay-harness feature: the installed step lane,
        # published once at pipeline install so a replay can read Magic Context's status.
        return "publication", "replay-harness only: the installed step lane's handle, not a health verdict"
    return "UNCLASSIFIED", "no rule matches: decide whether it holds a verdict"


# Planted lines the audit must read correctly before its verdict on the real tree counts.
# A clean result is only evidence if the same run shows the matcher finds slots and the
# classifier can say UNCLASSIFIED; a pattern that drifted to match nothing would
# otherwise report "0 one-shot slots" and pass.
CONTROL_SLOTS = [
    ("    probe_ready: OnceLock<bool>,", "probe_ready", "UNCLASSIFIED"),
    ("    pub(crate) last_error: Mutex<Option<String>>,", "last_error", "diagnostic"),
    ("    pub value_leg: RwLock<Option<String>>,", "value_leg", "verdict"),
    ("    reduce_stats: OnceCell<Arc<ReduceStats>>,", "reduce_stats", "publication"),
    ("    enabled: AtomicBool,", "enabled", "UNCLASSIFIED"),
]
# The live-state rule must match the file and name together, not the name alone.
CONTROL_LIVE = [
    ("crates/thalamus-harness-module/src/bridge.rs", "ui", "live"),
    ("crates/thalamus-harness-module/src/bridge.rs", "ui_binding", "live"),
    ("crates/thalamus-harness-module/src/bridge.rs", "ui_workers", "live"),
    ("crates/thalamus-harness-module/src/bridge/shim.rs", "system_store", "live"),
    ("crates/thalamus-harness-module/src/mc_ui/route.rs", "route", "live"),
    ("crates/thalamus-harness-module/src/mc_ui.rs", "closed", "live"),
    ("crates/thalamus-harness-module/src/mc_ui.rs", "connection", "live"),
    ("crates/other/src/ui.rs", "ui", "UNCLASSIFIED"),
    ("crates/other/src/ui.rs", "closed", "UNCLASSIFIED"),
    ("crates/other/src/ui.rs", "connection", "UNCLASSIFIED"),
    ("crates/thalamus-module/src/cc_step_lane.rs", "descent", "live"),
    ("crates/other/src/cc_step_lane.rs", "descent", "UNCLASSIFIED"),
    ("crates/thalamus-harness-module/src/health.rs", "control", "live"),
    ("crates/other/src/health.rs", "control", "UNCLASSIFIED"),
    ("crates/thalamus-harness-module/src/native_tools.rs", "route", "live"),
    ("crates/other/src/native_tools.rs", "route", "UNCLASSIFIED"),
    ("crates/thalamus-harness-module/src/agent_data/opencode.rs", "activating", "live"),
    ("crates/other/src/agent_data/opencode.rs", "activating", "UNCLASSIFIED"),
    ("crates/thalamus-module/src/main.rs", "replay_lane", "publication"),
    ("crates/other/src/main.rs", "replay_lane", "UNCLASSIFIED"),
]
CONTROL_NON_SLOTS = [
    "    name: String,",
    "    cache: Mutex<HashMap<String, u64>>,",
    "    // probe_ready: OnceLock<bool> was removed",
    "            control: AtomicBool::new(false),",
]
# A file mixing shipped and test-only code in the shapes this repo uses: a test-only
# helper before shipped code, a test-only struct field, a test module holding raw
# strings (one ends in a backslash, which only raw-string handling reads as closing;
# one holds an unbalanced brace), and a marker that is only a comment.
CONTROL_SOURCE = '''fn shipped() {}
#[cfg(test)]
fn helper() { let s = "}"; }
struct S {
    #[cfg(test)]
    #[allow(dead_code)]
    probe: OnceLock<bool>,
    ready: OnceLock<bool>,
}
#[cfg(test)]
mod tests {
    const J: &str = r"\\"; const K: &str = r#"{"a":"}"}"#;
    struct T { hidden: OnceLock<bool> }
}
// #[cfg(test)] in a comment marks nothing
struct U {
    after_comment: OnceLock<bool>,
}
'''
CONTROL_SHIPPED = ["ready", "after_comment"]
# A parent that pulls in one module file only under `#[cfg(test)]` and another always:
# the first file is test code as a whole, the second ships.
CONTROL_PARENT = """mod shipped_child;
#[cfg(test)]
mod tests;
// #[cfg(test)] mod commented;
mod commented;
"""
CONTROL_TEST_ONLY = {"tests": True, "shipped_child": False, "commented": False}
# Files pulled in with `#[path]`: test code when every module declaring them is test code.
CONTROL_PATH_FILES = {
    "a.rs": "mod live;\n#[cfg(test)]\nmod tests;\n",
    "a/tests.rs": '#[path = "fixture_tests.rs"]\nmod fixture_tests;\n',
    "a/live.rs": '#[path = "helper.rs"]\nmod helper;\n#[cfg(test)]\n#[path = "live_fixture.rs"]\nmod live_fixture;\n',
    "a/fixture_tests.rs": "fn fixture() {}\n",
    "a/helper.rs": "fn helper() {}\n",
    "a/live_fixture.rs": "fn fixture() {}\n",
    # A module file declared inside an inline module block, with no file for the block.
    "b.rs": "mod live;\n#[cfg(test)]\nmod tests {\n    mod inner;\n}\n",
    "b/tests/inner.rs": "fn fixture() {}\n",
    "c.rs": "mod outer {\n    mod kept;\n}\n",
    "c/outer/kept.rs": "fn shipped() {}\n",
}
CONTROL_PATH_TEST_ONLY = {"a/fixture_tests.rs": True, "a/helper.rs": False, "a/live_fixture.rs": True,
                          "b/tests/inner.rs": True, "c/outer/kept.rs": False}
CONTROL_LINES = {"ready": 8, "after_comment": 17}


def control_failures():
    """Every way the planted controls were misread; empty means the audit can see."""
    failures = []
    for line, expected in [("    pub(crate) connection: watch::Sender<u64>,", True),
                           ("    ui: Option<Arc<Session>>,", True),
                           ("    ui: Some(session),", False)]:
        if bool(UI_FIELD.match(line)) != expected:
            failures.append(f"UI lifecycle field misread: {line}")
    for line, name, kind in CONTROL_SLOTS:
        match = SLOT.match(line)
        if not match or match.group(1) != name:
            failures.append(f"slot not found: {line.strip()}")
            continue
        got, _ = classify("<control>", "", name)
        if got != kind:
            failures.append(f"{name} classified {got}, expected {kind}")
    for path, name, kind in CONTROL_LIVE:
        got, _ = classify(path, "", name)
        if got != kind:
            failures.append(f"{path}:{name} classified {got}, expected {kind}")
    for line in CONTROL_NON_SLOTS:
        if SLOT.match(line):
            failures.append(f"not a one-shot slot, but matched: {line.strip()}")
    found = {}
    for lineno, line in enumerate(strip_test_items(CONTROL_SOURCE).splitlines(), 1):
        match = SLOT.match(line)
        if match:
            found[match.group(1)] = lineno
    if sorted(found) != sorted(CONTROL_SHIPPED):
        failures.append(f"test-code removal kept {sorted(found)}, expected {CONTROL_SHIPPED}")
    elif found != CONTROL_LINES:
        failures.append(f"line numbers moved: {found}, expected {CONTROL_LINES}")
    for stem, expected in CONTROL_TEST_ONLY.items():
        if declared_test_only(CONTROL_PARENT, stem) != expected:
            failures.append(f"module file {stem} read as test-only={not expected}")
    with tempfile.TemporaryDirectory() as root:
        for name, text in CONTROL_PATH_FILES.items():
            full = os.path.join(root, name)
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "w") as handle:
                handle.write(text)
        for name, expected in CONTROL_PATH_TEST_ONLY.items():
            got = shipped_source(os.path.join(root, name)) == ""
            if got != expected:
                failures.append(f"#[path] module {name} read as test-only={got}")
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default="crates", help="source root to scan")
    args = parser.parse_args()

    failures = control_failures()
    if failures:
        print("  THE AUDIT IS BLIND: its planted controls were misread, so a clean")
        print("  result below would mean nothing.")
        for failure in failures:
            print(f"    {failure}")
        return 2
    print(f"  controls: {len(CONTROL_SLOTS)} planted slots, {len(CONTROL_NON_SLOTS)} non-slots "
          "and a mixed shipped/test file read correctly")

    files = sorted(glob.glob(os.path.join(args.root, "*/src/**/*.rs"), recursive=True))
    if not files:
        print(f"  no sources under {args.root}")
        return 2

    buckets = {"verdict": [], "diagnostic": [], "publication": [], "live": [], "UNCLASSIFIED": []}
    for path in files:
        body = shipped_source(path)
        for lineno, line in enumerate(body.splitlines(), 1):
            match = SLOT.match(line)
            if not match and path in UI_FILES:
                match = UI_FIELD.match(line)
            if not match:
                continue
            name = match.group(1)
            kind, why = classify(path, body, name)
            buckets[kind].append((path, lineno, name, why))

    total = sum(len(v) for v in buckets.values())
    print(f"  {total} one-shot slot(s) in shipped code\n")

    for kind in ("verdict", "UNCLASSIFIED", "diagnostic", "publication", "live"):
        rows = buckets[kind]
        if not rows:
            continue
        print(f"  {kind.upper()} ({len(rows)}):")
        for path, lineno, name, why in rows:
            print(f"    {name:<28} {path}:{lineno}")
            print(f"      {why}")
        print()

    if buckets["UNCLASSIFIED"]:
        print("  A slot matching no rule is the one to look at: decide whether it holds")
        print("  a verdict, and if it does, whether that verdict can ever clear.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
