#!/usr/bin/env python3
"""Refuse production names and unpublished daemon-launched test executables.

Production-named Cargo binary paths are permitted only at the integration-test call sites
that pass them directly to `ckdev_binary`. The scan includes comments as well as code
so that a production path cannot be reintroduced as an example or workaround.

On macOS a daemon launches modules as their own responsible processes. Executing
a fixture from a removable build volume can therefore stop on a privacy prompt,
blocking this and neighboring tests. Daemon programs and their scripts must use
ckdev_binary's internal-disk copy. Ordinary child-test self-spawns inherit their
parent's responsibility and are intentionally not restricted by this extra rule.

A holder's stand-in host can be the unit-test executable re-running one test. The
test starts the holder, which spawns a keeper that forks and execs the stand-in;
none disclaims the inherited macOS privacy responsibility or starts a new session.
In crate source trees, the direct `program: std::env::current_exe().unwrap()` field
of a qualified `holder::LaunchSpec { ... }` literal is an ordinary child self-spawn.
This exception does not cover integration-test trees, Cargo binary paths, target
paths, or daemon configs and calls surrounding or nested inside the literal. The one
integration-test file the exception covers is named in HOLDER_SELF_SPAWN_TESTS; that
file compiles only on Windows, where no daemon launches its test executable and no
macOS privacy prompt exists.

Exit 0 when every inspected Rust source is safe.
Exit 1 for an unapproved production name or an unpublished daemon program path.
Exit 2 when the probe cannot refuse its planted controls or has nothing to inspect.
"""

from __future__ import annotations

import re
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
HARNESS_BINARY_CALLERS = {
    Path("crates/thalamus-harness-module/tests/cli.rs"),
    Path("crates/thalamus-harness-module/tests/real_daemon_e2e.rs"),
    # Reads the staged binary's bytes to prove test-only code is compiled out; it
    # never runs the binary.
    Path("crates/thalamus-harness-module/tests/runner_crash_hooks.rs"),
    # Reads the name, version and icon that Windows shows for the staged binary; it never
    # runs the binary.
    Path("crates/thalamus-harness-module/tests/windows_program_info.rs"),
    # Runs the internal-disk copy of the real module binary in its hidden supervisor
    # mode, to prove production re-execs its own image and stops its host when the
    # owner end closes.
    Path("crates/thalamus-harness-module/tests/host_supervisor.rs"),
    # The restart-survival rig copies the module binary ckdev_binary staged into its
    # test's data folder, under the same ckdev- name, and the pinned daemon launches that
    # copy as the module.
    Path("crates/thalamus-harness-module/tests/restart_survival_real.rs"),
    # Runs the offline staging check and holder digest commands of the internal-disk
    # copy against private configuration folders, to prove they read an old-format
    # configuration as a start would convert it, without writing to either folder.
    Path("crates/thalamus-harness-module/tests/managed_settings_commands.rs"),
    # The pinned daemon launches the internal-disk copy as the module, to prove it starts
    # on converted settings with and without the daemon's config gate.
    Path("crates/thalamus-harness-module/tests/real_daemon_e2e/config_gate.rs"),
    Path("crates/thalamus-harness-module/tests/real_daemon_e2e/live_upgrade.rs"),
    # The pinned daemon launches the internal-disk copy as the module, to prove a
    # claim-bound reader module fetches a stored turn event through `events_get`.
    Path("crates/thalamus-harness-module/tests/real_daemon_e2e/turn_event_fetch.rs"),
    # The pinned daemon launches the internal-disk copy as the module, to prove it stays
    # registered and refuses requests while its database is damaged.
    Path("crates/thalamus-harness-module/tests/real_daemon_e2e/damaged_store.rs"),
    # The pinned daemon launches the internal-disk copy as the module, to prove the
    # daemon refuses a direct operator write at the Locked level without prompting.
    Path("crates/thalamus-harness-module/tests/real_daemon_e2e/operator_confirm.rs"),
    # Copies the module binary ckdev_binary staged into the holder's image folder, so a
    # second test process can adopt and stop the host that the first test process's
    # holder kept.
    Path("crates/thalamus-harness-module/tests/host_supervisor/windows.rs"),
}
# Integration-test files whose `holder::LaunchSpec` re-runs the test executable as the
# held host, as unit tests in a crate source tree do. Each compiles only on Windows.
HOLDER_SELF_SPAWN_TESTS = {
    Path("crates/thalamus-harness-module/tests/host_supervisor/windows.rs"),
}
HARNESS_BINARY_STAGING = re.compile(
    r'\s*(?:let\s+\w+\s*=\s*)?ckdev_binary\(env!\("CARGO_BIN_EXE_ck-thalamus-harness"\)\);?\s*'
)
FORBIDDEN_PATTERNS = (
    re.compile(r"CARGO_BIN_EXE_ck-"),
    re.compile(r"target/(?:debug|release)/ck-"),
)


def rust_sources(root: Path) -> list[Path]:
    """Return the Rust files in crate source and integration-test trees."""
    files = set(root.glob("crates/**/tests/**/*.rs"))
    files.update(root.glob("crates/**/src/**/*.rs"))
    return sorted(files)


def rust_tokens(text: str) -> list[tuple[str, int]]:
    """Keep literals intact and discard comments, preserving source line numbers."""
    tokens = []
    word = re.compile(r"[A-Za-z_][A-Za-z_0-9]*|\d+")
    raw = re.compile(r'(?:br|r)(#*)"')
    character = re.compile(r"(?:b)?'(?:\\(?:u\{[0-9A-Fa-f_]+\}|x[0-9A-Fa-f]{2}|[^\n])|[^'\\\n])'")
    whitespace = re.compile(r"\s+")
    i, line = 0, 1
    while i < len(text):
        start, first_line = i, line
        match = whitespace.match(text, i)
        if match:
            i = match.end()
            line += text[start:i].count("\n")
            continue
        if text.startswith("//", i):
            end = text.find("\n", i)
            i = len(text) if end < 0 else end
            continue
        if text.startswith("/*", i):
            depth, i = 1, i + 2
            while i < len(text) and depth:
                if text.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif text.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
            line += text[start:i].count("\n")
            continue
        match = raw.match(text, i)
        if match:
            close = '"' + match.group(1)
            end = text.find(close, match.end())
            i = len(text) if end < 0 else end + len(close)
        elif (match := character.match(text, i)) is not None:
            i = match.end()
        elif text[i] == '"' or text.startswith('b"', i):
            i += 2 if text[i] == "b" else 1
            while i < len(text):
                if text[i] == "\\":
                    i += 2
                elif text[i] == '"':
                    i += 1
                    break
                else:
                    i += 1
        elif (match := word.match(text, i)) is not None:
            i = match.end()
        else:
            i += 1
        tokens.append((text[start:i], first_line))
        line += text[start:i].count("\n")
    return tokens


def literal_text(value: str) -> str:
    """Read a Rust string's spelling without parsing JSON or embedded scripts."""
    match = re.match(r'(?:br|r)(#*)"', value)
    if match:
        return value[match.end():-1 - len(match.group(1))]
    if value.startswith('b"'):
        return value[2:-1]
    return value[1:-1] if value.startswith('"') else ""


def expression_end(tokens: list[tuple[str, int]], start: int) -> int:
    """End an expression at an outer comma, semicolon or closing delimiter."""
    depth = 0
    for i in range(start, len(tokens)):
        value = tokens[i][0]
        if depth == 0 and value in {",", ";", ")", "]", "}"}:
            return i
        if value in {"(", "[", "{"}:
            depth += 1
        elif value in {")", "]", "}"}:
            depth -= 1
    return len(tokens)


def is_unpublished(tokens: list[tuple[str, int]], paths: set[str]) -> bool:
    """Follow local aliases, treating only ckdev_binary calls as publication."""
    i = 0
    while i < len(tokens):
        value = tokens[i][0]
        if value == "ckdev_binary" and i + 1 < len(tokens) and tokens[i + 1][0] == "(":
            i = expression_end(tokens, i + 2) + 1
            continue
        if value == "current_exe" and i + 1 < len(tokens) and tokens[i + 1][0] == "(":
            return True
        if value in paths:
            return True
        literal = literal_text(value)
        if literal and ("CARGO_BIN_EXE_" in literal or literal == "target" or re.search(r"(?:^|[/\\])target[/\\]", literal)):
            return True
        i += 1
    return False


def holder_self_spawn_fields(tokens: list[tuple[str, int]], source_path: Path | None) -> set[int]:
    """Find direct current-executable fields in source-tree holder launch literals."""
    if source_path is None or source_path.parts[:1] != ("crates",):
        return set()
    # The first source/test tree below the crate selects its role. An integration
    # fixture's nested src directory must not turn it into a unit-test source.
    tree = next((part for part in source_path.parts[2:-1] if part in {"src", "tests"}), None)
    if tree != "src" and source_path not in HOLDER_SELF_SPAWN_TESTS:
        return set()
    fields, delimiters = set(), []
    for i, (value, _) in enumerate(tokens):
        if value in {"(", "[", "{"}:
            # A holder launch literal: `holder::LaunchSpec {` inside the module, or
            # `thalamus_holder::LaunchSpec {` from the holder's own crate.
            prefix = [t[0] for t in tokens[max(0, i - 4):i]]
            holder_literal = value == "{" and prefix[1:] == [":", ":", "LaunchSpec"] and prefix[0] in {
                "holder", "thalamus_holder",
            }
            delimiters.append((value, holder_literal))
        elif value in {")", "]", "}"}:
            if delimiters:
                delimiters.pop()
        elif (value == "program" and delimiters and delimiters[-1] == ("{", True)
              and tokens[i - 1][0] in {"{", ","}
              and i + 1 < len(tokens) and tokens[i + 1][0] == ":"):
            end = expression_end(tokens, i + 2)
            expression = "".join(t[0] for t in tokens[i + 2:end])
            if expression == "std::env::current_exe().unwrap()":
                fields.add(i)
    return fields


def daemon_program_paths(text: str, source_path: Path | None = None) -> list[tuple[int, str]]:
    """Track local path aliases into daemon configs, rig calls and written scripts.

    This is a lexical provenance fence, not a Rust type checker. Function-local
    bindings are reset at each function; constants remain visible. Script writes
    propagate their executable's provenance to the script path, which is checked
    when configured as a daemon program. Assertions and plain Command self-spawns
    are not daemon execution sinks.
    """
    tokens = rust_tokens(text)
    self_spawn_fields = holder_self_spawn_fields(tokens, source_path)
    paths, constants, scripts = set(), set(), set()
    violations = []
    lines = text.splitlines()
    for i, (value, line) in enumerate(tokens):
        if value == "fn":
            paths = constants.copy()
            scripts = set()
        if value in {"let", "const", "static"}:
            name_at = i + 1
            if name_at < len(tokens) and tokens[name_at][0] == "mut":
                name_at += 1
            if name_at < len(tokens) and re.fullmatch(r"\w+", tokens[name_at][0]):
                name = tokens[name_at][0]
                end = expression_end(tokens, name_at + 1)
                equal = next((j for j in range(name_at + 1, end) if tokens[j][0] == "="), None)
                if equal is not None:
                    unsafe = is_unpublished(tokens[equal + 1:end], paths)
                    paths.discard(name)
                    if unsafe:
                        paths.add(name)
                        if value in {"const", "static"}:
                            constants.add(name)
        if i + 2 < len(tokens) and re.fullmatch(r"\w+", value) and tokens[i + 1][0] == "=" and tokens[i + 2][0] not in {"=", ">"} and (i == 0 or tokens[i - 1][0] in {";", "{", "}"}):
            end = expression_end(tokens, i + 2)
            unsafe = is_unpublished(tokens[i + 2:end], paths)
            paths.discard(value)
            if unsafe:
                paths.add(value)
        # A shell wrapper is a daemon program too. Track the destination when
        # its written contents include an unpublished executable path.
        if value == "write" and i + 1 < len(tokens) and tokens[i + 1][0] == "(":
            first_end = expression_end(tokens, i + 2)
            second_end = expression_end(tokens, first_end + 1)
            if first_end < len(tokens) and tokens[first_end][0] == "," and is_unpublished(tokens[first_end + 1:second_end], paths):
                destination = tokens[i + 2:first_end]
                scripts.add("".join(t[0] for t in destination).lstrip("&"))
                if len(destination) <= 2:
                    paths.add(destination[-1][0])
        start = None
        if (value == "program" or literal_text(value) == "program") and i + 1 < len(tokens) and tokens[i + 1][0] == ":":
            start = i + 2
        elif value == "program" and i + 1 < len(tokens) and tokens[i + 1][0] == "=":
            start = i + 2
        elif value == "program" and i + 1 < len(tokens) and tokens[i + 1][0] == "(":
            start = i + 2
        # These rig helpers hand their program argument to the daemon. Checking
        # at the call site retains provenance that a callee's parameter loses.
        elif re.fullmatch(r"(?:start|spawn)_\w*daemon\w*", value) and i + 1 < len(tokens) and tokens[i + 1][0] == "(":
            start = i + 2
        if start is not None and i not in self_spawn_fields:
            end = expression_end(tokens, start)
            if tokens[i + 1][0] == "(":
                # All rig arguments are inspected, including later program args.
                depth, end = 1, start
                while end < len(tokens) and depth:
                    depth += int(tokens[end][0] == "(") - int(tokens[end][0] == ")")
                    end += 1
            expression = tokens[start:end]
            key = "".join(t[0] for t in expression).lstrip("&")
            if is_unpublished(expression, paths) or key in scripts:
                violations.append((line, "unpublished daemon program: " + lines[line - 1].strip()))
    return violations


def scan_tree(root: Path) -> tuple[int, list[tuple[Path, int, str]]]:
    """Count inspected Rust files and return forbidden occurrences with line numbers."""
    files = rust_sources(root)
    violations = []
    for path in files:
        relative = path.relative_to(root)
        for line_number, line in enumerate(path.read_text().splitlines(), start=1):
            cargo_path_is_staged = (
                relative in HARNESS_BINARY_CALLERS and HARNESS_BINARY_STAGING.fullmatch(line)
            )
            if any(pattern.search(line) for pattern in FORBIDDEN_PATTERNS) and not cargo_path_is_staged:
                violations.append((path, line_number, line.strip()))
        violations.extend((path, line, reason) for line, reason in daemon_program_paths(path.read_text(), relative))
    return len(files), violations


def planted_controls_are_refused() -> bool:
    """Refuse planted daemon paths while allowing staged and ordinary child runs."""
    with tempfile.TemporaryDirectory(prefix="ckdev-test-names-") as directory:
        root = Path(directory)
        direct = root / "crates/sample/tests/direct.rs"
        direct.parent.mkdir(parents=True)
        direct.write_text(
            'use std::process::Command;\n'
            '#[test] fn launches_gateway() {\n'
            '    let _child = Command::new(env!("CARGO_BIN_EXE_ck-thalamus"));\n'
            '}\n'
        )

        written = root / "crates/sample/src/written_path.rs"
        written.parent.mkdir(parents=True)
        written.write_text('const BINARY: &str = "target/debug/ck-subc";\n')

        harness = root / "crates/thalamus-harness-module/tests/cli.rs"
        harness.parent.mkdir(parents=True)
        harness.write_text(
            'let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));\n'
            'let unwrapped = env!("CARGO_BIN_EXE_ck-thalamus-harness");\n'
        )

        fixtures = {
            "daemon_cargo": 'let bin = env!("CARGO_BIN_EXE_fixture"); json!({"program": bin});',
            "daemon_target": 'let bin = Path::new("target/debug/fixture"); json!({"program": bin});',
            "daemon_target_parts": 'let quote = \'"\'; let bin = Path::new("target").join("debug/fixture"); json!({r#"program"#: bin});',
            "daemon_builder": 'let bin = std::env::current_exe().unwrap(); module.program(bin);',
            "daemon_reassignment": 'let mut bin = ckdev_binary(std::env::current_exe().unwrap()); bin = std::env::current_exe().unwrap(); json!({"program": bin});',
            "daemon_script": '''let bin = std::env::current_exe().unwrap();
                let script = rig.join("fixture.sh");
                std::fs::write(&script, format!("#!/bin/sh\\nexec '{}'\\n", bin.display()));
                json!({"program": script});''',
            "daemon_rig": 'let bin = std::env::current_exe().unwrap(); start_real_daemon_running(0, None, bin, rig);',
            "daemon_mixed": '''let raw = std::env::current_exe().unwrap();
                let copy = ckdev_binary(&raw);
                json!({"program": copy}); json!({"program": raw});''',
            "ordinary_self_spawn": 'let bin = std::env::current_exe().unwrap(); Command::new(bin).spawn();',
            "published_daemon": '''let built = std::env::current_exe().unwrap();
                let bin = ckdev_binary(&built);
                let script = rig.join("fixture.sh");
                std::fs::write(&script, format!("#!/bin/sh\\nexec '{}'\\n", bin.display()));
                json!({"program": script});
                assert_ne!(built, bin);''',
        }
        for name, source in fixtures.items():
            (direct.parent / (name + ".rs")).write_text(source + "\n")

        holder_controls = {
            "crates/sample/src/holder_self_spawn.rs": (
                'let spec = crate::holder::LaunchSpec { program: std::env::current_exe().unwrap(), ..Default::default() };',
                0,
            ),
            "crates/sample/src/holder_crate_self_spawn.rs": (
                'let spec = thalamus_holder::LaunchSpec { program: std::env::current_exe().unwrap(), ..Default::default() };',
                0,
            ),
            "crates/sample/src/daemon_config.rs": (
                'let spec = DaemonConfig { program: std::env::current_exe().unwrap() };',
                1,
            ),
            "crates/sample/src/daemon_call.rs": (
                'start_real_daemon_running(0, std::env::current_exe().unwrap());',
                1,
            ),
            "crates/sample/tests/holder_daemon.rs": (
                'let spec = crate::holder::LaunchSpec { program: std::env::current_exe().unwrap(), ..Default::default() }; start_real_daemon_running(spec);',
                2,
            ),
            "crates/sample/src/holder_cargo.rs": (
                'let spec = crate::holder::LaunchSpec { program: env!("CARGO_BIN_EXE_ck-thalamus-harness").into(), ..Default::default() };',
                2,
            ),
        }
        for relative, (source, _) in holder_controls.items():
            path = root / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(source + "\n")

        checked, violations = scan_tree(root)
        names = {path.relative_to(root).as_posix() for path, _, _ in violations}
        expected = {
            "crates/sample/tests/direct.rs",
            "crates/sample/src/written_path.rs",
            "crates/thalamus-harness-module/tests/cli.rs",
        }
        expected.update("crates/sample/tests/" + name + ".rs" for name in fixtures if name.startswith("daemon_"))
        expected_count = len(expected) + sum(count for _, count in holder_controls.values())
        expected.update(path for path, (_, count) in holder_controls.items() if count)
        passed = checked == 3 + len(fixtures) + len(holder_controls) and names == expected and len(violations) == expected_count
        if passed:
            print(f"controls: {len(violations)} planted violations refused; 3 staged/ordinary child controls allowed")
            for path, (_, refused) in holder_controls.items():
                print(f"control: {path}: {'refused' if refused else 'allowed'}")
        return passed


def main() -> int:
    if not planted_controls_are_refused():
        print("could not distinguish planted daemon paths from staged or ordinary child runs", file=sys.stderr)
        return 2

    try:
        checked, violations = scan_tree(ROOT)
    except OSError as error:
        print(f"could not scan Rust sources: {error}", file=sys.stderr)
        return 2

    print(f"scanned {checked} Rust source files")
    if checked == 0:
        print("no Rust source files were scanned", file=sys.stderr)
        return 2
    if violations:
        for path, line_number, line in violations:
            print(f"refused: {path.relative_to(ROOT)}:{line_number}: {line}")
        return 1
    print("no unapproved production names or unpublished daemon program paths")
    return 0


if __name__ == "__main__":
    sys.exit(main())
