#!/usr/bin/env python3
"""Reject references from the runner's Rust module tree to concrete host modules."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import NamedTuple


SOURCE = Path("crates/thalamus-harness-module/src")
HOSTS = {"claude_code", "opencode2", "pi_head", "pi_hosted"}
# Remove this allowlist when session moves and scenario copies
# no longer use the concrete OpenCode adapter.
DEFERRED = {
    Path("runner/host.rs"): {"opencode2"},
    Path("runner/harness_move.rs"): {"claude_code", "opencode2"},
    Path("runner/harness_move/app.rs"): {"claude_code", "opencode2"},
    Path("runner/harness_move/files.rs"): {"claude_code"},
    Path("runner/harness_move/mapping.rs"): {"claude_code"},
    Path("runner/harness_move/reverse.rs"): {"claude_code", "opencode2"},
    Path("runner/harness_move/state.rs"): {"claude_code", "opencode2"},
    Path("runner/harness_move/transcript.rs"): {"claude_code"},
    Path("runner/scenario_copy.rs"): {"opencode2"},
}
LEX = re.compile(
    r'\s+|//[^\n]*|/\*|(?:b|c)?r(?P<hash>#{0,255})".*?"(?P=hash)'
    r'|(?:b|c)?"(?:\\.|[^"\\])*"|b?\'(?:\\u\{[^}]*\}|\\x..|\\.|[^\'\\\n])\''
    r'|::|(?:r#)?[^\W\d]\w*|\S',
    re.DOTALL,
)
BLOCK_COMMENT = re.compile(r"/\*|\*/")
DELIMITERS = {"(": ")", "[": "]", "{": "}"}


class Token(NamedTuple):
    text: str
    line: int


def tokenize(source: str) -> list[Token]:
    tokens = []
    line = 1
    pos = 0
    while pos < len(source):
        match = LEX.match(source, pos)
        if match is None:
            raise ValueError(f"cannot tokenize line {line}")
        value = match[0]
        end = match.end()
        if value == "/*":
            nested = 1
            while nested:
                close = BLOCK_COMMENT.search(source, end)
                if close is None:
                    raise ValueError(f"unclosed comment on line {line}")
                nested += 1 if close[0] == "/*" else -1
                end = close.end()
        elif not (value.isspace() or value.startswith("//")):
            tokens.append(Token(value.removeprefix("r#") if '"' not in value else value, line))
        line += source.count("\n", pos, end)
        pos = end
    return tokens


def delimiters(tokens: list[Token]) -> dict[int, int]:
    ends = {}
    stack = []
    for i, token in enumerate(tokens):
        if token.text in DELIMITERS:
            stack.append(i)
        elif token.text in DELIMITERS.values():
            if not stack or DELIMITERS[tokens[stack[-1]].text] != token.text:
                raise ValueError(f"unmatched delimiter on line {token.line}")
            ends[stack.pop()] = i
    if stack:
        raise ValueError(f"unclosed delimiter on line {tokens[stack[-1]].line}")
    return ends


def arguments(words: list[str]) -> list[list[str]]:
    """Split comma-separated cfg or use-tree entries outside nested delimiters."""
    depth = 0
    start = 0
    args = []
    for i, word in enumerate(words):
        if word in DELIMITERS:
            depth += 1
        elif word in DELIMITERS.values():
            depth -= 1
        elif word == "," and depth == 0:
            args.append(words[start:i])
            start = i + 1
    if start < len(words):
        args.append(words[start:])
    return args


def possibilities(words: list[str]) -> set[bool]:
    """Possible cfg values in a non-test build, across features and platforms."""
    if words == ["test"]:
        return {False}
    if len(words) >= 3 and words[1] == "(" and words[-1] == ")":
        parts = [possibilities(part) for part in arguments(words[2:-1])]
        if words[0] == "all":
            return {all(True in part for part in parts), not any(False in part for part in parts)}
        if words[0] == "any":
            return {any(True in part for part in parts), not all(False in part for part in parts)}
        if words[0] == "not" and len(parts) == 1:
            return {not value for value in parts[0]}
    return {False, True}


def test_only(attr: list[str]) -> bool:
    if attr in (["test"], ["tokio", "::", "test"]):
        return True
    if attr[:2] == ["cfg", "("]:
        return True not in possibilities(attr[2:-1])
    if attr[:2] == ["cfg_attr", "("]:
        parts = arguments(attr[2:-1])
        return bool(parts and possibilities(parts[0]) == {True} and any(map(test_only, parts[1:])))
    return False


def imported_hosts(parts: list[str]) -> set[str]:
    if not parts:
        return set()
    if parts[0] in HOSTS | {"*"}:
        return {parts[0]}
    if parts[:2] == ["self", "::"]:
        return imported_hosts(parts[2:])
    if parts[:2] == ["self", "as"] or parts[0] == "as":
        return {"root alias"}
    if parts[0] == "{" and parts[-1] == "}":
        return set().union(*(imported_hosts(part) for part in arguments(parts[1:-1])))
    return set()


class Source:
    def __init__(self, source: str):
        self.tokens = tokenize(source)
        self.words = [token.text for token in self.tokens]
        self.ends = delimiters(self.tokens)
        self.violations: list[tuple[int, str]] = []
        self.modules: list[tuple[Path, Path, int]] = []

    def skip_item(self, start: int, end: int) -> int:
        i = start
        while i < end:
            word = self.words[i]
            if word in {";", ","}:
                return i + 1
            if word == "{" and "use" not in self.words[start:i]:
                return self.ends[i] + 1
            i = self.ends.get(i, i) + 1
        return end

    def root_path(self, i: int, depth: int) -> int | None:
        if self.words[i] == "crate":
            return i + 1
        if self.words[i] != "super" or self.words[i - 1:i] == ["::"]:
            return None
        j = i
        while self.words[j:j + 2] == ["super", "::"]:
            j += 2
        if j - i == 2 * depth:
            return j - 1
        if j - i == 2 * (depth - 1) and self.words[j:j + 2] == ["super", "as"]:
            return j + 1
        return None

    def check_path(self, i: int, depth: int) -> None:
        root = self.root_path(i, depth)
        if root is None:
            return
        head = root + 1 if self.words[root:root + 1] == ["::"] else root
        if head >= len(self.words):
            return
        stop = self.ends.get(head, head) + 1
        for host in sorted(imported_hosts(self.words[head:stop])):
            self.violations.append((self.tokens[i].line, host))

    def walk(self, start: int, end: int, depth: int, file: Path, mod_dir: Path) -> None:
        i = start
        path: Path | None = None
        while i < end:
            word = self.words[i]
            if word == "#" and self.words[i + 1:i + 2] == ["["]:
                close = self.ends[i + 1]
                attr = self.words[i + 2:close]
                if test_only(attr):
                    i = self.skip_item(close + 1, end)
                    path = None
                    continue
                if len(attr) == 3 and attr[:2] == ["path", "="]:
                    path = Path(json.loads(attr[2]))
                i = close + 1
                continue

            if word == "mod" and self.words[i + 1:i + 2] and self.words[i + 1].isidentifier():
                name = self.words[i + 1]
                if self.words[i + 2:i + 3] == [";"]:
                    candidates = (
                        [file.parent / path] if path is not None else
                        [mod_dir / f"{name}.rs", mod_dir / name / "mod.rs"]
                    )
                    for child in candidates:
                        if child.is_file():
                            child_dir = child.parent if child.name == "mod.rs" else child.with_suffix("")
                            self.modules.append((child, child_dir, depth + 1))
                    i += 3
                    path = None
                    continue
                if self.words[i + 2:i + 3] == ["{"]:
                    close = self.ends[i + 2]
                    self.walk(i + 3, close, depth + 1, file, mod_dir / (path or name))
                    i = close + 1
                    path = None
                    continue

            self.check_path(i, depth)
            if i in self.ends:
                close = self.ends[i]
                self.walk(i + 1, close, depth, file, mod_dir)
                i = close
            i += 1


def scan(root: Path) -> tuple[list[str], int]:
    src = root / SOURCE
    pending = [(src / "runner.rs", src / "runner", 1)]
    seen = set()
    errors = []
    while pending:
        file, mod_dir, depth = pending.pop()
        if (file.resolve(), depth) in seen:
            continue
        seen.add((file.resolve(), depth))
        relative = file.relative_to(src)
        source = Source(file.read_text(encoding="utf-8"))
        source.walk(0, len(source.tokens), depth, file, mod_dir)
        pending.extend(source.modules)
        allowed = DEFERRED.get(relative, set())
        errors.extend(f"{SOURCE / relative}:{line}: runner uses host module {host}"
                      for line, host in source.violations if host not in allowed)
    return sorted(set(errors)), len(seen)


def main() -> int:
    try:
        errors, count = scan(Path(__file__).resolve().parents[1])
    except (OSError, ValueError) as error:
        print(f"runner host boundary: {error}", file=sys.stderr)
        return 1
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"runner host boundary: {count} non-test Rust modules checked")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
