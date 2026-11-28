# Contributing

## Discuss the issue before writing a pull request

Every pull request needs a preceding issue and an explicit maintainer go-ahead.
This applies to both project maintainers and outside contributors.

1. Open an issue describing the problem and proposed scope. Use `bug` for a
   defect or `design discussion` for a feature or design change. A maintainer
   can apply the label if you cannot.
2. Discuss the approach and wait for explicit approval before implementing the
   contribution. An open issue alone is not approval.
3. Open a pull request within the approved scope. Link both the issue and the
   approval comment, and describe the verification you performed.

If the scope changes materially, return to the issue for approval. A pull
request without an approved issue will be redirected to this process before
its implementation is reviewed.

For bug reports, include a minimal reproduction and observed behavior. Do not
upload credentials or private conversation content: a session's history holds the
whole conversation.

## The gate

Run the checks in [STRUCTURE.md](STRUCTURE.md#gates) before asking for review.
`scripts/gate.sh <full sha> <subconscious checkout>` runs the serial gate's own steps at
one commit and ends with `LINUX_GATE_OK <sha>` only when every one of them passed. That
signal does not cover pin reachability: run `python3 probes/pin_reachability.py` on a
networked machine as [STRUCTURE.md](STRUCTURE.md#gates) describes, or leave it to CI,
which also runs its rule tests, `python3 -m unittest probes/test_pin_reachability.py`.
CI runs [`.github/workflows/ci.yml`](.github/workflows/ci.yml), where each check from
the lint step on runs even when an earlier one failed, so one red run reports each
failure.

### A bug fix comes with a test that fails without it

Every bug fix carries a test that fails on the unfixed code. The author runs that
test once against the code as it was before the fix and says in the change that
they did, naming the test and the failure it produced. There is no catalogue of
planted breaks to keep in sync and no mutation tool to install: the point is that
the new test demonstrably looks at the defect, not that the repository records
every break it has ever seen.

## Ground rules

- **Fail closed, by name.** A model request the module cannot plan is refused,
  never sent with the host's own system text, tools or history. A new refusal names
  its subject and records nothing of the refused request.
- **Never suppress a check.** No `#[allow]` to quiet a lint, no deleted or
  `#[ignore]`d test to make a suite green.
- **A new store schema version is a new rollback floor.** Once a build migrates a
  chain to a new version, the previous build can no longer open the store and so
  cannot serve as a rollback. Read [data model](docs/data-model.md) before adding a
  migration.
- **Comments explain the reason for a reader with no context.** Never reference a
  task, a chat or a review round a future reader cannot see.
- **Pass `--locked` to every Cargo command that resolves dependencies.** CI does, so
  an unlocked local run can pass on a dependency graph CI never builds.

## How to commit

One coherent change per commit, with the code and the tests that prove it
together. The subject line is an imperative sentence that says what changes in
behaviour, for example "Read a request's upload before refusing it". The body
says why, in plain prose: what failed or was missing, what now holds, and what
proves it, including the test that failed without the fix. A commit that changes
what an existing test asserts says so and explains why. Never commit session
transcripts, `target/`, `.cortexkit/` internal files or anything holding credentials.

## Where code goes

[STRUCTURE.md](STRUCTURE.md#where-to-add-code) maps the folders and says where new
code belongs. A wire contract change updates its document and its pinned test
together, for example [`docs/harness-llm-runner.md`](docs/harness-llm-runner.md) and
`crates/thalamus-harness-module/tests/llm_runner_vectors.rs`.
