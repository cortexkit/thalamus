# Published llm-runner 0.7.0 conformance kit

This independent workspace pins `cortexkit-role-llm-runner-conformance =0.7.0`
and runner contract `=0.3.0`. Production SUBC pins and the bus probe's own
lockfile remain independent. The kit brings SUBC 0.32 alongside production's
0.31 dependency graph; adding it to the root workspace would violate the
production lock/daemon invariant checked by `probes/pin_reachability.py`.

**Live conformance is unverified.** The current example is a catalogue of all
109 published cases and their applicability, not a substitute subject, fake
runner, or passing conformance test. The live adapter and durable crash-cut
hooks are a separate change. There is no ignored test to register in
`probes/ignored_unit_tests.py` yet; register the actual live test there when
it is added, as `harness-session-events-bus` does.

```sh
cargo metadata --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml
cargo run --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --example inventory
cargo clippy --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path probes/harness-llm-runner-conformance/Cargo.toml -- --check
```

`docs/harness-llm-runner.md` contains every case with the required fixture
interfaces, the exact durable crash points and their intended locations,
real daemon management-route requirements, and scripted model/tool protocol
requirements. No kit result is claimed until the real adapter runs
`run_suite`: the kit requires at least one actual runner process kill.
