# Third-Party Harnesses health and program causes, v1

These are health-check bodies, single `harness.status` rows, and refusal
bodies for `harness.install` or `harness.remove`. The recorder enables
cause emission for its requests. The program and file names are
synthetic. Health samples leave out the process-global `host_orphans`
counter, which is not part of the cause or the selected health reason.

To record a new set, run on Linux x86-64 from the workspace root with a
path that does not exist yet:

```sh
THALAMUS_HEALTH_CAUSES_VECTOR_OUTPUT=/path/to/new-set \
  cargo test --locked -p thalamus-harness-module --features test-support \
  --lib record_thalamus_health_and_program_causes
```

Without the output variable the recorder compares with this set. Do not
overwrite a published set; put a new version beside it.
