# Display watch samples

These are the four `session.display_watch` samples from Prefrontal's
`phone-watch-v1.3`, copied byte for byte from commit
`9f124a33b318d309e66b3524cd964a1861a6d9ac`. `SHA256SUMS` retains the original
four checksum rows. Other watch operations are not part of this subset.

The fake-host test
`display_watch::tests::display_watch_waits_for_a_projection_then_paces_frames_and_marks_oversize`
drives the event mapper, batcher and projection, then compares the resulting
watch notices with all four samples. Run it with:

```sh
cargo test --locked -p thalamus-app-reader display_watch_waits_for_a_projection_then_paces_frames_and_marks_oversize
```

The display-read fixture at `../../tests/fixtures/harness_display/contract_vectors.json`
is also an unchanged upstream sample. Its historical provenance describes the
original producer; the local test uses the transport-independent read parser
and projection.
