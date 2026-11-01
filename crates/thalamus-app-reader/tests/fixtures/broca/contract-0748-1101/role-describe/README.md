# role.describe captures for broca's 0.34 build

These are the exact bytes broca's `role.describe` serializer produces on the 0.34 line (commit `9c53bc8ed`). broca-wire's own tests pin them byte for byte (`crates/broca-wire/src/role.rs`, `role_describe_bytes_are_pinned` and `reader_release_does_not_advertise_writer_groups`). They aren't hand-written.

- `role_describe_reader.json`: the describe with every optional writer switched off. That's the shape production serves until an operator switches a writer on.
- `role_describe.json`: the same describe with all three optional writer groups switched on.
- `role_describe.head_additions.json`: the served describe's head-read additions, pinned by broca-module-serve.

Both describe files carry the four new capabilities: `sender_succession`, `read_display_facts`, `finish_reason` and `message_senders`. Each file's `version` is a test placeholder, not a release number.
