# Display data of tool calls (`harness-display/v1`)

Made by today's plugins from invented replies: OpenCode 2 through the real `projectV2Tool`, Pi through the registered tools' `details`. AFT's Rust code is tested against the same files.

- Folder: app, then tool, then case. Each file has `tool`, `arguments`, the native reply, and the expected display value. A case without a value is one where today's plugin gives none.
- On the wire: `result._meta["cortexkit/harness-display"]` = `{"metadata": {...}}` for `opencode` and `opencode2`, `{"details": {...}}` for `pi`.
- Only for a bind that lists the consumer capability `harness-display/v1` and is first-party (`thalamus-harness` with these harnesses is). At most 256 KiB; when a reply gets too large, this value goes first.
- `patch` stands under `apply_patch` here; the tool's name in the catalogue is `patch`.
