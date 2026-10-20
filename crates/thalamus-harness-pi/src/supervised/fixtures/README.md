# Pi 1.3.0 lifecycle fixtures

These sanitized literals follow the schemas in the hash-checked npm tarball
`@earendil-works/pi-coding-agent@1.3.0` (SHA-256
`ae2785e870b81a8c8e1d44510a57b5ee0bfc9e974679ac2faaada4aabee3d3c0`).
They are schema fixtures, not captured model conversations.

- `session.json`: `dist/core/session-manager.d.ts:4-12` (`SessionHeader`, version 3).
- `state.json`: `dist/modes/rpc/rpc-types.d.ts:148-160` (`RpcSessionState`).
  `dist/modes/rpc/rpc-mode.js:353-354` returns `sessionFile` and `sessionId`.
- The fake emits notifications using `dist/modes/rpc/rpc-mode.js:87-95` and
  responses using `dist/modes/rpc/rpc-types.d.ts:185-213`.

Tests substitute only fixture IDs, project roots and Pi-selected file paths. Only
the fake child writes session JSONL; the production driver never does.
