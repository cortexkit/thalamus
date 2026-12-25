# Magic Context move-in reply with `source_state_kept`

`retry-reply.json` is the standard-output line from retrying the
`harness-change-move/forward.json` move-in request against a synthetic store
after the move committed, before the runner saved any destination state. The
first reply and the retry reply have exactly the same bytes. It is Magic
Context's new move-in reply shape for a move that changes harness (OpenCode 2
↔ Claude Code): beside `view` and `tag_checkpoint` it carries
`source_state_kept: true`, and later replies may also carry `warnings`,
`fallback_ranges`, `consolidated_blocks`, `late_source_rows` and
`source_advanced`. Thalamus reads only the view and the checkpoint from the
reply; the extra members are ignored (see `moved_view::Waiting`).

Source: the read-only Magic Context preview bundle
`harness-move-module-preview-1203/harness-change-move-samples-v1/retry-reply.json`,
verified against its `TOP-SHA256SUMS` (whose own sha256 is
`13471b8e8541a629eee507fee783cd9c5f73d35243c5d55203af316a0ac5f839`)
before copying byte for byte. The file's sha256 is
`92d7f6468f991c38cbf82376b0b77939c155b9d808f1571f2d5dc6718107607f`.

The reply's view is version 1, sealed over two summary inserts at the start
and a cut through `cc-d`, with checkpoint 42.

To verify the published bytes, run `sha256sum -c SHA256SUMS` from this directory.
