# What the person allows modules to do in chats

Samples of how Prefrontal asks for, lists, removes and uses the permission of a
module that isn't CortexKit's own to work in chats. The names, times and card
ids are invented: `key-guard` takes keys out of messages and tool results, and
`word-counter` reads answers. The computer is `example-mac`.

| File | What it shows |
| --- | --- |
| `filing-masking.json` | The call to Approvals that files the card for `key-guard`. It is filed on Prefrontal's own route, without an agent. A yes needs `presence: "verified"`. |
| `filing-more.json` | The same for a new version. The person already allowed it to change messages, so what is new begins with "New:". |
| `permissions-list.json` | `permissions.list` with both rows: `key-guard` is allowed, `word-counter` isn't (`effect: "deny"`). |
| `permissions-revoke-allowed.json` | The yes is removed. |
| `permissions-revoke-not-found.json` | The same call again. |
| `permissions-revoke-denied.json` | The no is removed. Prefrontal then asks again. |
| `permissions-revoke-refused.json` | A caller other than Approvals, here a plain local program. |
| `plan-with-user-grants.json` | A worker's plan with the hooks of `key-guard`. `user_grants` names every tool of the plan. |

`permissions.list` and `permissions.revoke` are served only on the route of
`reserved:cingulate`. Every file with a `request` holds the whole call and the
whole reply.

## Verify or regenerate

The files come from the code that runs in Prefrontal. Compare them with:

```sh
cargo nextest run --locked -p prefrontal-core-module --lib -E 'test(=module_permissions::tests::samples::module_hooks_permission_samples_match_the_code)'
```

Set `UPDATE_MODULE_HOOKS_PERMISSION_VECTORS=1` to write them and `SHA256SUMS`
again, and `MODULE_HOOKS_PERMISSION_VECTORS_OUTPUT_DIR` to write them elsewhere.
