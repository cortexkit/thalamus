# Data model

Each module keeps its durable state in one SQLite store that the daemon
provisions and delivers as a storage descriptor in its `HELLO_ACK`. The module
opens it with `cortexkit-store` under the daemon's single-writer lease. The two
modules never open each other's store.

## 1. Where data lives

| Module | Store | Other durable files |
|---|---|---|
| `ck-thalamus` | The path in the daemon's descriptor, reported as `storage.store_path` by `proxy.status`. With no descriptor, a development store at `<state dir>/store.db` (`descriptor_source: "dev-fallback"`). | Under the state directory (`AIPROXY_STATE_DIR`, default `<data home>/cortexkit/<module id>/aiproxy-state`): `failure-state.json`, `decisions/decisions-<launch id>.jsonl`, and `credential-bindings.json` when credentials are on. Log segments go to the state directory's parent, in `logs/`. Optional capture folders are described in [captures and diagnostics](captures-and-diagnostics.md). |
| `ck-thalamus-harness` | The path in the daemon's descriptor for module id `thalamus-harness`. | Beside the store, in the module data folder: process inventories (`hosts/`, `pi-hosts/`, `processes/`), per-session OpenCode state, Pi session files (`pi-sessions/`) and Claude Code worker folders (`claude-workers/`, with `roots.json`). Pi's launch folders live under the configured `pi.agent_dir_root`. |

`<data home>` is `$XDG_DATA_HOME`, or `~/.local/share` when that is unset.

Directories and files the gateway creates are owner-only: directories `0700`, files
`0600` regardless of the process umask, and an existing gateway directory with
group or other permissions is narrowed to `0700` at startup. Proven by
`private_fs::tests::creates_private_directory_and_file`. `cortexkit-store` makes the
store directory and its files owner-only. The harness module creates its worker
folders and `roots.json` with the same modes.

## 2. Migration chains

A store holds several independent migration chains, one per namespace. Each
chain's applied versions are recorded in the store's `cortexkit_schema_version`
table. A binary migrates its chains forward on first open; there are no down
migrations. A binary ignores a namespace it does not know.

### 2.1 `ck-thalamus`

`ck-thalamus --migration-chains` prints the chains below with their highest
versions, taken from the same constants the stores migrate with:

| Namespace | Version | Contents |
|---|---|---|
| `mid` | 4 | 1: `mid_sidecar`, each conversation's next message ordinal and pinned ids. 2: `lineage_epoch`, the per-session lineage generation. 3: `mid_sidecar.history_json`, retired pins so returning content recovers its ordinal. 4: drops the old `lkg` table, because cached transform output could bring back removed context. |
| `hook_cut` | 1 | `hook_cut_record`, the compaction cuts served to the Claude Code plugin. |
| `steer_ledger` | 1 | `steer_send`, the steer ledger. |
| `descent_edges` | 1 | `lineage_descent_seq`, `lineage_descent_hops`, `lineage_descent_delivery`: which conversation each replaced one descended from, and what has been delivered to Magic Context. |
| `deferred_commands` | 2 | 1: `pending_instance_commands`. 2: an expiry index. |

`mid` and `steer_ledger` refuse to open a store whose recorded version is newer
than the binary's chain. Proven for `mid` by
`mid::store::tests::newer_mid_schema_refuses_without_changing_the_stored_ordinal`.
`hook_cut`, `descent_edges` and `deferred_commands` do not check; the rollback floor
(§3) is what stops a newer version from reaching a binary that cannot read it.

Rows in `mid_sidecar` and `lineage_epoch` are identity state. They must not be
deleted separately: a missing row reads as zero, which could reuse a conversation
key or a message ordinal.

### 2.2 `ck-thalamus-harness`

`ck-thalamus-harness --migration-chains` prints `{"harness_ledger": 5}`.

| Version | Contents |
|---|---|
| 1 | `harness_delivery`, `harness_outbox`, `harness_provider_target`, `harness_emulated_steer`, and the `harness_forward_only` trigger. |
| 2 | `harness_callback_refusal`, terminal callback refusals kept apart from acknowledgements. |

`harness_outbox` and `harness_callback_refusal` are no longer written or read:
nothing receives receipt callbacks any more. They stay in the schema so a rollback
build still opens the store, and rows an older build wrote are kept.
| 3 | `harness_adapter_checkpoint`, adapter event positions kept across restarts. |
| 4 | Replaces `harness_forward_only` to allow exactly one more edge: `outcome_unknown` to `not_sent` with `host_exited_before_landing`. |
| 5 | The `agent-data/v1` tables (`harness_agent_*`) and the triggers that refuse every write to a session's deliveries and emulated steers while that session is frozen for a move to another machine (see [agent data](agent-data.md)). |

A ledger recorded at a newer version is refused before it is used:
`ledger::tests::migration_namespace_is_independent_and_newer_schema_is_refused` and
`tests::schema_ahead_is_refused_without_opening_ledger`.

## 3. The rollback floor

Migrations are one-way. Once a new build raises a chain the previous build also
owns, the previous build can no longer open the store, so it cannot serve as a
rollback.

**The floor is the store itself**: the highest version per namespace in
`cortexkit_schema_version`. `probes/rollback_floor_check.py` compares it with what a
staged binary reports through `--migration-chains`, for every namespace in both:

| Staged vs. store | Verdict |
|---|---|
| Equal | Safe. |
| Staged below the store | Refused: the staged build cannot open the store. |
| Staged above the store | Refused, unless `--rollback` names a binary whose own chain reaches the staged version. |
| Only the staged build has it | Safe: a new chain, which older binaries ignore. Listed. |
| Only the store has it | Ignored by the staged build. Listed. |

A rollback binary that cannot report its chains is treated as stopping at the
store's versions. The check opens the store read-only. Exit codes: `0` safe,
`1` refused, `2` could not measure, which must be treated as refused. The
procedure is in [deploy and roll back](deploy-and-rollback.md).

Proven by `probes/test_rollback_floor_check.py`, including
`RollbackFloorCheck.test_raising_a_chain_the_store_holds_is_refused`,
`RollbackFloorCheck.test_a_staged_build_below_the_store_is_refused`,
`RollbackFloorCheck.test_a_rollback_that_reaches_the_new_version_makes_it_safe`,
`RollbackFloorCheck.test_a_staged_build_without_the_flag_cannot_be_measured` and
`RollbackFloorCheck.test_the_store_is_opened_read_only`.

**Adding a migration.** Prefer a new namespace to a new version of an existing
chain: an older binary ignores an unknown namespace but refuses a raised version.
That is why `hook_cut` and `steer_ledger` are their own namespaces rather than
versions of `mid`. A new version of an existing chain raises the rollback floor
for every deployment the first time it runs.
