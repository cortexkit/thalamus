# thalamus-harness-module

`ck-thalamus-harness`, the supervised harness module: it serves `llm-runner/v1`
for sessions it runs in private OpenCode 1 hosts, records every delivery in the
receipt ledger and serves `agent-data/v1`.

- [Architecture](../../docs/architecture.md#the-harness-module): hosts, bridges
  and the delivery flow.
- [The harness module as an llm-runner](../../docs/harness-llm-runner.md): the
  role surface and its `harness.delete` extension.
- [Module surface](../../docs/module-surface.md#3-ck-thalamus-harness): flags,
  configuration, management operations and health.
- [Delivery receipt contract](../../docs/delivery-receipt-contract.md).
- [Agent data](../../docs/agent-data.md): moves through Engram's session door.
