# Catalog model facts for hosted plugins

In deployment `config.json` (format 2), set `"model_facts": {"enabled": true}`
to opt in. With the switch off (the default), Thalamus doesn't send the marker or
replace `OPENCODE_MODELS_PATH`. Standalone use of the sign-in plugins is unchanged.

Enabled OpenCode 2 servers and hosted Pi processes get
`CORTEXKIT_MODEL_FACTS=<absolute path>` when Thalamus has a facts file. The file is
`<module data>/model-facts/model-facts-<catalog_version>-<sha8>.json`, where `sha8`
is the first eight hex characters of SHA-256 over the file bytes. On Unix, the
directory is `0700` and the files are `0444`. Such a file never changes. A program gets
a copy under a path that stays the same (see [below](#while-a-program-runs)).

## Format (schema 1)

```json
{
  "schema": 1,
  "trust_id": "0123456789abcdef0123456789abcdef",
  "catalog_version": 42,
  "resolved_at_ms": 1786532400000,
  "models": {
    "openai/gpt-example": {
      "name": "GPT Example",
      "limit": {"context": 1000000, "output": 128000, "input": 872000},
      "input_modalities": ["text", "image"],
      "reasoning_options": ["low", "medium", "high"],
      "reasoning_default": "medium",
      "persistent_reasoning": true
    }
  },
  "sign_ins": {
    "chatgpt": {"openai/gpt-example": {"limit": {"context": 500000}}}
  }
}
```

`trust_id` names the period of trust the catalog was read in (see [Trust](#trust)). It is
absent when Model Catalog gave none.

Model keys are `provider_id/model_id` (split at the first slash). `models` is
the ordinary catalog read; no login method applies. Thalamus copies only the
listed fields, omitting facts that are absent or unknown (`null`). For reasoning,
`reasoning_options` lists the effort names in catalog order, and
`reasoning_default` is the catalog's default effort name if supplied. Toggle
options aren't exported. Without an effort option, both fields are absent.
Thalamus doesn't infer a default or equate persistent mode with resending
earlier reasoning.

`sign_ins` is keyed by the catalog's login method IDs, such as `chatgpt`,
`antigravity`, and `oauth`. For each provider, it lists the models explicitly
assigned to that method by the catalog's upstream or curated allowlist. Models
are still listed with `{}` when their plane changes no exported facts. The plane
entry overrides only the facts it names, including individual members of
`limit`; absent members don't replace the ordinary facts. The same effort-only
format applies to plane overrides. `apikey` is normally
unrestricted and appears only if the catalog supplies explicit rows for it.

### Plugin fallbacks

- Marker absent: use the plugin's own table as in standalone mode.
- Marker set, but the file is missing, unreadable, or has an unknown schema:
  use the plugin's own table and log once.
- Missing model row: keep the plugin's record. Missing fact: keep the plugin's
  value for that fact. An effort a plugin cannot send is left out of its picker.

## OpenCode's model list and refresh

When a base list is configured in `opencode2.hosts.env.OPENCODE_MODELS_PATH`,
Thalamus renders `models-dev-<catalog_version>-<sha8>.json` alongside the facts
file. OpenCode and hosted Pi get the rendered path in `OPENCODE_MODELS_PATH`.
The render overlays the ordinary name, individual limits, `modalities.input`,
the `reasoning` flag and the catalog's effort levels. OpenCode reads the levels
from an `effort` entry in `reasoning_options`. Other options, such as a reasoning
toggle or token budget, stay as listed. Uncataloged models are unchanged.
Catalog models can be added under providers already in the base, with that
provider's `npm`, `api`, and `env` wiring. No provider is synthesized.

Catalog reads run in the background. On a catalog outage, Thalamus keeps the
newest files it has already published. With no files, it leaves the configured
model list alone and omits the marker. It publishes only when the exported facts
or OpenCode model list changes, not for a version or timestamp change alone.
The facts file and the rendered model list are both part of each host's launch.
A newer pair from the same trust period never drains or replaces a running host: draining the
shared OpenCode 2 server holds every new message until its running turns finish,
and catalog changes are frequent. The newest files are
kept. A superseded version gets one day before cleanup and
stays in place longer if a live holder still names it. A module restart can
adopt a host whose only launch difference is the newer facts, provided its
launch recorded the paths it used. Hosts from older builds without that record
still drain on a launch digest mismatch.

### While a program runs

A new model reaches the pickers without a restart, within about ten minutes on OpenCode.

- **OpenCode 2.** Each server has copies of its own in its state folder, `models.json` and
  `model-facts.json`, with only the providers that the server offers. Thalamus replaces a
  copy when its content changes, the facts first. OpenCode asks for its list every five
  minutes, at the address in `OPENCODE_MODELS_URL`, which is that of the server's holder,
  and takes a changed list over from `OPENCODE_MODELS_PATH`. Then its sign-in plugins look
  at the facts again. The member `cortexkit_facts` of one provider changes with the facts,
  so that OpenCode sees a change of the facts alone. A Claude model that the loaded
  Anthropic plugin has no rules for is not offered: the plugin names its models in the
  `models.json` of its package, and a version without that file counts as one that knows
  the models up to 5.6.
- **Pi.** All Pis share one copy of the facts, `<module data>/model-facts/pi-facts.json`,
  which Thalamus replaces when they change. A sign-in plugin that looks at the file again
  follows it; the others take it at the next launch. Pi's models come from Pi's own list,
  not from this file.
- A copy that can't be written is logged, and the program keeps the files it has. An OpenCode
  server that Thalamus 0.1.0 or an earlier version started can't take a newer list. It goes on
  serving its chats, and is started anew at the first moment when no turn runs on it.

## Trust

Model Catalog can withdraw a signed catalog. It says so in `fusiform/catalog-trust.json`
in the CortexKit data folder, and no model request built from the catalog may go out after
that. When the catalog is trusted again, the file carries a new id, and data read under an
earlier id is not used any more.

When Model Catalog has a trust object, hosted programs get two more variables:

- `CORTEXKIT_MODEL_FACTS_TRUST`: the path of that file.
- `CORTEXKIT_MODEL_FACTS_TRUST_ID`: the `trust_id` of the facts the program was launched
  with. Absent when they have none, or when it was launched without facts.

Thalamus sets both itself; a value from the configuration or a card is dropped. They are
not part of the launch digest.

- **What it reads.** The file, at most once per second. A file that is missing or can't be
  read is read again for 100 ms, since it can be in the middle of a replacement. Then
  `catalog.status` decides. An answer without a trust object comes from a Model Catalog that
  can't withdraw anything, so everything works as before, except that data read under an id
  is no longer used. With no answer, work goes on only on a computer that never saw a trust
  object; everywhere else new requests stop with cause `trust_record_unreadable`.
- **What it remembers.** The last object seen is kept in `model-facts/trust.json`. After a
  withdrawal, only a `verified` file or status answer allows requests again, never a missing
  file or a restart.
- **Launches.** A program gets the newest saved facts of the current trust period. The first
  launch after Thalamus starts gives the first read of the catalog up to five seconds, because
  an earlier version may have saved fewer facts about a new model. If the read fails, later
  launches retry after a growing pause, using the saved facts while those facts are still
  trusted. If only facts from another trust period are saved, Thalamus reads the catalog
  first, for up to five seconds, and launches
  nothing if that fails (`model_list_refresh_failed`). Nothing is launched while the catalog
  is withdrawn. Before a first release (`first_release_pending`), programs start without facts.
- **Running programs.** An OpenCode 2 server or Pi whose facts are no longer trusted takes
  no new turn, finishes the turns it runs, and is replaced as for a host update. The same
  check is made when Thalamus adopts a program after its own restart. Facts without an id
  stay valid while the file's `since_ms` is 0, so the upgrade replaces nothing.
- **Claude Code and Antigravity.** Their gateways check before every request to the
  provider, retries, fallback hosts, cache warms and forks included. A run belongs to the
  trust period it started in, and so does a fork's base.

[The runner's reference](harness-llm-runner.md) describes how sends, runs and forks end for
these causes.

## Review a saved catalog offline

```sh
ck-thalamus-harness model-facts render \
  --catalog saved-replies --base pinned-models.json --out rendered --diff
```

Save the ordinary `catalog.get` replies as `.json` files in page order by filename,
and one reply per provider/login method listed in their allowlists. Plane replies
are identified by their `plane` field. All pages and planes must be from the same
catalog version. `--diff` lists model changes and login-plane overrides before
the output paths. See the [versioned sample](../crates/thalamus-harness-module/test-vectors/model-facts-v1/README.md)
for the inputs and expected files.
