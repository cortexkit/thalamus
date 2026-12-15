# Catalog model facts for hosted plugins

In deployment `config.json` (format 2), set `"model_facts": {"enabled": true}`
to opt in. With the switch off (the default), Thalamus doesn't send the marker or
replace `OPENCODE_MODELS_PATH`. Standalone use of the sign-in plugins is unchanged.

Enabled OpenCode 2 servers and hosted Pi processes get
`CORTEXKIT_MODEL_FACTS=<absolute path>` when Thalamus has a facts file. The file is
`<module data>/model-facts/model-facts-<catalog_version>-<sha8>.json`, where `sha8`
is the first eight hex characters of SHA-256 over the file bytes. On Unix, the
directory is `0700` and the files are `0444`.

## Format (schema 1)

```json
{
  "schema": 1,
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
and the `reasoning` flag, leaving other fields and uncataloged models intact.
Catalog models can be added under providers already in the base, with that
provider's `npm`, `api`, and `env` wiring. No provider is synthesized.

Catalog reads run in the background. On a catalog outage, Thalamus keeps the
newest files it has already published. With no files, it leaves the configured
model list alone and omits the marker. It publishes only when the exported facts
or OpenCode model list changes, not for a version or timestamp change alone.
The facts file and the rendered model list are both part of each host's launch.
A newly published pair never drains or replaces a running host: draining the
shared OpenCode 2 server holds every new message until its running turns finish,
and catalog changes are frequent. A running OpenCode 2 server or Pi head that
Thalamus keeps running keeps the files it started with, which stay in place, and
takes the newest ones at its next launch. A Pi process started for a send stops
when idle and starts with the new files on its next use. The newest files are
kept. A superseded version gets a seven-day grace period before cleanup and
stays in place longer if a live holder still names it. A module restart can
adopt a host whose only launch difference is the newer facts, provided its
launch recorded the paths it used. Hosts from older builds without that record
still drain on a launch digest mismatch.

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
