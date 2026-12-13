# Model facts v1

This example records the output of the offline renderer for the synthetic
`catalog/` replies and `base.json`. The replies show two ordinary pages and two
login planes. ChatGPT changes some limits and the persistent-reasoning flag;
the other allowed ChatGPT model and the allowed OAuth model have no overrides.
The ordinary GPT Example facts list effort names and a default effort string.
The OpenCode list keeps the base-only model, adds catalog models under the base's
OpenAI provider, and doesn't add the catalog-only provider. `SHA256SUMS` pins the
inputs and the rendered files for plugin tests.

From this directory, rerender into a fresh output directory:

```sh
ck-thalamus-harness model-facts render \
  --catalog catalog --base base.json --out rendered --diff
```

Compare the generated files with the files beside this README. Verification of
the pinned files: `sha256sum -c SHA256SUMS`.

See the [public format and fallback rules](../../../../docs/model-facts.md).
