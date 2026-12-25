# Pi session roots, version 1

`roots.json` shows an attached, on-demand Pi session. It does not declare
the real test rig's listed `demo` head. The folder is the key; `session` is `null` before
Pi attaches. Astrocyte acknowledges a retired root by `owner_session`, not
by the native Pi id in `session`.

The ignored test `real_pi_session_roots_and_payer_rows_survive_reattach` reads
the actual manifest after two calls with a park and relaunch between them. It
replaces the temporary absolute path and the generated ids with fixed example
values, and checks the result against this sample. Set
`THALAMUS_PI_ROOTS_SAMPLE_DIR` to write the normalized output to a scratch
folder. No prompts, journal contents, or account data are included.
