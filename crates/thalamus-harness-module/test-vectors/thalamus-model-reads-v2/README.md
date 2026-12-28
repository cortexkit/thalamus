# Changing models while a turn is running

The twelve cases use the real programs, synthetic chats and loopback providers.
Each program changes model, returns to the original model after a refusal, and changes only effort.

Files 1–3 show the cost preview and the pending choice in the chat and turn.
File 4 starts with the subscription open at the choice. The `run_status` display event
tells an app to read the pending choice. If a journal rewrite causes a `display_gap`,
reattach and read the current state instead of assuming the change failed.

Files 5–6 show the chat and turn after completion. Compare the display rows in file 7
with the stored messages and display facts in file 8 by message ID. OpenCode qualifies
model names with the provider. Pi’s pages start after the system entry with the temporary
working folder. Its earlier `PROBE_DONE` reply names the model Pi recorded even though it
has no run ID. Its refused attempt has no answer parts.

In v2 the outer `role` in file 8 names the speaker across programs. In file 7
`row.role` retains the program’s display label. OpenCode model changes are `system`;
Pi tool results, Antigravity tool responses and Claude Code messages containing
only tool results are `tool`. A person’s text alongside a tool result is still `user`.
These are twelve new recordings, not edits to the v1 files.
