# Choose a folder for a chat waiting after restore

These are JSON frame bodies. SHA256SUMS covers each JSON file. The temporary
folder and chat reference are replaced by example values in the recorded request.

| File | When it is sent |
|---|---|
| `before.reply.json` | A message to the waiting chat is refused and names its old folder. |
| `choose.request.json` | An app on the management route names the chat and the chosen folder. |
| `choose.reply.json` | The choice is saved and the chat will be tried again. There is no confirmation request. |
| `folder-missing.reply.json` | The path doesn't name a usable directory. |
| `different-project.reply.json` | The directory exists, but is not approved and bound to the chat's project. |
| `not-waiting.reply.json` | The chat is not waiting for a folder. |
| `caller-forbidden.reply.json` | The request was made on a route with a chat's scope, not the app's management route. |

Check with:

```sh
cargo test --locked -p thalamus-harness-module --features test-support choose_folder_wire_bodies_are_pinned
```

Set `THALAMUS_CHOOSE_FOLDER_VECTOR_OUTPUT` to an absolute path that does not
exist to record the bodies and checksums there without changing these examples.
