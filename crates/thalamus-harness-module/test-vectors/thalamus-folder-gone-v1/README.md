# A message to a chat whose project folder is gone, v1

Every harness refuses a message to a chat while the chat's folder isn't on this computer: the
person renamed, moved or deleted it, or the drive it lies on isn't connected.

`refused-while-the-folder-is-gone.json` is the refusal of `session.send`:

| Member | What it says |
|---|---|
| `code` | `invalid_params` |
| `message` | One sentence for a person, with the folder's path. |
| `detail.field` | `scope` |
| `detail.problem` | `workdir_missing`. Tell the case apart by this word, not by the message. |
| `detail.path` | The folder that isn't there. |

- Nothing of the message is kept. The app keeps it, and can send it again under the same
  `send_id` once the folder is back.
- A message that joins a running turn (`delivery: "steer"`) still goes out.
- A new chat, or the start of an imported one, is refused with the same `detail`. The words of
  its `message` can differ.

The folder's path in the sample is made up.
