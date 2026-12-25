# OpenCode 2.4.6 split and inline rows

Recorded on Linux with the unmodified OpenCode binary checked by
`bash probes/opencode-linux/fetch.sh <destination> 2.4.6`. Each server used its
own temporary home, configuration, data, state and cache directories. No user
sessions, credentials, or providers were used.

1. On the first server, `experimental.part_rows` was left unset. A loopback
   OpenAI-compatible provider answered one prompt with text and a `read` tool
   call (`call_fixture_read`), then with reasoning and text. The tool call used
   an invalid argument and its error remained in the stored part. The chat has
   four `session_message` rows and four `session_part` rows.
2. The second server set `experimental.part_rows: false`. Its
   `POST /api/experimental/session/import` wrote the first server's session info
   and public messages (read oldest first) without changing their IDs. There are
   four message rows and no part rows in that database.

The captures keep the SQLite message and part `data` columns as JSON strings
so their contents can be compared byte for byte. Messages are in `seq` order;
parts are in `ordinal` order within each message. For the public session info,
the scratch project directory is replaced with `/fixture/open-code` and
`time.updated` is set to `time.created` on both sides: importing the chat
updates that clock. No message or part data was normalized.
