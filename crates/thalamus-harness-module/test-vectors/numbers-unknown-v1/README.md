# numbers-unknown-v1

The bodies a compaction provider gets from this runner when a session's old history has
part numbers the runner can't place (compaction contract 0.4.5: T9 to T11, W1.3, W1.4,
W5.4, W6.5), and the two `transient` refusals of a read before a session's window that
can't read what it needs. Each file is written by the test named below from the runner's
own serializer: an answer as its JSON, a refusal as the module's frame loop writes one.
The tests require these files byte for byte; a change publishes a new sample set beside
this one instead.

| File | What | Written by |
|---|---|---|
| `page-with-marked-entries.json` | A `session.entries` page (`after` 20, limit 5, detail full) of a stretch with unknown numbers, to a provider declaring `compaction-numbers-unknown/v1`: entries holding a numbered part carry `numbers_unknown: true`, their parts no `tag`, the entry `digest` over the parts as served. | `runner::compaction::number_unknown_tests::opencode2_an_unknown_stretch_is_served_marked_to_a_declaring_provider` |
| `undeclared-page-refused.json` | The same read from a provider that didn't declare the capability: refused `numbers_unknown`, no detail (W5.4). | `..::an_unknown_stretch_is_refused_to_a_provider_that_did_not_declare` |
| `tags-read-refused.json` | A `select: tags` read naming 3 (in the stretch) and a number above the window's checkpoint: refused whole, `numbers_unknown`, detail `{"tags": [3]}`. | `..::a_tags_read_naming_an_unknown_number_is_refused_by_name` |
| `view-cut-before-numbers.json` | The `session.apply_view` answer to a view cutting before the stretch's newest numbered message: refused `cut_before_numbers` with `unknown_through`. | `..::a_view_cutting_before_unknown_numbers_is_refused` |
| `read-failed-refused.json` | A read before the window whose messages the host couldn't serve: `transient`, cause `read_failed`, `retry_after_ms` 5000. The runner tries the read again and sends one notice once it can be answered. | `..::a_read_the_host_failed_is_refused_and_wakes_its_provider_once_it_can_be_read` |
| `index-mismatch-refused.json` | A read before the window naming a message the host no longer holds: `transient`, cause `index_mismatch`, `retry_after_ms` 600000. | `..::a_message_the_host_no_longer_holds_refuses_the_read_as_a_mismatch` |

No notice is here: a notice never carries a marked entry, because a notice carries the
session's window and every view the runner accepts cuts through the stretch's newest
numbered message or later, so the window never holds an entry of the stretch.

The session is the OpenCode 2 stand-in of those tests (fixed ids and times), whose rows
above the window were made to count 7 too high, so counting down misses number 1.
