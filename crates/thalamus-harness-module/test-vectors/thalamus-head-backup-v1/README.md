# When a chat's new messages aren't backed up from this computer

What `session.head` answers for one chat while its backup stops and goes on again (llm-runner
contract, section 9.43). Third-Party Harnesses declares `head_backup` from 0.1.8 on. The files are
one chat in the order of their numbers, and only `backup` and `updated_at` change:

| File | What happened | `backup` |
|---|---|---|
| `01-backed-up` | Everything is backed up. | absent |
| `02-behind` | For 15 minutes, no new message could be backed up. | `behind` |
| `03-backed-up-again` | The backup caught up. | absent |
| `04-elsewhere` | Another computer backs this chat up. | `elsewhere` |
| `05-elsewhere-for-another-cause` | The same state with another cause: `since_ms` stays. | `elsewhere` |
| `06-backed-up-again` | This computer backs the chat up again. | absent |
| `07-stopped` | The backup was refused, and nothing tries again by itself. | `stopped` |
| `08-backed-up-again` | The next start of Third-Party Harnesses tried again, and it went. | absent |

`behind` counts from the moment at which this computer first saw waiting work. It is said after 15
minutes, so `updated_at` is at least that much later than `since_ms`. `07-stopped` has the shape of
every refusal that doesn't end by itself; here one record was too large.

Every id and time is made up. To record the set again:

```sh
THALAMUS_HEAD_BACKUP_SAMPLES="$PWD/crates/thalamus-harness-module/test-vectors/thalamus-head-backup-v1" \
  cargo test --locked -p thalamus-harness-runner --features test-support --lib head_backup_samples
```

Without the variable the test compares its answers with these files. Check them with
`sha256sum -c SHA256SUMS`.
