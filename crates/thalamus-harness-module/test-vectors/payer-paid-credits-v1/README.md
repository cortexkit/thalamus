# Paid credits on a payer record

`payer-records.json` contains synthetic payer sessions and attempts with the
`payer_paid_credits` chain enabled. The payer schema's public version remains 2.
`paid_credits: 1` is routing's estimate for the choice that sent the request;
`null` means unknown. No provider reports its own paid-credit status here, so
`provider_paid_credits` stays `null` on every attempt.

The first request and its resend carry the same mark. A fresh choice on the
same sign-in and admission leaves it out. A stopped request retains the mark
reported for that attempt. The older plugin does not repeat the mark. The
restarted writer still has the queued report's mark when it matches the reply,
and the side question has its own admission.

`08` and `09` are one step whose marked login was refused and which went out
again on a key. As in a real OpenCode chat, only the row of a stored reply names
the admission, a refused or stopped attempt has none. `10` and `11` are the same for a side
question. Each row names what its own request was sent on.

Regenerate with `THALAMUS_PAYER_PAID_CREDITS_SAMPLE_DIR=1 cargo test --locked
-p thalamus-harness-module --features test-support --lib
payer_paid_credits_records_attempts` from a writable checkout. With the variable
unset, that test compares the recorded JSON byte for byte. With a folder's path
as its value, it writes the JSON and the store `payer.db` there.
