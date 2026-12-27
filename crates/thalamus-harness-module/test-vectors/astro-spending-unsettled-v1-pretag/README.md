# Spending Tracker: replies to Routing

Private Linux test, Astrocyte `7193b2077de6b5f02644f55be877443c4c078ee4`, Budget 0.1.23. Do not enable a writer based on this recording. No provider, real sign-in or approval was used.

`routing-pair.json` is an ordered list. `request` and `reply` are the original JSON body strings, including the method and result envelopes. The real Spending Tracker handler answered on four test routes bound as `striatum`. Each row includes the capabilities of its own route. The daemon was simulated; Routing was not running. The check did not sleep for 30 seconds. Times and the reservation ID are examples, not live permissions.

The first five checks run before totals load. A caller that declares `spending-unsettled/v1` gets `wait`, with no spending permission. The old route and an unknown future version get the old refusal. The next check follows a real load of the empty test ledger. Retries of the same $0.80512 estimate use one reservation. A changed sign-in or a quote one nanodollar higher on that reservation gets `placement_mismatch`. A different request one nanodollar over the remaining $4.19488 gets a real refusal.

Keep the original request, key, model, price, run and deadline on retry. Only a new `allow` permits spending. The runner owns the deadline. Routing passes back the original choice with its temporary refusal. A call to an older owner must not restart that deadline.
