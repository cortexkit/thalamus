# Thalamus budget/v1 request bodies

These are the extension and release parameters seen by the budget-owner stand-in.
`budget_check_samples_record_body_and_carrier_for_head_worker_and_scopeless_runs`
checks the bodies and the carrier separately. The sample `request_id` values stand
in for the run-specific UUIDs checked by the test. The daemon route connection is
bound to the session scope, or left unscoped for a scopeless run. The scope is not
a body member: the three runs send exactly the same release body for the same hold ID.
