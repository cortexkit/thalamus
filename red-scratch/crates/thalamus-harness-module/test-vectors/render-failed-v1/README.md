# render-failed-v1

What Agent Runner (`thalamus-harness-module`) sends and answers when a host can't render
an accepted compaction view (compaction contract 0.4.8, W6.5 `render_failed` and W6.6a).
Recorded from the runner's own code by its tests, not written by hand; run the tests named
below with `THALAMUS_WRITE_RENDER_FAILED_SAMPLES=1` to record them again.

## What the runner does

A host reports a failure for applied view version `V`, at one `replace` (`mid`, `part`,
`field`), at a message (`mid`), or nowhere it can name. The runner keeps a fallback beside
the applied view that only moves forward, and each move owes the provider one report:

| Fallback reached | Served from then on | Report (`view_refused`, `refusal`) |
| --- | --- | --- |
| skip `mid`/`part` | view `V` without every `replace` of that part | `{"code": "render_failed", "mid", "part", "field"?}` |
| no view | no view at all, as for a session with none applied | `{"code": "render_failed", "mid"}`, or `{"code": "render_failed"}` when the host named no message |

A skip is taken only at the first failure of a version, only when the view has a `replace`
of the named part, and only when the view without them still applies to the history under
the session's rules. Anything else, and any failure under a skip, renders no view. A
no-view report never names a part. A version reports at most twice (skip, then no view).
Reports go only to a provider whose latest Setup declared `compaction-render-failed/v1`;
the fallback applies either way. A newer applied view renders whole again.

## Files

| File | Contents | Recorded by |
| --- | --- | --- |
| `notice-skip-part.json` | The `compaction.notice` call after a host failed to render the `attachments` replacement of part `1` of `message-b` under view 7: the view is served without that part's replaces. | `neutral::session::render_failed_tests::the_recorded_samples_are_what_the_runner_sends` |
| `notice-no-view-message.json` | The notice after a second failure of view 7, at message `message-b`, under that skip: no view is served, and the report names the message alone. It is the version's second report; the first was the skip's. | same |
| `notice-no-view-unlocated.json` | The notice after a first failure of view 7 that named no location: no view is served, and the report names nothing. | same |
| `route-answers.json` | Two calls of the hosts' route (`/oc2/step/render_failed`, `/pi/step/render_failed`) on one session, each with its body's report fields and the runner's answer: the first moved the fallback (`retry: true`, the host plans and renders the step again), the second could move nothing more (`retry: false`, the host refuses the step as before). | `runner::compaction::render_failed_tests::opencode2_a_failed_render_renders_the_next_step_with_no_view` |
| `stored-views-skip.json` | A session's views as the runner stores them after a skip: the applied view unchanged, with `render_fallback` beside it. A build from before the fallback reads it, serves the view whole, and drops the member when it rewrites the views. | `neutral::views::render_failed_tests::the_recorded_stored_views_are_what_the_runner_stores` |
| `SHA256SUMS` | SHA-256 of every file above, this README included. Check with `sha256sum -c SHA256SUMS`. | |

Each notice's `events` entry has the same shape as the contract's own samples,
`test-vectors/compaction-v2/notice-render-failed-{part,message,unlocated}-request.json` in
`cortexkit-role-compaction` 0.4.8; `render_failed_notices_match_the_contracts_samples`
checks that the runner's outbox, under those samples' conditions, builds them byte for byte.
The notices here also carry what every notice of a session carries: its applied view, its
newest entry and its conditions.

## The route

`POST /oc2/step/render_failed`, body `{session_id, view_version, edit?: {mid, part?, field?}}`.
`POST /pi/step/render_failed`, body `{view_version, edit?: {mid, part?, field?}}`, inside the
extension's usual request envelope (`protocol_version`, `request_id`, `session_id`), whose
session the request's session token admits. Both are authorized as the step routes beside
them, answered at once (never through a report queue), and answer
`{"accepted": true, "retry": <whether the fallback moved>}`. A repeat of one request id
gets the answer the first got. A body outside these shapes is answered
`{"accepted": false, "reason": "invalid_request"}`, an `edit` without its `mid` among them.
A `field` without a `part` is dropped from the location.

The `request` objects in `route-answers.json` are the report fields the route reads; the
session field and envelope are left out.
