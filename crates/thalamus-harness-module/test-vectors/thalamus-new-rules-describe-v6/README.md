# `role.describe` with a subscription that leaves the live words out

Version 6 adds one group on all four harnesses. With `subscribe_lanes`, `session.subscribe` takes
`lanes: ["control"]` and then sends the stored messages, tool calls and runs without the live
words. Everything else is unchanged from version 5.
