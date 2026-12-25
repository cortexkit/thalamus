# The `prepare` requests that Agents and Projects sends

`prepare-others.json` is an unchanged copy from `test-vectors/agent-data-refs-v1` of Agents and
Projects, as tagged at its commit `553fdba6`: the `agent_data.prepare` requests that the
participants of a move get, with the member `others` for those that list the feature
`prepare_others`. All names in it are made up. The reference kinds are none of this module's.

`prepare_requests_of_agents_and_projects_decode` in `src/wire/agent_data/tests.rs` decodes each
request from the file's own bytes. The files here don't change; a later set gets a folder of its
own.
