# Personal window terminal probe

Run on a networked Linux build host from the repository root:

```sh
bash probes/own-window/run.sh 2.6.7
bash probes/own-window/run.sh 2.7.0
bash probes/own-window/run.sh pi
```

Give a case such as `80-light` as a second argument to select one run. The
driver uses a temporary HOME, mock model, and a copy of the versioned plugin
with only its Subc client and discovery module replaced. The captured files
in `target/own-window/` contain the rendered panel/status line and dialog. No
installed service, config, or chat is used.

OpenCode's config names the loader directory, not the version directory. Its
`package.json` needs `"type": "module"` and an `exports` map with `"."`
for the server entry and `"./tui"` for the TUI entry. Here the TUI entry
imports the production `.ts` window by absolute path; no JSX transform or
installed `node_modules` in the version directory is part of the probe.
The installed loader uses `entry.ts` and `window.ts` for these two exports.
