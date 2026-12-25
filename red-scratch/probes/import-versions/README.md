# Historical import probes

Run these measurement scripts on a networked x86-64 Linux builder with Python 3,
Node 24, npm, Bash, curl, and tar. Downloads come from the public npm registry. The
recorders use the repository's existing loopback model fixtures, disposable homes,
and disposable project directories. Do not point them at an existing installation.

From the repository root, list the candidate releases or reproduce one row:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 probes/import-versions/probe.py oc list
PYTHONDONTWRITEBYTECODE=1 python3 probes/import-versions/probe.py pi list

scratch=$(mktemp -d)
PYTHONDONTWRITEBYTECODE=1 python3 probes/import-versions/probe.py oc 2.0.22 --scratch "$scratch"
PYTHONDONTWRITEBYTECODE=1 python3 probes/import-versions/probe.py pi 1.6.1 --scratch "$scratch"
```

Each run prints one JSON result and saves it in `$scratch/{oc,pi}-VERSION/result.json`.
Use a new per-version directory for each rerun: the OpenCode source and receiver
must have empty data folders, and Pi must start with an empty session directory.
The scratch tree also contains host logs and the synthetic journals, import body,
or read-back evidence; it does not contain any real chat. Each source is capped at
20 minutes. `not finished` is not a verdict on import compatibility.

`oc list` numerically filters the stable npm `versions` keys of `@opencode/cli` from
2.0.22 through 2.4.5 (inclusive) and checks that this list equals the list published
in `@opencode/cli-linux-x64`. The pinned downloads use `probes/opencode-linux/fetch.sh`;
other Linux x64 tarballs are checked against npm's per-version digest before extraction.
The OpenCode recorder uses inline part storage, like Thalamus. A source store with
already-split parts is not silently treated as a successful round trip.

`pi list` takes stable versions from `@mariozechner/pi-coding-agent` (starting with
0.34.2 to check whether the receiver rewrites a real format-v2 journal; 0.35.0
was the first format-v3 release) and its successor
`@earendil-works/pi-coding-agent` (through the releases before 1.7.0). Both source
and 1.8.0 package tarballs are verified against registry metadata. npm installs
without lifecycle scripts, using the release's declared version floors for its
own Pi libraries so a newer sibling package cannot break an old CLI at startup.
Other dependencies are resolved at installation time. The install's
`package-lock.json` records those versions.

`python3 probes/import-versions/summarize.py oc "$scratch"` (or `pi` in place of `oc`)
prints a Markdown table of all results in a scratch directory. The JSON files also
retain the capture coverage, migration hops, differing fields, and error bodies.
