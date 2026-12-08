# Native OpenCode 2.4.6 on Windows

Run from the repository root in Git Bash. Stage the release before running the
probe. On an offline builder, pass the downloaded ZIP as the fetch script's
third argument; the same pinned SHA-256 is checked before extraction. Set
`WINDOWS_OPENCODE_VERSION=2.4.5` to stage the rollback release. Do not commit the
archive or the executable.

```sh
bash probes/opencode-linux/fetch-windows.sh target/opencode-win x64
python3 probes/opencode-linux/probe-windows-token.py target/opencode-win/opencode.exe
```

The probe launches `opencode serve` with a temporary profile and a fixture
plugin. It passes a Win32 pipe handle the same way the holder does: through the
process handle list, with just the handle number in `THALAMUS_BRIDGE_TOKEN_FD`.
The plugin tries Node's fd API first and, if that throws, repeats the read with
`ReadFile` from `bun:ffi`. The result reports counts or error names, never the
pipe contents. This probe needs native Windows Python and no Rust build.

A `nodeError` alongside `nativeReadSucceeded: true` and `nativeBytes: 64`
means the native handle read worked where Node's fd API did not. Both OpenCode
plugin entry paths have a native-read fallback on Windows. This probe checks
the token read, not whether the runner can forward a turn. Windows builds are
not currently published.
