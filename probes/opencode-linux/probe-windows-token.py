#!/usr/bin/env python3
"""Compare Node fd and Win32 handle reads inside native OpenCode 2.4.2."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time


PLUGIN = '''
import { readSync, renameSync, writeFileSync } from "node:fs";

export default { id: "thalamus-handle-probe", async setup() {
  const buffer = Buffer.alloc(64);
  const handle = Number(process.env.THALAMUS_BRIDGE_TOKEN_FD);
  let result;
  try {
    result = { nodeBytes: readSync(handle, buffer, 0, buffer.length, null) };
  } catch (error) {
    result = { nodeError: error.code ?? error.name };
    try {
      const { dlopen, ptr } = await import("bun:ffi");
      const lib = dlopen("kernel32.dll", {
        ReadFile: { args: ["ptr", "ptr", "u32", "ptr", "ptr"], returns: "i32" },
        CloseHandle: { args: ["ptr"], returns: "i32" },
      });
      try {
        const size = new Uint32Array(1);
        const ok = lib.symbols.ReadFile(handle, ptr(buffer), buffer.length, ptr(size), null);
        result.nativeReadSucceeded = Boolean(ok);
        result.nativeBytes = size[0];
      } finally {
        result.nativeCloseSucceeded = Boolean(lib.symbols.CloseHandle(handle));
        lib.close();
      }
    } catch (error) {
      result.nativeError = error.code ?? error.name;
    }
  }
  const path = process.env.THALAMUS_HANDLE_PROBE_RESULT;
  writeFileSync(`${path}.tmp`, JSON.stringify(result));
  renameSync(`${path}.tmp`, path);
}};
'''


def run(executable, root):
    import msvcrt

    plugin = root / "plugin"
    plugin.mkdir()
    (plugin / "package.json").write_text(json.dumps({
        "name": "thalamus-handle-probe", "type": "module", "main": "./index.ts",
    }), encoding="utf-8")
    (plugin / "index.ts").write_text(PLUGIN, encoding="utf-8")
    config = root / "opencode.json"
    config.write_text(json.dumps({
        "plugin": [plugin.as_uri()], "enabled_providers": [], "automations": False,
    }), encoding="utf-8")
    evidence = root / "result.json"
    env = {name: value for name, value in os.environ.items() if name.upper() in {
        "PATH", "SYSTEMROOT", "WINDIR", "COMSPEC",
    }} | {
        "THALAMUS_HANDLE_PROBE_RESULT": str(evidence),
        "OPENCODE_CONFIG": str(config), "OPENCODE_DISABLE_MODELS_FETCH": "true",
        "OPENCODE_DISABLE_AUTOUPDATE": "true", "OPENCODE_DISABLE_PROJECT_CONFIG": "true",
        **dict.fromkeys(("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "TMP", "TEMP"), str(root)),
        **{f"XDG_{name.upper()}_HOME": str(root / name) for name in ("config", "data", "state", "cache")},
    }
    read_fd, write_fd = os.pipe()
    with os.fdopen(read_fd, "rb") as reader:
        with os.fdopen(write_fd, "wb") as writer:
            writer.write(b"X" * 64)
        handle = msvcrt.get_osfhandle(reader.fileno())
        os.set_handle_inheritable(handle, True)
        env["THALAMUS_BRIDGE_TOKEN_FD"] = str(handle)
        startup = subprocess.STARTUPINFO(lpAttributeList={"handle_list": [handle]})
        log = root / "server.log"
        with log.open("wb") as output:
            child = subprocess.Popen(
                [str(executable), "serve", "--hostname", "127.0.0.1", "--port", "0", "--print-logs"],
                startupinfo=startup, close_fds=True, env=env, cwd=root,
                stdin=subprocess.DEVNULL, stdout=output, stderr=output,
            )
        try:
            deadline = time.monotonic() + 20
            while child.poll() is None and not evidence.exists() and time.monotonic() < deadline:
                time.sleep(0.1)
            if evidence.exists():
                print(evidence.read_text(encoding="utf-8"))
            else:
                print(log.read_text(encoding="utf-8", errors="replace")[-4000:], file=sys.stderr)
                sys.exit("OpenCode did not report the inherited pipe read")
        finally:
            child.terminate()
            child.wait()


if __name__ == "__main__":
    if os.name != "nt" or len(sys.argv) != 2:
        sys.exit("Usage (native Windows): python3 probe-windows-token.py path/to/opencode.exe")
    with tempfile.TemporaryDirectory(prefix="thalamus-handle-") as folder:
        run(Path(sys.argv[1]).resolve(strict=True), Path(folder))
