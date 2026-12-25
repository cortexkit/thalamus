"""Registry, subprocess and HTTP helpers for disposable import probes."""

import base64
import hashlib
import json
import os
import re
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
OC = "@opencode/cli"
OC_LINUX = "@opencode/cli-linux-x64"
PI = "@earendil-works/pi-coding-agent"
PI_OLD = "@mariozechner/pi-coding-agent"
PNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC"


def encoded(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()


def registry(package, version=None):
    url = "https://registry.npmjs.org/" + urllib.parse.quote(package, safe="@")
    if version:
        url += "/" + version
    request = urllib.request.Request(url, headers={"Accept": "application/vnd.npm.install-v1+json"})
    with urllib.request.urlopen(request, timeout=30) as reply:
        return json.load(reply)


def versions(host):
    def select(package, low, high):
        for version in registry(package)["versions"]:
            if re.fullmatch(r"\d+\.\d+\.\d+", version) and low <= key(version) <= high:
                yield version

    def key(version):
        return tuple(map(int, version.split(".")))

    if host == "oc":
        sources = set(select(OC, (2, 0, 22), (2, 4, 5)))
        binaries = set(select(OC_LINUX, (2, 0, 22), (2, 4, 5)))
        if sources != binaries:
            raise RuntimeError(f"CLI and Linux binary lists differ: {sources ^ binaries}")
        return sorted(sources, key=key)
    return sorted(select(PI_OLD, (0, 34, 2), (0, 73, 99)), key=key) + sorted(
        select(PI, (0, 74, 0), (1, 6, 99)), key=key,
    )


def tarball(package, version, path):
    dist = registry(package, version)["dist"]
    url = dist["tarball"]
    if urllib.parse.urlsplit(url).netloc != "registry.npmjs.org":
        raise ValueError(f"Unexpected registry archive URL: {url}")
    with urllib.request.urlopen(url, timeout=60) as reply:
        blob = reply.read()
    integrity = dist.get("integrity")
    if integrity:
        actual = "sha512-" + base64.b64encode(hashlib.sha512(blob).digest()).decode()
        if actual != integrity:
            raise RuntimeError(f"npm integrity mismatch for {package}@{version}")
    elif hashlib.sha1(blob).hexdigest() != dist["shasum"]:
        raise RuntimeError(f"npm shasum mismatch for {package}@{version}")
    path.write_bytes(blob)
    return hashlib.sha256(blob).hexdigest()


def environment(home):
    home.mkdir(exist_ok=True, parents=True)
    return {"HOME": str(home), "PATH": os.environ["PATH"], "LANG": "C.UTF-8",
            "TMPDIR": str(home), "NO_PROXY": "127.0.0.1,localhost"}


class HTTPError(RuntimeError):
    def __init__(self, path, status, body):
        self.path, self.status, self.body = path, status, body
        super().__init__(f"{path}: HTTP {status}: {body.decode(errors='replace')}")


def http(url, path, body=None, *, method=None, timeout=15, headers=None):
    request = urllib.request.Request(url + path, method=method, headers=headers or {})
    if body is not None:
        request.data = body if isinstance(body, bytes) else encoded(body)
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as reply:
            return reply.read()
    except urllib.error.HTTPError as error:
        raise HTTPError(path, error.code, error.read()) from error


@contextmanager
def child(args, log, *, cwd, env, **kwargs):
    with log.open("wb") as stderr:
        proc = subprocess.Popen(args, cwd=cwd, env=env, stderr=stderr, **kwargs)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            for pipe in (proc.stdin, proc.stdout):
                if pipe is not None:
                    pipe.close()
