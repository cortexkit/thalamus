#!/usr/bin/env python3
"""Copy the pinned client-only JavaScript graph into the two personal plugins."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import tarfile

PIN = "3b52fd6a2c05199757f9b153ec99817036f9c5b96e746201dbf22fc52d86ba46"
IMPORT = re.compile(rb'''(?:^(?:import|export) [^\n]*?\bfrom\s+|^import\s+|\bimport\(\s*)["']([^"']+)["']''', re.M)
ROOT = Path(__file__).resolve().parent.parent


def build(archive, license_file):
    def read(name):
        with archive.extractfile(f"package/{name}") as file:
            return file.read()

    package = json.loads(read("package.json"))
    if package["name"] != "@cortexkit/subc-client" or package["license"] != "MIT":
        raise ValueError("unexpected client package or license")
    files = {}
    todo = [package["exports"]["./consumer"]["import"].removeprefix("./dist/")]
    while todo:
        name = todo.pop()
        if name in files:
            continue
        if not re.fullmatch(r"[a-z0-9-]+\.js", name):
            raise ValueError(f"unexpected file: {name}")
        text = files[name] = read(f"dist/{name}")
        for specifier in IMPORT.findall(text):
            specifier = specifier.decode()
            if specifier.startswith("./"):
                todo.append(specifier[2:])
            elif not specifier.startswith("node:"):
                raise ValueError(f"unexpected dependency: {specifier}")
    files["LICENSE"] = license_file.read_bytes() if license_file else read("LICENSE")
    files["README.md"] = (
        "# CortexKit service client (generated)\n\n"
        f"- Source: `@cortexkit/subc-client` {package['version']} (MIT).\n"
        f"- Source archive SHA-256: `{PIN}`.\n\n"
        "This is the built JavaScript reachable from the package's `consumer.js`.\n"
        "Do not edit these files. Regenerate both copies from the repository root with\n"
        "`python3 probes/vendor_subc_client.py <archive> --license <source LICENSE>`.\n"
    ).encode()
    return files


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--license", type=Path, help="source license if absent from the archive")
    args = parser.parse_args()
    with args.archive.open("rb") as file:
        if hashlib.sha256(file.read()).hexdigest() != PIN:
            parser.error("the client archive does not match the pinned SHA-256")
        file.seek(0)
        with tarfile.open(fileobj=file, mode="r:gz") as archive:
            files = build(archive, args.license)
    for plugin in ("opencode2-plugin", "pi-extension"):
        dest = ROOT / plugin / "thalamus/vendor/subc-client"
        dest.mkdir(exist_ok=True)
        for file in dest.glob("*.js"):
            if file.name not in files:
                file.unlink()
        for name, payload in files.items():
            (dest / name).write_bytes(payload)
    print(f"Vendored {len(files) - 2} JavaScript files in each plugin.")


if __name__ == "__main__":
    main()
