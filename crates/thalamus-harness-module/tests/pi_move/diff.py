"""Prints every path where the first half's reads and the second half's differ, apart from
`call_carrier` members: python3 diff.py <PI_MOVE_IN>."""
import json, sys, pathlib
folder = pathlib.Path(sys.argv[1])
before = json.loads((folder / "before.json").read_text())
def walk(a, b, path, out):
    if isinstance(a, dict) and isinstance(b, dict):
        for key in sorted(set(a) | set(b)):
            if key == "call_carrier":
                continue
            walk(a.get(key, "<absent>"), b.get(key, "<absent>"), f"{path}.{key}", out)
    elif isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            out.append(f"{path}: length {len(a)} != {len(b)}")
        for index, (x, y) in enumerate(zip(a, b)):
            walk(x, y, f"{path}[{index}]", out)
    elif a != b:
        out.append(f"{path}: {json.dumps(a)[:300]} != {json.dumps(b)[:300]}")
for name in ("read", "history"):
    after = folder / f"after-{name}.json"
    if after.exists():
        out = []
        walk(before[name], json.loads(after.read_text()), name, out)
        print(f"== {name}: {len(out)} differences")
        print("\n".join(out[:60]))
