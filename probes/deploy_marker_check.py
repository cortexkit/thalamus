#!/usr/bin/env python3
"""Check whether a string can be used to tell two builds of this binary apart.

Verifying a deploy by looking for a string the change introduces is only sound if that
string reaches the binary at all, and not every string literal does. The compiler is free
to compare a `match` arm without ever emitting the text as data, so a literal that is
plainly present in the source can be entirely absent from the build. A check resting on one
of those reads zero against every build ever made, which looks exactly like a deploy that
did not take -- and the natural response to that reading is to redeploy a binary that was
already correct, watch the check fail again, and escalate.

Whether a given literal survives is not decidable from the source. In this binary,
`transform_failed` appears in shipped code and does not survive; `store_write_failed`, in
the same syntactic position two files away, does. So this asks the only authority that can
answer -- a build made from source that certainly contains the string.

Match the marker as a SUBSTRING, never as a whole line. Adjacent literals are emitted with
no separator between them, so a marker usually shares its line with its neighbours:

    mid_latencytransform_configuredtransform_installedvalue_leg...

An anchored search over that finds nothing in any build ever made, which is the same false
alarm this script exists to prevent, arriving through the search rather than the marker.

Usage:
    probes/deploy_marker_check.py <binary> <marker> [<marker> ...]

Exit codes:
    0  every marker is usable
    1  at least one marker is unusable, and must not be used to judge a deploy
    2  the check could not run, or could not prove itself able to find anything
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

# Present in any build of this binary. If a run cannot find this, the extraction itself is
# broken and every "absent" result it reports is meaningless rather than informative.
REACH_CONTROL = "ck-thalamus"

# Leading bytes of the executable formats this may be pointed at: Mach-O in its 32-bit,
# 64-bit, and universal forms, and ELF. Checked because the reach-control alone does not
# establish that the argument is a build at all -- the manifest declaring this binary's name
# contains that name too, so a mistyped path to a text file passes the control and every
# marker then reads absent. That verdict is indistinguishable from a genuinely unusable
# marker, and sends the reader to change a marker that was fine.
EXECUTABLE_MAGIC = (
    b"\xfe\xed\xfa\xce",
    b"\xfe\xed\xfa\xcf",
    b"\xce\xfa\xed\xfe",
    b"\xcf\xfa\xed\xfe",
    b"\xca\xfe\xba\xbe",
    b"\x7fELF",
)


def strings_in(binary: Path) -> str:
    """Every printable run in the binary, as one searchable blob."""
    try:
        result = subprocess.run(
            ["strings", "-a", str(binary)],
            capture_output=True,
            text=True,
            check=True,
        )
    except FileNotFoundError:
        sys.exit("cannot run `strings`; install binutils or use the system one")
    except subprocess.CalledProcessError as error:
        sys.exit(f"`strings` failed on {binary}: {error}")
    return result.stdout


def main(argv: list[str]) -> int:
    if len(argv) < 3:
        sys.exit(__doc__)

    binary = Path(argv[1])
    markers = argv[2:]
    if not binary.is_file():
        sys.exit(f"no such binary: {binary}")

    with binary.open("rb") as handle:
        magic = handle.read(4)
    if magic not in EXECUTABLE_MAGIC:
        print(f"CANNOT VERIFY: {binary} is not an executable image.")
        print("Markers cannot be judged against it; every one would read absent.")
        return 2

    blob = strings_in(binary)

    # Prove the extraction can find something before trusting it to report absence.
    if REACH_CONTROL not in blob:
        print(f"CANNOT VERIFY: the control {REACH_CONTROL!r} is missing from {binary}.")
        print("Every absence this run would report is unproven. Fix the check first.")
        return 2

    unusable = []
    for marker in markers:
        count = blob.count(marker)
        if count:
            print(f"  usable    {marker}  ({count} occurrence(s))")
        else:
            print(f"  UNUSABLE  {marker}  (absent from a build whose source contains it)")
            unusable.append(marker)

    if unusable:
        print()
        print("These markers cannot distinguish two builds and must not be used to judge a")
        print("deploy: they read zero against every build, including a correct one. Pick a")
        print("different string, or verify the deploy by a symbol instead.")
        return 1

    print()
    print(f"All {len(markers)} marker(s) reach the binary and can carry a deploy check.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
