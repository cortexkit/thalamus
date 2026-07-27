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

CHOOSING THE MARKER IS THE PART THAT GOES WRONG, and this script cannot catch it. A marker
must be a string the change INTRODUCES. A field name that already existed, or a word common
enough to appear anyway, reads PRESENT in every build including ones predating the change by
weeks -- a correct answer to "is it there", and a useless one for "was this deployed". Both
mistakes are easy to make and produce confident output. Before trusting a marker, check it
is ABSENT from a build made before the change; if it is not, it is not a marker.

PLACING A BINARY CHANGES ITS BYTES, so a whole-file digest is not an identity. Signing
rewrites the signature inside a Mach-O, and signing after copying is what stops the kernel
refusing to execute the copy -- so the digest of a deployed file cannot match the artifact
it came from. The file size can change too: the linker leaves an ad-hoc signature in
place, and replacing it resizes the file the first time, though not on any signing after
that. A digest is therefore the reliable disagreement and size only sometimes disagrees,
which is worse, since a check that usually passes is trusted more than one that never
does. A deploy check comparing either one
reports every correct placement as wrong, which sends the reader to replace a binary that
was already right. `--against` therefore compares the LINK-TIME IDENTITY first, which
signing does not touch, and says so when two files are the same build despite differing
digests.

TWO QUESTIONS, AND THEY MUST NOT BE ASKED OF THE SAME BINARY. "Is this marker usable?" is
answered against a build whose source certainly contains it. "Is this marker present?" is
then asked of the deployed file. Ask only the second and an absent marker is ambiguous: it
means either the deploy is old or the marker never survives, and those call for opposite
responses. So `--against` takes the reference build and makes the check say which.

Usage:
    probes/deploy_marker_check.py <binary> <marker> [<marker> ...]
    probes/deploy_marker_check.py <binary> --against <reference> <marker> [...]

Exit codes:
    0  every marker is usable (or, with --against, present in the binary)
    1  a marker is unusable, or -- with --against -- proven absent from the binary
    2  the check could not run, could not prove itself able to find anything, or was
       given a reference that cannot settle the question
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


class CannotMeasure(Exception):
    """A property could not be read from a file, so no comparison using it is valid."""


def build_identity(binary: Path) -> str:
    """The linker's UUID for `binary`, which identifies the build rather than the file.

    Signing rewrites bytes inside a Mach-O, so a whole-file digest distinguishes a
    re-signed copy from the artifact it was copied from -- and re-signing after placing a
    binary is exactly what stops the kernel refusing to execute it. A digest taken across
    that step reports every correct deploy as wrong, and the natural response is to
    replace a binary that was already right. This value is assigned at link time from the
    build's own contents and is not touched by signing, so it survives the placement
    ritual while still differing between genuinely different builds.

    Raises rather than returning a sentinel when the value cannot be read. A sentinel
    compares equal to itself, so two unreadable files would report the strongest possible
    agreement from two measurements that did not happen -- and a caller has to remember to
    guard against that every single time. Refusing at the point of measurement means an
    unmeasured value cannot reach a comparison at all.
    """
    try:
        with binary.open("rb") as handle:
            if handle.read(4) not in EXECUTABLE_MAGIC:
                raise CannotMeasure(f"{binary} is not an executable image")
    except OSError as error:
        raise CannotMeasure(f"cannot read {binary}: {error}") from error
    try:
        result = subprocess.run(
            ["otool", "-l", str(binary)], capture_output=True, text=True, check=True
        )
    except FileNotFoundError as error:
        raise CannotMeasure("cannot run `otool`") from error
    except subprocess.CalledProcessError as error:
        raise CannotMeasure(f"`otool` failed on {binary}: {error}") from error
    lines = result.stdout.splitlines()
    for index, line in enumerate(lines):
        if "LC_UUID" in line:
            for following in lines[index : index + 4]:
                fields = following.split()
                if len(fields) == 2 and fields[0] == "uuid":
                    return fields[1]
    raise CannotMeasure(f"{binary} carries no link identity")


def usable_in(blob: str, binary: Path, markers: list[str]) -> list[str]:
    """The markers that reach `binary`, aborting if the extraction cannot prove itself."""
    if REACH_CONTROL not in blob:
        print(f"CANNOT VERIFY: the control {REACH_CONTROL!r} is missing from {binary}.")
        print("Every absence this run would report is unproven. Fix the check first.")
        raise SystemExit(2)
    return [m for m in markers if blob.count(m)]


def main(argv: list[str]) -> int:
    if len(argv) < 3:
        sys.exit(__doc__)

    binary = Path(argv[1])
    rest = argv[2:]
    reference: Path | None = None
    if rest and rest[0] == "--against":
        if len(rest) < 3:
            sys.exit(__doc__)
        reference = Path(rest[1])
        rest = rest[2:]
        if not reference.is_file():
            sys.exit(f"no such reference build: {reference}")
    markers = rest
    if not binary.is_file():
        sys.exit(f"no such binary: {binary}")

    with binary.open("rb") as handle:
        magic = handle.read(4)
    if magic not in EXECUTABLE_MAGIC:
        print(f"CANNOT VERIFY: {binary} is not an executable image.")
        print("Markers cannot be judged against it; every one would read absent.")
        return 2

    blob = strings_in(binary)

    if reference is not None:
        # Settle usability against the reference FIRST, so an absence below can only mean
        # the binary predates the marker.
        with reference.open("rb") as handle:
            if handle.read(4) not in EXECUTABLE_MAGIC:
                print(f"CANNOT VERIFY: {reference} is not an executable image.")
                return 2
        usable = usable_in(strings_in(reference), reference, markers)
        missing_from_reference = [m for m in markers if m not in usable]

        # A marker absent from the reference has two possible causes with opposite
        # remedies, and the binary under test can often tell them apart: if the marker is
        # in THAT build, it demonstrably survives compilation, so the reference is simply
        # older than the marker and the fault is in the argument, not the marker.
        stale_reference = [m for m in missing_from_reference if m in blob]
        for marker in stale_reference:
            print(f"  BAD REFERENCE  {marker}  (in {binary.name}, so it does survive;")
            print(f"                 {reference.name} predates it and cannot judge it)")
        if stale_reference:
            print()
            print("Those markers are fine. The reference build is older than they are, so it")
            print("cannot settle whether they survive. Use a build made from source that")
            print("certainly contains them.")
            return 2

        undecidable = [m for m in missing_from_reference if m not in blob]
        for marker in undecidable:
            print(f"  CANNOT VERIFY  {marker}  (in neither build)")
        if undecidable:
            print()
            print("Absent from both builds, so this run cannot tell an unusable marker from")
            print("one that postdates them both. Supply a reference built from source that")
            print("contains the marker.")
            return 2

        # If both builds carry the same link-time identity they are the same build, which
        # settles the question without consulting markers at all. Refused rather than
        # assumed when either value is unreadable: two absences compare equal, which would
        # report the strongest possible agreement from a failed measurement.
        try:
            mine = build_identity(binary)
            same_build = mine == build_identity(reference)
        except CannotMeasure:
            # Fall through to the marker comparison, which reports its own inability to
            # measure. An identity that could not be read decides nothing either way.
            mine, same_build = None, False
        if same_build:
            print(f"  SAME BUILD  {binary.name} and {reference.name} share link identity {mine}")
            print()
            print("Identical builds, so every usable marker is necessarily present. Note this")
            print("holds even though their file digests differ, which signing alone explains.")
            return 0

        present = usable_in(blob, binary, usable)
        for marker in usable:
            if marker in present:
                print(f"  PRESENT   {marker}")
            else:
                print(f"  ABSENT    {marker}  (usable, so {binary.name} predates it)")
        missing = [m for m in usable if m not in present]
        print()
        if missing:
            print(f"{binary} is missing {len(missing)} of {len(usable)} usable marker(s), so")
            print("it was built before those changes.")
            return 1
        print(f"{binary} carries every one of the {len(usable)} usable marker(s).")
        return 0

    usable_in(blob, binary, [])  # prove the extraction before reporting any absence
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
