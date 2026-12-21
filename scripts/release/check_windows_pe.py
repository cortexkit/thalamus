"""Check normal and delay-load DLL imports of a shipping Windows PE image."""

import argparse
from pathlib import Path
import re
from struct import unpack_from


MACHINES = {"windows-x64": 0x8664, "windows-arm64": 0xAA64}
PE_SUFFIXES = {".exe", ".dll", ".node"}
# Redistributable and debug runtimes are not part of the Windows 10+ baseline.
# Windows' ucrtbase.dll and api-ms-win-crt-* API sets are not on this list.
MSVC_RUNTIME = re.compile(
    r"(?:vcruntime|msvcp|msvcr|msvcm|concrt|vcomp|vcamp|vccorlib).*|mfcm?\d.*|atl(?:\d.*)?|ucrtbased"
)


def check_runtime_name(name):
    basename = name.lower().replace("\\", "/").rsplit("/", 1)[-1].rstrip(" .")
    if MSVC_RUNTIME.fullmatch(basename.removesuffix(".dll")):
        raise ValueError(f"requires or ships an MSVC runtime DLL: {name}")


def dos_pe_offset(data, start):
    if data[start:start + 2] == b"MZ" and start + 64 <= len(data):
        offset, = unpack_from("<I", data, start + 60)
        if offset >= 64 and data[start + offset:start + offset + 4] == b"PE\0\0":
            return start + offset
    return None


def reject_embedded_pe(data, start=0):
    # A DOS signature alone also occurs in ordinary data. Check that its header
    # actually points to a PE signature before refusing an uninspected payload.
    while (start := data.find(b"MZ", start)) != -1:
        if dos_pe_offset(data, start) is not None:
            raise ValueError(f"embedded PE at file offset {start:#x} is not supported")
        start += 2


class Image:
    def __init__(self, data, target):
        self.data = data
        pe = dos_pe_offset(data, 0)
        if pe is None or pe + 24 > len(data):
            raise ValueError("missing or truncated DOS/PE header")
        machine, count, _, _, _, optional_size, flags = unpack_from("<HHIIIHH", data, pe + 4)
        if machine != MACHINES[target]:
            raise ValueError(f"PE machine {machine:#06x} does not match {target}")
        if not flags & 2 or not 1 <= count <= 96:
            raise ValueError("invalid executable COFF header")
        optional = pe + 24
        sections = optional + optional_size
        if optional_size < 112 or sections + 40 * count > len(data):
            raise ValueError("truncated optional header or section table")
        if unpack_from("<H", data, optional)[0] != 0x20B:
            raise ValueError("expected a PE32+ optional header")
        self.base, = unpack_from("<Q", data, optional + 24)
        image_size, header_size = unpack_from("<II", data, optional + 56)
        if not sections + 40 * count <= header_size <= min(len(data), image_size):
            raise ValueError("invalid size of PE headers")
        directory_count, = unpack_from("<I", data, optional + 108)
        if 112 + 8 * directory_count > optional_size:
            raise ValueError("truncated PE data directories")
        self.directories = [unpack_from("<II", data, optional + 112 + 8 * i)
                            for i in range(directory_count)]

        # Map only bytes backed by the file, never zero-filled virtual data.
        self.ranges = [(0, header_size, 0)]
        virtual_ranges = [(0, header_size)]
        file_ranges = [(0, header_size)]
        for i in range(count):
            virtual_size, rva, raw_size, raw = unpack_from("<IIII", data, sections + 40 * i + 8)
            mapped_size = max(virtual_size, raw_size)
            if mapped_size:
                if rva + mapped_size > image_size:
                    raise ValueError("PE section extends past the image")
                virtual_ranges.append((rva, rva + mapped_size))
            if raw_size:
                if raw + raw_size > len(data):
                    raise ValueError("truncated PE section data")
                file_ranges.append((raw, raw + raw_size))
                self.ranges.append((rva, rva + raw_size, raw))
        for ranges in (virtual_ranges, file_ranges):
            ranges.sort()
            if any(end > next_start for (_, end), (next_start, _) in zip(ranges, ranges[1:])):
                raise ValueError("overlapping PE sections or headers")

    def file_range(self, rva, size):
        if rva > 0:
            for start, end, raw in self.ranges:
                if start <= rva and rva + size <= end:
                    return raw + rva - start, raw + end - start
        raise ValueError(f"RVA {rva:#x} is not backed by PE file data")

    def dll_name(self, rva):
        start, limit = self.file_range(rva, 1)
        end = self.data.find(b"\0", start, limit)
        if end == -1 or not re.fullmatch(rb"[ -~]+", self.data[start:end]):
            raise ValueError(f"invalid DLL name at RVA {rva:#x}")
        return self.data[start:end].decode("ascii")

    def imports(self, index, width):
        if index >= len(self.directories):
            return
        rva, size = self.directories[index]
        if rva == size == 0:
            return
        if size < width:
            raise ValueError("truncated import directory")
        offset, _ = self.file_range(rva, size)
        for start in range(offset, offset + size - width + 1, width):
            fields = unpack_from(f"<{width // 4}I", self.data, start)
            if not any(fields):
                return
            if index == 1:
                name = fields[3]
            else:
                attrs, name = fields[:2]
                if attrs not in (0, 1):
                    raise ValueError(f"invalid delay-load attributes {attrs:#x}")
                # The older delay descriptor stores VAs rather than RVAs.
                if attrs == 0:
                    name -= self.base
            yield self.dll_name(name)
        raise ValueError("import directory has no null descriptor")


def inspect_image(data, target, label):
    try:
        image = Image(data, target)
        reject_embedded_pe(data, start=2)
        imports = []
        for kind, index, width in (("normal", 1, 20), ("delay-load", 13, 32)):
            try:
                for name in image.imports(index, width):
                    check_runtime_name(name)
                    imports.append((kind, name))
            except ValueError as error:
                raise ValueError(f"{kind} imports: {error}") from error
        return imports
    except ValueError as error:
        raise ValueError(f"{label}: {error}") from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=MACHINES)
    parser.add_argument("image", type=Path)
    args = parser.parse_args()
    try:
        imports = inspect_image(args.image.read_bytes(), args.target, args.image)
    except (OSError, ValueError) as error:
        parser.exit(1, f"Windows release: {error}\n")
    print(f"{args.image}: {args.target}, {len(imports)} DLL imports, no MSVC runtime DLLs")
    for kind, name in imports:
        print(f"  {kind}: {name}")


if __name__ == "__main__":
    main()
