#!/bin/sh
# Test stand-in for the Pi executable. It records its environment exactly as the host
# built it, before an interpreter can add variables of its own (the macOS python3 shim
# adds several), then becomes the Python fake in the same process.
here=$(/usr/bin/dirname "$0")
/usr/bin/env > "$here/env-$$.txt"
exec python3 "$here/fake_pi.py" "$@"
