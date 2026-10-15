#!/usr/bin/env python3
"""Save an executable-bound release profile from Cargo's JSON message stream."""
import argparse
import json
from pathlib import Path
import sys

from measurements import build_receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--gateway', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    receipt = build_receipt(args.gateway, [json.loads(line) for line in sys.stdin if line.strip()])
    args.output.write_text(json.dumps(receipt, indent=2) + '\n')


if __name__ == '__main__':
    main()
