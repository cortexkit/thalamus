#!/usr/bin/env python3
"""Attach harmless context to the one marked G8 UserPromptSubmit turn."""

import json
import sys


def main():
    event = json.load(sys.stdin)
    if '[G8_REMINDER]' in event.get('prompt', ''):
        print(json.dumps({'hookSpecificOutput': {
            'hookEventName': 'UserPromptSubmit',
            'additionalContext': 'Only use files in this temporary G8 project. This is harmless fixture context.'}}))


if __name__ == '__main__':
    main()
