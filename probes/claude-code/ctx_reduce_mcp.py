#!/usr/bin/env python3
"""Offer one local MCP tool over stdio, without connecting to any daemon or service."""

import json
import sys


TOOL_NAME = 'magic-context_ctx_reduce'
WIRE_NAME = 'mcp__subc__' + TOOL_NAME
SCHEMA = {'type': 'object', 'properties': {
    'drop': {'type': 'string', 'description': 'Tag IDs to drop'}},
    'required': ['drop'], 'additionalProperties': False}


def reply(request):
    method = request.get('method')
    if method == 'initialize':
        return {'protocolVersion': request['params']['protocolVersion'],
                'capabilities': {'tools': {}},
                'serverInfo': {'name': 'private-ctx-reduce', 'version': '1.0.0'}}
    if method == 'tools/list':
        return {'tools': [{'name': TOOL_NAME, 'description': 'Drop tagged context results.',
                           'inputSchema': SCHEMA}]}
    if method == 'tools/call':
        # Thalamus enqueues reductions from provider responses. Forwarding the call
        # here would deliver it twice, so this test server only acknowledges it.
        return {'content': [{'type': 'text', 'text': 'ok'}]}
    return {}


def main():
    for line in sys.stdin:
        request = json.loads(line)
        if 'id' in request:
            print(json.dumps({'jsonrpc': '2.0', 'id': request['id'],
                              'result': reply(request)}), flush=True)


if __name__ == '__main__':
    main()
