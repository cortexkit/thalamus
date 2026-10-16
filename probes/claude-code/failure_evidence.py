"""Retain private, redacted diagnostic logs for a failed live drop check."""

import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile

MAX_LOG_BYTES = 8 * 1024 * 1024
ANSI = re.compile(r'\x1b\[[0-?]*[ -/]*[@-~]')
SECRET_NAME = re.compile(r'(?i)token|secret|password|passwd|api.?key|authorization|cookie|credential')
SECRET_ASSIGNMENT = re.compile(
    r'''(?ix)(?<![\w-])(?:\\?["'])?
    (?:authorization|proxy[-_]?authorization|(?:x[-_])?api[-_]?key|cookie|set[-_]cookie|
       (?:access|refresh|id|session|auth|client|bearer)[-_]?token|client[-_]?secret|
       (?:[a-z0-9]+[-_])*(?:token|secret|password|passwd|credentials?|api[-_]?key|
                            access[-_]key(?:[-_]id)?|private[-_]key))
    (?:\\?["'])?\s*[:=]\s*''')
TOKEN = re.compile(r'\b(?:sk-[A-Za-z0-9_-]{8,}|(?:gh[pousr]_|github_pat_)[A-Za-z0-9_]+|AKIA[A-Z0-9]{16})\b')
JWT = re.compile(r'\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b')
BEARER = re.compile(r'(?i)\bBearer\s+[^\s,;]+')
ENQUEUE = re.compile(r'\breduce\b.*?enqueue failed \(session=([^,\r\n]+), tool_use_id=([^\)\r\n]+)\): (.*)$')


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def secret_values(value):
    if isinstance(value, dict):
        for key, item in value.items():
            if SECRET_NAME.search(key) and isinstance(item, str) and len(item) >= 4:
                yield item
            yield from secret_values(item)
    elif isinstance(value, list):
        for item in value:
            yield from secret_values(item)


def log_redactor(private, marker=None, environ=None):
    secrets = set(secret_values(dict(os.environ if environ is None else environ)))
    connection = private / 'runtime/subc-connection.json'
    if safe_source(connection, private) and connection.is_file():
        secrets.update(secret_values(json.loads(connection.read_bytes())))
    if marker:
        secrets.add(marker)
    spellings = {spelling for secret in secrets for spelling in (secret, json.dumps(secret)[1:-1])}

    def redact(text):
        text = ANSI.sub('', text)
        for secret in sorted(spellings, key=len, reverse=True):
            text = text.replace(secret, '[redacted]')
        text = TOKEN.sub('[redacted token]', text)
        text = JWT.sub('[redacted token]', text)
        text = BEARER.sub('Bearer [redacted]', text)
        # Remove the rest of a credential-bearing line, including escaped JSON or
        # quoted values with spaces, rather than risk retaining part of a secret.
        lines = []
        for line in text.splitlines(keepends=True):
            match = SECRET_ASSIGNMENT.search(line)
            lines.append(line[:match.end()] + '[redacted]\n' if match else line)
        return ''.join(lines)

    return redact


def reduce_warning(text, redact):
    found = None
    for line in ANSI.sub('', text).splitlines():
        match = ENQUEUE.search(line)
        if match:
            session, tool_use, error = match.groups()
            error = redact(error.replace(session, '[redacted session]').replace(tool_use, '[redacted tool use]')).strip()
            found = {'session_sha256': digest(session.encode()), 'error': error[:4096],
                     'error_truncated': len(error) > 4096}
    return found


def safe_source(path, private):
    relative = path.relative_to(private)
    return all(not (private / Path(*relative.parts[:n])).is_symlink()
               for n in range(1, len(relative.parts) + 1))


def retain_failure_logs(private, output, marker=None, environ=None, redact=None):
    """Return metadata only; log text goes into a new 0700 sibling evidence folder."""
    private, output = Path(private).resolve(), Path(output).resolve()
    if output.parent == private or private in output.parent.parents:
        raise RuntimeError('failure_evidence_destination_inside_private_root')
    redact = redact or log_redactor(private, marker, environ)
    output.parent.mkdir(parents=True, exist_ok=True)
    folder = Path(tempfile.mkdtemp(prefix='cc-drop-failure-', dir=output.parent))
    folder.chmod(0o700)
    result = {'folder': folder.name, 'sources': {}, 'complete': True}
    warning = None
    data = private / 'data/cortexkit'
    sources = [
        ('gateway_logs', private / 'logs', '*.log', False),
        ('daemon_stdout', private / 'daemon.log', None, False),
        ('daemon_dated_logs', data / 'run/logs', 'subc.*.log', False),
        ('module_stderr', private, '*.stderr.log', True),
        ('mc_logs', data / 'magic-context/logs', '*', True),
    ]
    for kind, root, pattern, recursive in sources:
        group = {'exists': False, 'bytes': 0, 'files': []}
        result['sources'][kind] = group
        if not safe_source(root, private):
            group['error'] = 'symlink_source'
            result['complete'] = False
            continue
        try:
            if pattern is None:
                paths = [root] if root.exists() else []
            else:
                paths = sorted(root.rglob(pattern) if recursive else root.glob(pattern))
        except OSError as error:
            group['error'] = type(error).__name__
            result['complete'] = False
            continue
        for path in paths:
            row = {'source_path_sha256': digest(str(path.relative_to(private)).encode()),
                   'exists': True, 'bytes': None}
            try:
                metadata = path.lstat()
            except OSError as error:
                row.update({'exists': False if isinstance(error, FileNotFoundError) else 'unavailable',
                            'error': type(error).__name__})
                group['files'].append(row)
                result['complete'] = False
                continue
            if stat.S_ISDIR(metadata.st_mode):
                continue
            group['exists'] = True
            group['bytes'] += metadata.st_size
            row['bytes'] = metadata.st_size
            group['files'].append(row)
            if not safe_source(path, private) or not stat.S_ISREG(metadata.st_mode):
                row['error'] = 'non_regular_or_symlink_source'
                result['complete'] = False
                continue
            try:
                with path.open('rb') as source:
                    offset = max(0, metadata.st_size - MAX_LOG_BYTES)
                    source.seek(offset)
                    raw = source.read(MAX_LOG_BYTES)
                if offset:
                    raw = raw.partition(b'\n')[2]
                row['truncated'] = bool(offset)
                if b'\0' in raw:
                    raise ValueError('binary_log')
                text = raw.decode('utf-8', errors='replace')
                if kind in ('gateway_logs', 'daemon_stdout', 'module_stderr'):
                    warning = reduce_warning(text, redact) or warning
                retained = redact(text).encode()
                name = '%s-%03d.log' % (kind, len(group['files']))
                fd = os.open(folder / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, 'wb') as evidence:
                    os.fchmod(evidence.fileno(), 0o600)
                    evidence.write(retained)
                row.update({'file': name, 'retained_bytes': len(retained), 'sha256': digest(retained)})
                if offset:
                    result['complete'] = False
            except Exception as error:
                row['error'] = type(error).__name__
                result['complete'] = False
    return result, warning
