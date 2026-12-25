"""Unpack two pure-Python wheels; the Linux runner does not provide pip."""
import hashlib
import io
import json
from pathlib import Path
import sys
import urllib.request
import zipfile

destination = Path(sys.argv[1])
destination.mkdir(parents=True)
for name, version in [('wcwidth', '0.2.13'), ('pyte', '0.8.2')]:
    with urllib.request.urlopen(f'https://pypi.org/pypi/{name}/{version}/json') as response:
        metadata = json.load(response)
    wheel = next(item for item in metadata['urls'] if item['filename'].endswith('none-any.whl'))
    with urllib.request.urlopen(wheel['url']) as response:
        data = response.read()
    digest = hashlib.sha256(data).hexdigest()
    if digest != wheel['digests']['sha256']:
        raise ValueError(f'Wheel digest mismatch: {name}')
    zipfile.ZipFile(io.BytesIO(data)).extractall(destination)
    print(f'{wheel["filename"]} SHA256={digest}')
