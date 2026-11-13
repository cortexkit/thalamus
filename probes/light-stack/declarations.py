"""Copy installed declarations as numbered, reviewable measurement evidence."""
from pathlib import Path

out = Path('.cortexkit/internal-docs/investigations/light-stack-declarations.txt')
out.parent.mkdir(parents=True, exist_ok=True)
packages = [
    Path('pi-extension/thalamus/node_modules/@earendil-works/pi-coding-agent'),
    Path('opencode2-plugin/thalamus/node_modules/@opencode/plugin'),
]
with out.open('w') as dest:
    for package in packages:
        dest.write(f'PACKAGE {package}\n')
        dest.write((package / 'package.json').read_text() + '\n')
        for path in sorted(package.rglob('*.d.ts')):
            # The public extension entry point carries Pi's complete API.
            if package.name == 'pi-coding-agent' and path.name != 'types.d.ts':
                continue
            dest.write(f'\nFILE {path}\n')
            for number, line in enumerate(path.read_text().splitlines(), 1):
                dest.write(f'{number}: {line}\n')
print(f'Declaration evidence: {out} ({out.stat().st_size} bytes)')
extra = out.with_name('light-stack-extra-declarations.txt')
with extra.open('w') as dest:
    root = Path('opencode2-plugin/thalamus/node_modules/@opencode')
    for package, names in [('client', ['api.d.ts']), ('schema', ['plugin.d.ts', 'tool.d.ts', 'form.d.ts', 'config.d.ts'])]:
        for path in sorted((root / package).rglob('*.d.ts')):
            if path.name not in names:
                continue
            dest.write(f'\nFILE {path}\n')
            for number, line in enumerate(path.read_text().splitlines(), 1):
                dest.write(f'{number}: {line}\n')
print(f'Extra declarations: {extra} ({extra.stat().st_size} bytes)')
