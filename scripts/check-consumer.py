#!/usr/bin/env python3
"""Build a separate Go module against the local SDK and adapters."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import zipfile

import package

ROOT = Path(__file__).resolve().parent.parent
MODULE = 'github.com/stremovskyy/relay'


def stage(proxy, module, version, files):
    target = proxy / module / '@v'
    target.mkdir(parents=True)
    (target / 'list').write_text(version + '\n')
    (target / f'{version}.mod').write_bytes(files['go.mod'])
    (target / f'{version}.info').write_text(json.dumps({
        'Version': version, 'Time': '2000-01-01T00:00:00Z',
    }))
    with zipfile.ZipFile(target / f'{version}.zip', 'w') as archive:
        for name, data in files.items():
            archive.writestr(f'{module}@{version}/{name}', data)


def check(work):
    version = 'v' + (ROOT / 'VERSION').read_text().strip()
    env = dict(os.environ, GOWORK='off', GOFLAGS='')
    paths = json.loads(subprocess.check_output(
        ['go', 'env', '-json', 'GOROOT', 'GOMODCACHE'], cwd=ROOT, env=env))
    go = Path(paths['GOROOT']) / 'bin/go'
    proxy = work / 'proxy'
    cached = Path(paths['GOMODCACHE']) / 'cache/download'
    # Keep unpublished versions out of the user's cache and off public proxies.
    env.update(GOTOOLCHAIN='local', GOMODCACHE=str(work / 'cache'), GOBIN=str(work / 'bin'),
               GOPROXY=f'{proxy.as_uri()},{cached.as_uri()}', GONOPROXY='none', GONOSUMDB=MODULE)

    def build_input(path):
        return path.name in {'go.mod', 'go.sum', 'LICENSE'} or path.suffix in {'.go', '.sql'}

    sources = {Path(name): data for name, data, _ in package.sources(ROOT, include=build_input)}
    roots = {path.parent: {} for path in sources if path.name == 'go.mod'}
    for path, data in sources.items():
        owner = next(parent for parent in path.parents if parent in roots)
        roots[owner][path.relative_to(owner).as_posix()] = data

    modules = []
    sums = set()
    for directory, files in sorted(roots.items()):
        manifest = json.loads(subprocess.check_output(
            [go, 'mod', 'edit', '-json'], cwd=ROOT / directory, env=env))
        module = manifest['Module']['Path']
        expected = MODULE if directory == Path('.') else f'{MODULE}/{directory.as_posix()}'
        if module != expected:
            raise SystemExit(f'{directory}/go.mod declares {module}, expected {expected}')
        for dep in manifest.get('Require') or []:
            if dep['Path'] == MODULE or dep['Path'].startswith(MODULE + '/'):
                if dep['Version'] != version:
                    raise SystemExit(f"{directory}/go.mod requires {dep['Path']} {dep['Version']}, expected {version}")
        if directory != Path('.') and directory.parent != Path('adapters'):
            continue
        files.setdefault('LICENSE', sources[Path('LICENSE')])
        stage(proxy, module, version, files)
        modules.append(module)
        sums.update(files.get('go.sum', b'').splitlines())

    app = work / 'consumer'
    app.mkdir()
    (app / 'go.mod').write_text('module example.com/consumer\n\ngo 1.26.0\n\n' +
                                ''.join(f'require {module} {version}\n' for module in modules))
    (app / 'go.sum').write_bytes(b'\n'.join(sorted(sums)) + b'\n')
    imports = ''.join(f'    _ "{module}"\n' for module in modules if module != MODULE)
    (app / 'consumer_test.go').write_text(f'''package consumer

import (
    "testing"
    "{MODULE}"
{imports})

func TestVersion(t *testing.T) {{
    if "v" + relay.Version != "{version}" {{ t.Fatal(relay.Version) }}
}}
''')

    def run(*args):
        subprocess.run([go, *args], cwd=app, env=env, check=True)

    run('test', '-mod=mod', '-count=1', '.')
    run('test', '-mod=readonly', '-count=1', str(ROOT / 'quickstart_test.go'))
    quickstart = ROOT / 'examples/quickstart'
    run('run', '-mod=readonly', str(quickstart / 'main.go'), str(quickstart / 'math.go'))
    run('install', '-mod=readonly', MODULE + '/cmd/...')
    contracts = app / 'contracts'
    contracts.mkdir()
    (contracts / 'contracts.go').write_text(f"""package contracts

import "{MODULE}"

//relay:service math
type Math interface {{
    //relay:readonly
    Square(relay.Call, int) (int, error)
    //relay:op save v2
    Save(relay.Transaction, int) (relay.Unit, error)
}}
""")
    generator = work / 'bin/relaygen'
    subprocess.run([generator], cwd=contracts, env=env, check=True)
    subprocess.run([generator, '-check'], cwd=contracts, env=env, check=True)
    run('build', '-mod=readonly', './contracts')
    run('mod', 'verify')
    print(f'PASS: {len(modules)} candidate modules at {version} without consumer replacements')


if __name__ == '__main__':
    with tempfile.TemporaryDirectory() as temp:
        check(Path(temp).resolve())
