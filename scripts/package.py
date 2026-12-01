#!/usr/bin/env python3
"""Build a reproducible source ZIP and its SHA-256 checksum."""
from __future__ import annotations

import argparse
import hashlib
import os
from pathlib import Path
import re
import stat
import time
import zipfile

EXCLUDED_DIRS = {
    '.git', '.idea', '.vscode', '.cache', '__pycache__', 'node_modules',
    'vendor', 'bin', 'dist', 'validation', 'artifacts',
}
EXCLUDED_FILES = {'.git', '.DS_Store', 'go.work', 'go.work.sum', 'coverage.html', 'MANIFEST-SHA256.txt'}
SECRET_SUFFIXES = {'.pem', '.key', '.p12', '.pfx', '.p8'}


def sources(root: Path, *, include=None) -> list[tuple[str, bytes, int]]:
    files: list[tuple[str, bytes, int]] = []
    for parent, dirs, names in os.walk(root, followlinks=False):
        parent_path = Path(parent)
        for name in list(dirs):
            p = parent_path / name
            if p.is_symlink():
                raise ValueError(f'symlink directory forbidden: {p.relative_to(root)}')
            if name in EXCLUDED_DIRS:
                dirs.remove(name)
            elif name == '.relay-keys':
                raise ValueError('remove private key directory before packaging')
        for name in names:
            p = parent_path / name
            if include is not None and not include(p):
                continue
            rel = p.relative_to(root).as_posix()
            if p.is_symlink() or not stat.S_ISREG(p.lstat().st_mode):
                raise ValueError(f'non-regular file forbidden: {rel}')
            if name in EXCLUDED_FILES or p.suffix in {'.pyc', '.prof', '.pprof'}:
                continue
            if (p.suffix.lower() in SECRET_SUFFIXES or name.startswith('.relay-env-') or
                    (name.lower().startswith('.env') and name != '.env.example')):
                raise ValueError(f'secret file forbidden: {rel}')
            if p.suffix in {'.zip', '.tar', '.gz', '.test', '.out'}:
                raise ValueError(f'archive/binary output in source tree: {rel}')
            script = rel.startswith('scripts/') and p.suffix in {'.sh', '.py'}
            mode = 0o755 if script or Path(rel).match('examples/*/run.sh') else 0o644
            files.append((rel, p.read_bytes(), mode))
    return sorted(files)


def build(root: Path, output: Path, epoch: int) -> Path:
    root, output = root.resolve(), output.resolve()
    if output == root or root in output.parents:
        raise ValueError('output directory must be outside the source tree')
    version = (root / 'VERSION').read_text().strip()
    if not re.fullmatch(r'0\.1\.0(?:-rc\.[1-9][0-9]*)?', version):
        raise ValueError('unexpected VERSION; review release policy')
    entries = sources(root)
    manifest = ''.join(f'{hashlib.sha256(data).hexdigest()}  {name}\n' for name, data, _ in entries)
    entries.append(('MANIFEST-SHA256.txt', manifest.encode(), 0o644))
    # ZIP timestamps start in 1980.
    stamp = time.gmtime(max(epoch, 315532800))[:6]
    output.mkdir(parents=True, exist_ok=True)
    target = output / f'relay-v{version}.zip'
    temp = target.with_suffix('.zip.tmp')
    try:
        with zipfile.ZipFile(temp, 'w', compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
            for name, content, mode in sorted(entries):
                info = zipfile.ZipInfo(f'relay/{name}', date_time=stamp)
                info.create_system = 3
                info.external_attr = (stat.S_IFREG | mode) << 16
                info.compress_type = zipfile.ZIP_DEFLATED
                archive.writestr(info, content, compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)
        temp.replace(target)
    finally:
        if temp.exists():
            temp.unlink()
    digest = hashlib.sha256(target.read_bytes()).hexdigest()
    target.with_suffix('.sha256').write_text(f'{digest}  {target.name}\n')
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        path = build(Path(__file__).resolve().parent.parent, args.output, int(os.environ.get('SOURCE_DATE_EPOCH', '0')))
    except (OSError, ValueError, OverflowError) as err:
        parser.exit(1, f'Packaging failed: {err}\n')
    print(path)


if __name__ == '__main__':
    main()
