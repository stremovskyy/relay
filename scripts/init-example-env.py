#!/usr/bin/env python3
"""Initialize local example configuration without executing it or replacing secrets."""
import argparse
import os
import pathlib
import re
import secrets
import stat
import sys
import tempfile

KEY = re.compile(r"^\s*(?:export\s+)?RELAY_HMAC_KEY\s*=\s*(.*?)\s*$")
MAX_SIZE = 1 << 20


def initialize(target: pathlib.Path, template: pathlib.Path) -> bool:
    target = target.absolute()
    if target.is_symlink():
        raise ValueError("refusing a symbolic-link environment file")
    if target.exists():
        info = target.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_SIZE:
            raise ValueError("environment file must be regular and at most 1 MiB")
        lines = target.read_text(encoding="utf-8").splitlines()
        keys = [match.group(1) for line in lines if (match := KEY.match(line))]
        if len(keys) != 1:
            raise ValueError("RELAY_HMAC_KEY must have exactly one definition in the existing file")
        value = keys[0].split(' #', 1)[0].strip()
        if value in ('', "''", '""') or value.startswith('#'):
            raise ValueError("configure one non-empty RELAY_HMAC_KEY in the existing file")
        os.chmod(target, 0o600)
        return False

    lines = template.read_text(encoding="utf-8").splitlines(keepends=True)
    entries = [i for i, line in enumerate(lines) if KEY.match(line)]
    if len(entries) != 1 or lines[entries[0]].strip() != "RELAY_HMAC_KEY=''":
        raise ValueError("expected one blank RELAY_HMAC_KEY in the template")
    lines[entries[0]] = f"RELAY_HMAC_KEY='{secrets.token_hex(32)}'\n"
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix='.relay-env-', dir=target.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8', newline='') as output:
            os.fchmod(output.fileno(), 0o600)
            output.write(''.join(lines))
            output.flush()
            os.fsync(output.fileno())
        # Atomic creation only. A competing setup cannot replace the key.
        os.link(temporary, target)
        return True
    finally:
        os.unlink(temporary)


def main() -> int:
    root = pathlib.Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--file', type=pathlib.Path, default=root / 'examples' / '.env')
    parser.add_argument('--template', type=pathlib.Path, default=root / 'examples' / '.env.example')
    args = parser.parse_args()
    try:
        changed = initialize(args.file, args.template)
    except (OSError, ValueError) as error:
        # No file contents or key values are included in diagnostics.
        print(f'Environment setup failed: {error}', file=sys.stderr)
        return 1
    print(('Initialized' if changed else 'Preserved') + f' {args.file} (private local configuration)')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
