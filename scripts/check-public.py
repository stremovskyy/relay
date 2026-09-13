#!/usr/bin/env python3
"""Check Markdown links, example dependencies and SDK version."""
from pathlib import Path
import re
import sys
from urllib.parse import unquote, urlsplit

from package import EXCLUDED_DIRS

ROLES = ('quickstart', 'payment', 'workspace', 'batch', 'webhook', 'restart')
BLOCKED_IMPORTS = ('/internal/demoutil', '/internal/sim', '/transport/memory', '/store/memory', '/store/file')


def headings(text: str) -> set[str]:
    """GitHub fragments for the ATX headings used in this repository."""
    ids = set()
    for title in re.findall(r'^#{1,6}[ \t]+(.+)$', text, re.M):
        base = re.sub(r'[^\w -]', '', title.strip().lower()).replace(' ', '-')
        anchor = base
        i = 0
        while anchor in ids:
            i += 1
            anchor = f'{base}-{i}'
        ids.add(anchor)
    return ids


def check_docs(root: Path) -> list[str]:
    errors = []
    documents = {}
    for page in root.rglob('*.md'):
        if EXCLUDED_DIRS.intersection(page.relative_to(root).parts):
            continue
        text = page.read_text()
        if len(re.findall(r'^```', text, re.M)) % 2:
            errors.append(f'{page.relative_to(root)}: unclosed code block')
        documents[page] = re.sub(r'```.*?```', '', text, flags=re.S)

    anchors = {page: headings(text) for page, text in documents.items()}
    for page, text in documents.items():
        prose = re.sub(r'`[^`]*`', '', text)
        for link in re.findall(r'\]\(([^)\s]+)(?:\s+[^)]*)?\)', prose):
            url = urlsplit(link)
            if url.scheme in ('http', 'https', 'mailto'):
                continue
            path = unquote(url.path)
            target = (page.parent / path).resolve() if path else page
            if (url.scheme or url.netloc or Path(path).is_absolute()
                    or not target.is_relative_to(root)
                    or EXCLUDED_DIRS.intersection(target.relative_to(root).parts)
                    or not target.exists()):
                errors.append(f'{page.relative_to(root)}: broken link {link}')
            elif url.fragment and target in anchors and unquote(url.fragment) not in anchors[target]:
                errors.append(f'{page.relative_to(root)}: broken heading link {link}')
    return errors


def check_examples(root: Path) -> list[str]:
    errors = []
    for path in ('internal/demoutil', 'internal/sim', 'validation'):
        if (root / path).exists():
            errors.append(f'unexpected directory: {path}')

    examples = root / 'examples'

    def require(path, kind, tokens):
        if not path.is_file():
            errors.append(f'missing {kind}: {path.relative_to(root)}')
            return
        source = path.read_text()
        for token in tokens:
            if token not in source:
                errors.append(f'{path.relative_to(root)}: missing {kind} wiring {token}')

    for name in ROLES:
        launch = 'local.Run(' if name in ('payment', 'restart') else 'local.RunOnce('
        require(examples / name / 'main.go', 'example', (
            '"github.com/stremovskyy/relay/examples/internal/local"', 'local.Parse(', launch,
        ))
    for name in ('internal/local/worker.go', 'internal/deployment/main.go'):
        require(examples / name, 'native', (
            'asynq.NewClient(', 'asynq.NewServer(', 'relayasynq.NewWithServer(', 'sqlstore.New(', '.Serve(',
        ))
    for path in examples.rglob('*.go'):
        if path.name.endswith('_test.go'):
            continue
        source = path.read_text()
        for token in BLOCKED_IMPORTS + ('UnsafeDevelopment:',):
            if token in source:
                errors.append(f'{path.relative_to(root)}: forbidden application dependency {token}')
    return errors


def check(root: Path) -> list[str]:
    root = root.resolve()
    errors = check_docs(root) + check_examples(root)
    if (root / 'VERSION').exists() and (root / 'doc.go').exists():
        version = (root / 'VERSION').read_text().strip()
        if f'const Version = "{version}"' not in (root / 'doc.go').read_text():
            errors.append('VERSION and Go Version constant disagree')
    return errors


if __name__ == '__main__':
    errors = check(Path(__file__).resolve().parent.parent)
    for error in errors:
        print(error, file=sys.stderr)
    sys.exit(bool(errors))
