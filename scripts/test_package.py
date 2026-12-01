#!/usr/bin/env python3
import hashlib
from pathlib import Path
import tempfile
import unittest
import zipfile

import package


class PackagingTests(unittest.TestCase):
    def test_reproducible_checksums_and_modes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'source'
            root.mkdir()
            (root / 'VERSION').write_text('0.1.0\n')
            (root / 'file.go').write_text('package test\n')
            (root / 'scripts').mkdir()
            (root / 'scripts/check.sh').write_text('#!/bin/sh\nexit 0\n')
            demo = root / 'examples' / 'demo'
            demo.mkdir(parents=True)
            (demo / 'run.sh').write_text('#!/bin/sh\nexit 0\n')
            path = package.build(root, Path(directory) / 'output', 0)
            first = path.read_bytes()
            package.build(root, Path(directory) / 'output', 0)
            self.assertEqual(first, path.read_bytes())
            with zipfile.ZipFile(path) as archive:
                self.assertEqual(archive.getinfo('relay/scripts/check.sh').external_attr >> 16 & 0o777, 0o755)
                self.assertEqual(archive.getinfo('relay/examples/demo/run.sh').external_attr >> 16 & 0o777, 0o755)
                for line in archive.read('relay/MANIFEST-SHA256.txt').decode().splitlines():
                    digest, name = line.split('  ', 1)
                    self.assertEqual(digest, hashlib.sha256(archive.read('relay/' + name)).hexdigest())

    def test_rejects_secrets_and_symlinks(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            secret = root / 'test.key'
            secret.write_text('NOT A REAL KEY')
            with self.assertRaises(ValueError):
                package.sources(root)
            secret.unlink()
            (root / 'link').symlink_to(root / 'missing')
            with self.assertRaises(ValueError):
                package.sources(root)

    def test_omits_editor_files_worktrees_and_profiles(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ('.idea/workspace.xml', '.vscode/settings.json', '.git', 'go.work',
                         'go.work.sum', 'cpu.pprof', 'coverage.html', 'artifacts/local.log'):
                path = root / name
                path.parent.mkdir(exist_ok=True)
                path.write_text('local')
            (root / '.env.example').write_text('EXAMPLE=')
            self.assertEqual([name for name, _, _ in package.sources(root)], ['.env.example'])

    def test_rejects_private_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ('.env', '.ENV.local', '.relay-env-123', 'private.p8', 'private.PEM'):
                with self.subTest(name=name):
                    path = root / name
                    path.write_text('test')
                    with self.assertRaisesRegex(ValueError, 'secret file'):
                        package.sources(root)
                    path.unlink()

    def test_refuses_recursive_output(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaises(ValueError):
                package.build(root, root / 'dist', 0)


if __name__ == '__main__':
    unittest.main()
