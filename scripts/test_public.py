#!/usr/bin/env python3
import importlib.util
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('policy', Path(__file__).with_name('check-public.py'))
policy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(policy)


class PublicPolicyTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.page = self.root / 'README.md'
        self.quickstart = self.root / 'examples/quickstart/main.go'
        self.quickstart.parent.mkdir(parents=True)
        self.quickstart.write_text('package main')

    def test_quickstart_required(self):
        self.quickstart.unlink()
        self.assertIn('missing examples/quickstart/main.go', policy.check(self.root))

    def test_quickstart_is_self_contained(self):
        self.quickstart.write_text('import "github.com/stremovskyy/relay/examples/internal/local"')
        self.assertIn('forbidden application', '\n'.join(policy.check(self.root)))

    def test_in_memory_demo(self):
        source = 'import "github.com/stremovskyy/relay/adapters/memory"'
        self.quickstart.write_text(source)
        self.assertEqual(policy.check(self.root), [])
        (self.root / 'examples/worker.go').write_text(source)
        self.assertIn('forbidden application', '\n'.join(policy.check(self.root)))

    def test_links(self):
        self.page.write_text('[Examples](examples) [Go](https://go.dev) [Email](mailto:dev@example.org)')
        self.assertEqual(policy.check(self.root), [])
        (self.root / 'artifacts').mkdir()
        (self.root / 'artifacts/report.md').touch()
        for link in ('missing.md', '..', '%2e%2e/', 'file:///tmp/report.md', 'custom:/file',
                     self.page.as_posix(), 'artifacts/report.md'):
            with self.subTest(link=link):
                self.page.write_text(f'[Link]({link})')
                self.assertEqual(policy.check(self.root), [f'README.md: broken link {link}'])

    def test_documentation_sections(self):
        guide = self.root / 'examples/README.md'
        guide.write_text('## SQL transport\n## SQL transport\n[Back](../README.md#try-it)\n')
        self.page.write_text('# Try it!\n[SQL](examples/README.md#sql-transport-1) [Home](#try-it)\n'
                             '`[Sample](missing.md)`\n```sh\n# Comment\n```\n')
        self.assertEqual(policy.check(self.root), [])
        self.page.write_text(self.page.read_text() + '[Bad](examples/README.md#gone) [Bad](#comment)\n')
        errors = policy.check(self.root)
        self.assertEqual(sum('broken heading link' in e for e in errors), 2)

    def test_unclosed_code_block(self):
        self.page.write_text('```sh\nmake check\n')
        self.assertIn('unclosed code block', '\n'.join(policy.check(self.root)))

    def test_historical_reports_rejected(self):
        (self.root / 'validation').mkdir()
        self.assertTrue(policy.check(self.root))


if __name__ == '__main__':
    unittest.main()
