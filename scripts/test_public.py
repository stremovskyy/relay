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
        for name in policy.ROLES:
            path = self.root / 'examples' / name / 'main.go'
            path.parent.mkdir(parents=True)
            path.write_text('"github.com/stremovskyy/relay/examples/internal/local"\n'
                            'local.Parse()\nlocal.Run(\nlocal.RunOnce(')
        for name in ('internal/local/worker.go', 'internal/deployment/main.go'):
            path = self.root / 'examples' / name
            path.parent.mkdir(parents=True)
            path.write_text('asynq.NewClient(\nasynq.NewServer(\nrelayasynq.NewWithServer(\n'
                            'sqlstore.New(\nnode.Serve(\n')

    def test_native_connections_required(self):
        path = self.root / 'examples/internal/local/worker.go'
        path.write_text(path.read_text().replace('asynq.NewServer(', ''))
        self.assertIn('missing native wiring asynq.NewServer', '\n'.join(policy.check(self.root)))

    def test_example_must_use_shared_connections(self):
        (self.root / 'examples/batch/main.go').write_text('package main')
        self.assertIn('missing example wiring', '\n'.join(policy.check(self.root)))

    def test_example_dependencies(self):
        path = self.root / 'examples/batch/main.go'
        source = path.read_text()
        for dep in ('internal/demoutil', 'internal/sim', 'transport/memory', 'store/memory', 'store/file'):
            with self.subTest(dep=dep):
                path.write_text(source + f'\n"github.com/project/{dep}"')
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
