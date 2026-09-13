#!/usr/bin/env python3
import importlib.util
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = pathlib.Path(__file__).resolve().parent.parent
SPEC = importlib.util.spec_from_file_location('setup_env', ROOT/'scripts/init-example-env.py')
SETUP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SETUP)

class ConfigSetup(unittest.TestCase):
    def setUp(self):
        environment=patch.dict(os.environ, {}, clear=True)
        environment.start()
        self.addCleanup(environment.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = pathlib.Path(self.tmp.name)
        self.target = self.root / '.env'
        self.template = self.root / '.env.example'
        self.template.write_text("MYSQL_DSN='local'\nREDIS_URL='redis://localhost:6379/0'\nRELAY_HMAC_KEY=''\n")

    def test_new_config_is_private_and_stable(self):
        self.assertTrue(SETUP.initialize(self.target,self.template))
        first = self.target.read_bytes()
        self.assertRegex(first.decode(),r"RELAY_HMAC_KEY='[0-9a-f]{64}'")
        self.assertEqual(self.target.stat().st_mode & 0o777,0o600)
        self.assertFalse(SETUP.initialize(self.target,self.template))
        self.assertEqual(first,self.target.read_bytes())

    def test_existing_settings_and_key_are_preserved(self):
        self.target.write_text("MYSQL_DSN='custom'\n# keep comments\nRELAY_HMAC_KEY='"+'a'*64+"'\n")
        first = self.target.read_bytes()
        self.assertFalse(SETUP.initialize(self.target,self.template))
        self.assertEqual(first,self.target.read_bytes())

    def test_process_secrets_are_never_written_to_disk(self):
        os.environ['RELAY_HMAC_KEY'] = 'b'*64
        SETUP.initialize(self.target, self.template)
        self.assertNotIn(os.environ['RELAY_HMAC_KEY'], self.target.read_text())

    def test_incomplete_existing_config_is_rejected_without_writes(self):
        for raw in ("MYSQL_DSN='custom'\n", "RELAY_HMAC_KEY=''\n", "RELAY_HMAC_KEY= # blank\n"):
            with self.subTest(raw=raw):
                self.target.write_text(raw)
                with self.assertRaises(ValueError):
                    SETUP.initialize(self.target, self.template)
                self.assertEqual(raw, self.target.read_text())

    def test_template_must_not_distribute_a_key(self):
        self.template.write_text("RELAY_HMAC_KEY='" + 'a'*64 + "'\n")
        with self.assertRaises(ValueError):
            SETUP.initialize(self.target, self.template)
        self.assertFalse(self.target.exists())

    def test_duplicate_keys_are_rejected_without_writes(self):
        raw="RELAY_HMAC_KEY=''\nexport RELAY_HMAC_KEY=''\n"
        self.target.write_text(raw)
        with self.assertRaises(ValueError): SETUP.initialize(self.target,self.template)
        self.assertEqual(raw,self.target.read_text())

    def test_symlink_is_rejected(self):
        other=self.root/'other';other.write_text('unchanged')
        self.target.symlink_to(other)
        with self.assertRaises(ValueError): SETUP.initialize(self.target,self.template)
        self.assertEqual(other.read_text(),'unchanged')

    def test_environment_is_data_not_a_shell_program(self):
        marker = self.root / 'executed'
        key = 'a' * 64
        self.target.write_text(f"CUSTOM='$(touch {marker})'\nRELAY_HMAC_KEY='{key}'\n")
        SETUP.initialize(self.target,self.template)
        self.assertFalse(marker.exists())
        self.assertIn('$(touch',self.target.read_text())

    def test_concurrent_creation_does_not_overwrite_existing_file(self):
        link = os.link
        def competing_setup(source, target):
            target.write_text("RELAY_HMAC_KEY='" + 'a'*64 + "'\n")
            link(source, target)
        with patch.object(os, 'link', competing_setup), self.assertRaises(FileExistsError):
            SETUP.initialize(self.target, self.template)
        self.assertIn('a'*64, self.target.read_text())
        self.assertFalse(list(self.root.glob('.relay-env-*')))

    def test_cli_never_prints_generated_secret(self):
        cmd=[sys.executable,str(ROOT/'scripts/init-example-env.py'),'--file',str(self.target),'--template',str(self.template)]
        first=subprocess.run(cmd,capture_output=True,text=True,check=True)
        key=re.search(r"RELAY_HMAC_KEY='([^']+)'",self.target.read_text())[1]
        self.assertNotIn(key,first.stdout+first.stderr)
        second=subprocess.run(cmd,capture_output=True,text=True,check=True)
        self.assertIn('Preserved',second.stdout)
        self.assertNotIn(key,second.stdout+second.stderr)

    def test_commands_share_configuration_only_loader(self):
        source=(ROOT/'examples/internal/local/local.go').read_text()
        self.assertIn('env.Load(', source)
        self.assertIn('env.Require(', source)
        loader=(ROOT/'examples/internal/env/env.go').read_text()
        for forbidden in ('asynq.New','relay.New','sql.Open','exec.Command'):
            self.assertNotIn(forbidden, loader)

if __name__=='__main__': unittest.main()
