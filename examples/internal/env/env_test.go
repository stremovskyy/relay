package env

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func unsetEnv(t *testing.T, keys ...string) {
	t.Helper()

	for _, key := range keys {
		old, exists := os.LookupEnv(key)

		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}

		t.Cleanup(func() {
			if exists {
				_ = os.Setenv(key, old)
			} else {
				_ = os.Unsetenv(key)
			}
		})
	}
}

func writeConfig(t *testing.T, dir, name, value string) string {
	t.Helper()
	p := filepath.Join(dir, name)

	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(p, []byte(value), 0600); err != nil {
		t.Fatal(err)
	}

	return p
}

func TestEnvDiscoveryFromIDEWorkingDirectories(t *testing.T) {
	root := t.TempDir()
	writeConfig(t, root, "go.mod", "module github.com/stremovskyy/relay\n")
	writeConfig(t, root, "examples/go.mod", "module github.com/stremovskyy/relay/examples\n")
	target := writeConfig(t, root, "examples/.env", "RELAY_ENV_TEST='from-file'\n")
	nested := filepath.Join(root, "examples", "quickstart")

	if err := os.MkdirAll(nested, 0700); err != nil {
		t.Fatal(err)
	}

	want, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}

	for _, dir := range []string{root, filepath.Join(root, "examples"), nested} {
		t.Run(filepath.Base(dir), func(t *testing.T) {
			t.Chdir(dir)
			unsetEnv(t, "RELAY_ENV_TEST")
			source, err := Load("")
			if err != nil {
				t.Fatal(err)
			}

			// Getwd and TempDir can use different aliases of the same directory.
			got, err := os.Stat(source)

			if err != nil || !os.SameFile(got, want) || os.Getenv("RELAY_ENV_TEST") != "from-file" {
				t.Fatalf("source=%q error=%v", source, err)
			}
		})
	}
}

func TestEnvExplicitOverrideAndProcessPrecedence(t *testing.T) {
	dir := t.TempDir()
	path := writeConfig(
		t,
		dir,
		"custom.env",
		"RELAY_ENV_TEST=file\nRELAY_ENV_EMPTY=file\nRELAY_ENV_NEW='a b # $ literal'\n",
	)
	t.Setenv("RELAY_ENV_TEST", "process")
	t.Setenv("RELAY_ENV_EMPTY", "")
	unsetEnv(t, "RELAY_ENV_NEW")

	if _, err := Load(path); err != nil {
		t.Fatal(err)
	}

	if os.Getenv("RELAY_ENV_TEST") != "process" || os.Getenv("RELAY_ENV_EMPTY") != "" ||
		os.Getenv("RELAY_ENV_NEW") != "a b # $ literal" {
		t.Fatal("file replaced process values or parsed literals incorrectly")
	}

	if _, err := Load(filepath.Join(dir, "absent")); err == nil {
		t.Fatal("explicit missing file silently ignored")
	}

	if _, err := Load("-"); err != nil {
		t.Fatal(err)
	}
}

func TestEnvNeverSearchesAnotherModule(t *testing.T) {
	root := t.TempDir()
	writeConfig(t, root, "go.mod", "module example.org/unrelated\n")
	writeConfig(t, root, ".env", "RELAY_ENV_TEST=unexpected\n")
	t.Chdir(root)
	unsetEnv(t, "RELAY_ENV_TEST")

	if source, err := Load(""); err != nil || source != "process environment" {
		t.Fatalf("%s %v", source, err)
	}

	if _, ok := os.LookupEnv("RELAY_ENV_TEST"); ok {
		t.Fatal("unrelated dotenv was loaded")
	}
}

func TestEnvMissingImplicitFileUsesEnvironment(t *testing.T) {
	root := t.TempDir()
	writeConfig(t, root, "go.mod", "module github.com/stremovskyy/relay\n")
	t.Chdir(root)
	t.Setenv("RELAY_ENV_TEST", "available")

	if _, err := Load(""); err != nil {
		t.Fatal(err)
	}

	if err := Require("RELAY_ENV_TEST"); err != nil {
		t.Fatal(err)
	}
}

func TestEnvSyntaxErrorsAreAtomicAndRedacted(t *testing.T) {
	for _, input := range []string{
		"RELAY_ENV_GOOD=ok\nRELAY_ENV_SECRET='secret-never-log",
		"RELAY_ENV_GOOD=ok\nA.BAD=secret-never-log\n",
		"RELAY_ENV_GOOD=ok\n1INVALID=secret-never-log\n",
		"RELAY_ENV_GOOD=ok\nRELAY_ENV_SECRET='secret-never-log\x00'\n",
	} {
		unsetEnv(t, "RELAY_ENV_GOOD", "RELAY_ENV_SECRET")
		p := writeConfig(t, t.TempDir(), ".env", input)
		_, err := Load(p)
		if err == nil {
			t.Fatal("invalid input was accepted")
		}

		if strings.Contains(err.Error(), "secret-never-log") {
			t.Fatal("diagnostic leaked file contents")
		}

		if _, ok := os.LookupEnv("RELAY_ENV_GOOD"); ok {
			t.Fatal("part of invalid configuration was applied")
		}
	}
}

func TestEnvBoundsAndLiteralCommandText(t *testing.T) {
	dir := t.TempDir()
	unsetEnv(t, "RELAY_ENV_TEST")
	marker := filepath.Join(dir, "executed")
	literal := "$(touch " + marker + ")"
	p := writeConfig(t, dir, ".env", "RELAY_ENV_TEST='"+literal+"'\r\n")

	if _, err := Load(p); err != nil {
		t.Fatal(err)
	}

	if os.Getenv("RELAY_ENV_TEST") != literal {
		t.Fatal("command text was not literal")
	}

	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("configuration executed shell commands")
	}

	if _, err := Load(dir); err == nil {
		t.Fatal("directory accepted as config file")
	}

	p = writeConfig(t, dir, "large.env", strings.Repeat("#", (1<<20)+1))

	if _, err := Load(p); err == nil {
		t.Fatal("oversized file accepted")
	}
}

func TestEnvMissingDiagnosticListsAllNames(t *testing.T) {
	unsetEnv(t, "RELAY_ENV_TEST", "RELAY_ENV_NEW")
	err := Require("RELAY_ENV_TEST", "RELAY_ENV_NEW")

	if err == nil || !strings.Contains(err.Error(), "RELAY_ENV_TEST, RELAY_ENV_NEW") ||
		!strings.Contains(err.Error(), "make setup") {
		t.Fatalf("%v", err)
	}
}

// This child runs a real compiled Go test binary from a nested working
// directory, with no inherited configuration. It is a config test, not an
// Asynq/MySQL integration test; the native smoke script covers those backends.
func TestEnvFreshProcess(t *testing.T) {
	if os.Getenv("RELAY_ENV_CHILD") == "1" {
		if _, err := Load(""); err != nil {
			t.Fatal(err)
		}

		if err := Require("MYSQL_DSN", "REDIS_URL", "RELAY_HMAC_KEY"); err != nil {
			t.Fatal(err)
		}

		if os.Getenv("RELAY_HMAC_KEY") != strings.Repeat("a", 64) {
			t.Fatal("wrong shared key")
		}

		return
	}

	root := t.TempDir()
	writeConfig(t, root, "go.mod", "module github.com/stremovskyy/relay\n")
	writeConfig(
		t,
		root,
		"examples/.env",
		"MYSQL_DSN='config-only-test'\nREDIS_URL='redis://127.0.0.1:63790/0'\nRELAY_HMAC_KEY='"+strings.Repeat(
			"a",
			64,
		)+"'\n",
	)
	nested := filepath.Join(root, "examples", "quickstart")

	if err := os.MkdirAll(nested, 0700); err != nil {
		t.Fatal(err)
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	for _, dir := range []string{root, nested} {
		cmd := exec.Command(exe, "-test.run=^TestEnvFreshProcess$")
		cmd.Dir = dir

		for _, value := range os.Environ() {
			k, _, _ := strings.Cut(value, "=")

			if k != "MYSQL_DSN" && k != "REDIS_URL" && k != "RELAY_HMAC_KEY" && k != "RELAY_ENV_CHILD" {
				cmd.Env = append(cmd.Env, value)
			}
		}

		cmd.Env = append(cmd.Env, "RELAY_ENV_CHILD=1")

		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("fresh process: %v\n%s", err, out)
		}
	}
}
