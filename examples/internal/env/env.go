package env

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/joho/godotenv"
)

// Load reads configuration before the example connects to MySQL or Redis.
// Process variables (including an explicitly empty value) win over the file.
func Load(path string) (string, error) {
	if path == "-" {
		return "process environment", nil
	}

	if path == "" {
		var err error
		path, err = findEnv()
		if err != nil {
			return "", err
		}

		if path == "" {
			return "process environment", nil
		}

		if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
			return "process environment", nil
		} else if err != nil {
			return "", fmt.Errorf("cannot access environment file %q", path)
		}
	}

	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", errors.New("invalid environment file path")
	}

	info, err := os.Stat(absolute)

	if err != nil || !info.Mode().IsRegular() {
		return "", fmt.Errorf("environment file %q must exist and be regular", absolute)
	}

	f, err := os.Open(absolute)
	if err != nil {
		return "", fmt.Errorf("cannot open environment file %q", absolute)
	}

	defer f.Close()

	info, err = f.Stat()

	if err != nil || !info.Mode().IsRegular() {
		return "", fmt.Errorf("environment file %q must be regular", absolute)
	}

	raw, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))

	if err != nil || len(raw) > 1<<20 {
		return "", fmt.Errorf("cannot read environment file %q (maximum 1 MiB)", absolute)
	}

	values, err := godotenv.Unmarshal(string(raw))
	// Parser errors can embed a secret-bearing input line. Do not print them.
	if err != nil {
		return "", fmt.Errorf("invalid dotenv syntax in %q; check quotes and KEY=value lines", absolute)
	}

	validKey := regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

	for key, value := range values {
		if !validKey.MatchString(key) || strings.ContainsRune(value, '\x00') {
			return "", fmt.Errorf("invalid environment entry in %q", absolute)
		}
	}

	// All entries are validated before changing the process environment.
	for key, value := range values {
		if _, exists := os.LookupEnv(key); !exists {
			if err = os.Setenv(key, value); err != nil {
				return "", fmt.Errorf("cannot apply environment file %q", absolute)
			}
		}
	}

	return absolute, nil
}

// Discovery is bounded by recognized module roots, not the binary's location.
// This supports go run, repository-root GoLand launches and nested example CWDs.
// Deployment outside the source tree uses an explicit -env-file or process env.
func findEnv() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", errors.New("cannot determine working directory; use -env-file")
	}

	for {
		raw, err := os.ReadFile(filepath.Join(dir, "go.mod"))

		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", errors.New("cannot inspect module root; use -env-file")
		}

		if err == nil {
			for _, line := range strings.Split(string(raw), "\n") {
				fields := strings.Fields(line)

				if len(fields) >= 2 && fields[0] == "module" {
					switch strings.Trim(fields[1], `"`) {
					case "github.com/stremovskyy/relay/examples":
						return filepath.Join(dir, ".env"), nil
					case "github.com/stremovskyy/relay":
						return filepath.Join(dir, "examples", ".env"), nil
					default:
						return "", nil // Never read another application's .env implicitly.
					}
				}
			}
		}

		parent := filepath.Dir(dir)

		if parent == dir {
			return "", nil
		}

		dir = parent
	}
}

// Require lists every missing setting in one diagnostic.
func Require(names ...string) error {
	var missing []string

	for _, name := range names {
		if strings.TrimSpace(os.Getenv(name)) == "" {
			missing = append(missing, name)
		}
	}

	if len(missing) > 0 {
		return fmt.Errorf(
			"missing configuration: %s; from the repository root run 'make quickstart' for a temporary demo or 'make setup' before go run. Check for empty environment overrides",
			strings.Join(missing, ", "),
		)
	}

	return nil
}
