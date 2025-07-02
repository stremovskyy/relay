// relaykeys generates development signing keys. Use a secret-management system
// for production distribution; private files are created exclusively as 0600.
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

func main() {
	dir := flag.String("out", ".relay-keys", "output directory")
	names := flag.String("services", "banker,receipts,notifier", "comma-separated services")
	flag.Parse()

	if err := run(*dir, *names); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(dir, names string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}

	trusted := map[string]map[string]string{}
	valid := regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,63}$`)

	for _, name := range strings.Split(names, ",") {
		if !valid.MatchString(name) {
			return fmt.Errorf("invalid service %q", name)
		}

		pub, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}

		if err = write(filepath.Join(dir, name+".key"), []byte(base64.StdEncoding.EncodeToString(private))); err != nil {
			return err
		}

		trusted[name] = map[string]string{"dev-1": base64.StdEncoding.EncodeToString(pub)}
	}

	data, err := json.MarshalIndent(trusted, "", "  ")
	if err != nil {
		return err
	}

	return write(filepath.Join(dir, "trusted.json"), data)
}

func write(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}

	_, err = f.Write(data)
	closeErr := f.Close()

	if err != nil {
		return err
	}

	return closeErr
}
