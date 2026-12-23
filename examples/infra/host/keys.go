package host

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

func (p Project) WriteKeys(dir string) error {
	if p.demo == "virtualcpu" {
		return fmt.Errorf("Virtual CPU manages its own signing secret")
	}

	trusted := map[string]map[string]string{}

	for _, service := range append([]string{"caller"}, demoWorkers[p.demo]...) {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}

		if err := writeKeyFile(dir, service+".key", []byte(base64.StdEncoding.EncodeToString(private))); err != nil {
			return err
		}

		trusted[service] = map[string]string{"dev-1": base64.StdEncoding.EncodeToString(public)}
	}

	data, err := json.Marshal(trusted)
	if err != nil {
		return err
	}

	return writeKeyFile(dir, "trusted.json", data)
}

func writeKeyFile(dir, name string, data []byte) error {
	file, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}

	_, err = file.Write(data)
	closeErr := file.Close()

	if err != nil {
		return err
	}

	return closeErr
}
