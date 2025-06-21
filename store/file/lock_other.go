//go:build !unix && !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package file

import (
	"errors"
	"os"
)

func lockDirectory(string) (*os.File, error) {
	return nil, errors.New("relay/file: this development store requires a Unix-like OS; use sqlstore")
}
func unlockDirectory(*os.File) error { return nil }
