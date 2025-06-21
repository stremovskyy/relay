//go:build unix || linux || darwin || freebsd || openbsd || netbsd || dragonfly

package file

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func lockDirectory(path string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(path, "LOCK"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}

	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()

		return nil, fmt.Errorf("relay/file: directory is already in use: %w", err)
	}

	return f, nil
}

func unlockDirectory(f *os.File) error {
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)

	return f.Close()
}
