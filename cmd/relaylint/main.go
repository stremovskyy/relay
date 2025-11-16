package main

import (
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/stremovskyy/relay/internal/lint"
)

func main() {
	flag.Parse()
	paths := flag.Args()

	if len(paths) == 0 {
		paths = []string{"."}
	}

	count := 0

	for _, root := range paths {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}

			if d.IsDir() {
				if d.Name() == ".git" || d.Name() == "vendor" {
					return filepath.SkipDir
				}

				return nil
			}

			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") ||
				strings.HasSuffix(path, "relay_gen.go") {
				return nil
			}

			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}

			found, err := lint.Check(path, raw)
			if err != nil {
				return err
			}

			for _, item := range found {
				fmt.Printf("%s: %s\n", item.Position, item.Message)
				count++
			}

			return nil
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}

	if count > 0 {
		os.Exit(1)
	}
}
