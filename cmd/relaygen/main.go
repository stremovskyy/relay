// relaygen generates type-safe bindings from annotated Go interfaces.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/stremovskyy/relay/internal/generator"
)

func main() {
	input := flag.String("file", "contracts.go", "annotated contract source")
	output := flag.String("out", "relay_gen.go", "generated output file")
	check := flag.Bool("check", false, "fail if generated output is stale")
	flag.Parse()
	raw, err := os.ReadFile(*input)
	if err == nil {
		raw, err = generator.Generate(*input, raw)
	}

	if err == nil && *check {
		existing, e := os.ReadFile(*output)

		if e != nil || string(existing) != string(raw) {
			err = fmt.Errorf("%s is stale; run go generate", *output)
		}
	} else if err == nil {
		err = os.WriteFile(*output, raw, 0644)
	}

	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
