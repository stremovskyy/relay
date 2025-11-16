package lint

import "testing"

func TestFindsUnmanagedConcurrencyAndIgnoredError(t *testing.T) {
	source := []byte(`package demo
import "github.com/stremovskyy/relay"
func Handler(c relay.Call){ _, _ = relay.Effect(c,"x",a,b); go work(c) }
`)
	d, err := Check("example.go", source)

	if err != nil || len(d) != 2 {
		t.Fatalf("diagnostics=%v err=%v", d, err)
	}
}
