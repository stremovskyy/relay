package routing

import (
	"strings"
	"testing"
)

func TestValidIdentifier(t *testing.T) {
	for _, name := range []string{"a", "Order.1_v-2", strings.Repeat("Z", 64)} {
		if !ValidIdentifier(name) {
			t.Errorf("rejected %q", name)
		}
	}

	for _, name := range []string{"", "1abc", "_a", "a/b", "a b", "a\n", "aБ", strings.Repeat("a", 65)} {
		if ValidIdentifier(name) {
			t.Errorf("accepted %q", name)
		}
	}
}
