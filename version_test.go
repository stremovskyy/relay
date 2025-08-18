package relay

import (
	"os"
	"strings"
	"testing"
)

func TestSourceVersionMatchesPublicConstant(t *testing.T) {
	raw, err := os.ReadFile("VERSION")
	if err != nil {
		t.Fatal(err)
	}

	if strings.TrimSpace(string(raw)) != Version {
		t.Fatalf("VERSION file differs from relay.Version: %q != %q", strings.TrimSpace(string(raw)), Version)
	}
}
