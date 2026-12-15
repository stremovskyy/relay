package contracts

import (
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
)

func TestRenderFailures(t *testing.T) {
	_, err := prism.CalculateColumn(prism.Columns{Op: "/", A: []float64{1}, B: []float64{0}})
	f, ok := Failure(err).(*relay.Failure)

	if !ok || f.Kind != relay.Rejected || f.Code != "invalid_result" {
		t.Fatalf("bad arithmetic result: %v", f)
	}

	retry := relay.Retry("child_wait", time.Second)

	if Failure(retry) != retry {
		t.Fatal("lost the child workflow retry policy")
	}
}
