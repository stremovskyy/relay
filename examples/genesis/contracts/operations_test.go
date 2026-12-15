package contracts

import (
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis"
)

func TestSimulationFailures(t *testing.T) {
	for _, tc := range []struct {
		err   error
		kind  relay.ErrorKind
		delay time.Duration
	}{
		{genesis.Invalid("invalid_frame"), relay.Rejected, 0},
		{genesis.Unavailable("tree_unavailable"), relay.Retryable, time.Second},
	} {
		f, ok := Failure(tc.err).(*relay.Failure)

		if !ok || f.Kind != tc.kind || f.Delay != tc.delay || f.Code != tc.err.Error() {
			t.Errorf("%v: got %+v", tc.err, f)
		}
	}
}
