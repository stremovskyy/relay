package relay_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stremovskyy/relay"
)

func TestZeroRun(t *testing.T) {
	ctx := context.Background()
	var run relay.Run[int]
	_, wait := run.Wait(ctx)
	_, snapshot := run.Snapshot(ctx)
	_, status := run.Status(ctx)
	_, page := run.InspectPage(ctx, relay.InspectOptions{})
	_, export := run.ExportDiagnostics(ctx)

	for method, err := range map[string]error{
		"Wait": wait, "Snapshot": snapshot, "Status": status, "InspectPage": page,
		"ExportDiagnostics": export, "Cancel": run.Cancel(ctx),
	} {
		if !errors.Is(err, relay.ErrInvalidRun) {
			t.Errorf("%s returned %v, want ErrInvalidRun", method, err)
		}
	}
}
