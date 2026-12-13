// Package nested connects an operation to a workflow owned by its service.
package nested

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/worker"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/control"
)

// Child runs a workflow from a read-only parent operation.
type Child[I, O any] struct {
	client   relay.WorkflowClient[I, O]
	activity *control.Activity
}

// Serve registers the child plan on every replica, including those that
// only pick up a run after the submitting replica exits.
func (c *Child[I, O]) Serve(
	service *relay.Service,
	activity *control.Activity,
	plan relay.Workflow[I, O],
) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c.activity = activity
	slots := prism.Slots[service.Name]
	node, _, closeConnections, err := worker.Connect(service, slots, prism.BrokerPoll)
	if err != nil {
		return err
	}

	defer closeConnections()

	c.client, err = relay.Register(node, plan)
	if err != nil {
		return err
	}

	return node.Serve(ctx)
}

// Run uses the parent step, not the attempt or replica, as the child identity.
// Recheck a long wait without changing the identity of the child.
func (c *Child[I, O]) Run(call relay.Call, frame int64, name string, input I) (O, string, error) {
	ctx, cancel := context.WithTimeout(call.Context(), 2*time.Second)
	defer cancel()

	return c.RunContext(ctx, call, frame, name, input)
}

// RunContext lets a band interrupt a packet wait when the frame stops.
func (c *Child[I, O]) RunContext(
	ctx context.Context,
	call relay.Call,
	frame int64,
	name string,
	input I,
) (O, string, error) {
	var zero O
	run, err := c.client.ForTenant(call.Tenant()).
		WithKey(call.OperationKey(name)).
		WithInput(input).
		Submit(call.Context())
	if err != nil {
		if errors.Is(err, relay.ErrConflict) {
			return zero, "", relay.Attention("child_input_changed")
		}

		return zero, "", relay.Retry("child_submission", time.Second)
	}

	defer c.activity.Wait(frame, run.ID)()

	out, err := run.Wait(ctx)
	if err != nil {
		var failure *relay.RunError

		if errors.As(err, &failure) {
			if failure.State.Terminal() {
				return zero, run.ID, relay.Reject("child_" + string(failure.State))
			}

			return zero, run.ID, relay.Attention("child_" + string(failure.State))
		}

		if errors.Is(err, context.DeadlineExceeded) && call.Context().Err() == nil {
			return zero, run.ID, relay.Recheck(call, 100*time.Millisecond)
		}

		return zero, run.ID, relay.Retry("child_wait", time.Second)
	}

	return out, run.ID, nil
}
