package main

import (
	"strconv"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/contracts"
	"github.com/stremovskyy/relay/examples/prism/control"
	"github.com/stremovskyy/relay/examples/prism/nested"
	"github.com/stremovskyy/relay/examples/prism/optics"
)

type tracer struct {
	name     string
	activity *control.Activity
	broker   control.Broker
	mirror   nested.Child[prism.Packet, prism.Packet]
}

func (t *tracer) trace(call relay.Call, b prism.Band) (prism.Plane, error) {
	if b.Channel < 0 || b.Channel > 2 {
		return prism.Plane{}, relay.Reject("invalid_band")
	}

	defer t.activity.Begin(b.Frame, call.RunID(), []string{"red", "green", "blue"}[b.Channel], 1)()

	start := time.Now()

	deadline := time.UnixMilli(b.Until)

	if b.Probe {
		deadline = start.Add(2 * time.Minute)
	}

	if !start.Before(deadline) {
		return prism.Plane{}, relay.Reject("render_expired")
	}

	ctx, cancel := t.broker.Watch(call.Context(), b.Frame, deadline)
	defer cancel()

	stopped, err := t.broker.Check(ctx, b.Frame)
	if err != nil {
		return prism.Plane{}, relay.Retry("stop_check", time.Second)
	}

	if stopped {
		return prism.Plane{}, relay.Reject("render_stopped")
	}

	seq := 0
	nextReport := start.Add(500 * time.Millisecond)
	result, err := optics.Trace(ctx, b, func(p prism.Packet) (prism.Packet, string, error) {
		seq++
		p.Frame = b.Frame

		result, id, err := t.mirror.RunContext(ctx, call, b.Frame, "packet-"+strconv.Itoa(seq), p)

		if !b.Probe && err == nil && time.Now().After(nextReport) {
			t.broker.Report(ctx, b.Frame, b.Index, b.Channel, seq)
			nextReport = time.Now().Add(500 * time.Millisecond)
		}

		return result, id, err
	})

	if ctx.Err() != nil && call.Context().Err() == nil {
		return prism.Plane{}, relay.Reject("render_stopped")
	}

	result.StartedMicros = start.UnixMicro()
	result.Worker = t.name
	result.Attempt = call.Attempt()
	result.Micros = time.Since(start).Microseconds()

	return result, contracts.Failure(err)
}
