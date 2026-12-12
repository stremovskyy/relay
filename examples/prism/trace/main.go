package main

import (
	"context"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/chaos"
	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/control"
	"github.com/stremovskyy/relay/examples/prism/nested"
	"github.com/stremovskyy/relay/examples/prism/optics"
)

func main() {
	name, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}

	broker := control.Open()
	defer broker.Close()

	service := relay.NewService("trace")
	activity := control.Track(service.Name, name)
	defer activity.Close()

	var mirror nested.Child[prism.Packet, prism.Packet]

	// Leave capacity for child dispatch for the entire band, including the
	// gaps between packets. Rechecking halfway would replay the whole prefix.
	slots := prism.Slots[service.Name]
	busy := make(chan struct{}, slots-1)
	prism.Trace.On(service).Bind(chaos.Wrap(func(call relay.Call, b prism.Band) (prism.Plane, error) {
		if b.Channel < 0 || b.Channel > 2 {
			return prism.Plane{}, relay.Reject("invalid_band")
		}

		defer activity.Begin(b.Frame, call.RunID(), []string{"red", "green", "blue"}[b.Channel], 1)()

		start := time.Now()

		if b.Level != prism.Bands {
			select {
			case busy <- struct{}{}:
				defer func() { <-busy }()
			default:
				return prism.Plane{}, relay.Recheck(call, 250*time.Millisecond)
			}
		}

		deadline := time.UnixMilli(b.Until)

		if b.Probe {
			deadline = start.Add(2 * time.Minute)
		}

		if !start.Before(deadline) {
			return prism.Plane{}, relay.Reject("render_expired")
		}

		ctx, cancel := context.WithDeadline(call.Context(), deadline)
		defer cancel()

		stopped, err := broker.Check(ctx, b.Frame)
		if err != nil {
			return prism.Plane{}, relay.Retry("stop_check", time.Second)
		}

		if stopped {
			return prism.Plane{}, relay.Reject("render_stopped")
		}

		go broker.Watch(ctx, b.Frame, cancel)

		seq := 0
		nextReport := start.Add(500 * time.Millisecond)
		result, err := optics.Trace(ctx, b, func(p prism.Packet) (prism.Packet, string, error) {
			seq++
			p.Frame = b.Frame

			result, id, err := mirror.RunContext(ctx, call, b.Frame, "packet-"+strconv.Itoa(seq), p)

			if !b.Probe && err == nil && time.Now().After(nextReport) {
				broker.Report(ctx, b.Frame, b.Index, b.Channel, seq)
				nextReport = time.Now().Add(500 * time.Millisecond)
			}

			return result, id, err
		})

		if ctx.Err() != nil && call.Context().Err() == nil {
			return prism.Plane{}, relay.Reject("render_stopped")
		}

		result.StartedMicros = start.UnixMicro()
		result.Worker = name
		result.Attempt = call.Attempt()
		result.Micros = time.Since(start).Microseconds()

		return result, err
	}))
	plan := relay.Pipe[prism.Packet, prism.Packet]("ray-math").Then(prism.Transform).MustBuild()

	if err := mirror.Serve(service, activity, plan); err != nil {
		log.Fatal(err)
	}
}
