package optics

import (
	"context"
	"iter"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/prism"
)

type Transform func(prism.Packet) (prism.Packet, string, error)

type request struct {
	lane          prism.Lane
	unit, inspect bool
}

type pixel struct {
	next func() (*request, bool)
	stop func()
}

// Each iterator suspends the ordinary recursive tracer at its next
// dependency. Advancing in raster order keeps packet keys stable on retry.
func wave(
	ctx context.Context,
	b prism.Band,
	plane *prism.Plane,
	first, count int,
	draw func(int, *path),
	run Transform,
) error {
	pixels := make([]pixel, count)

	for i := range pixels {
		pixels[i].next, pixels[i].stop = iter.Pull(func(yield func(*request) bool) {
			p := path{yield: yield}
			draw(first+i, &p)
		})
		defer pixels[i].stop()
	}

	for len(pixels) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}

		active := pixels[:0]
		var groups [2][]*request

		for _, px := range pixels {
			r, ok := px.next()

			if !ok {
				continue
			}

			active = append(active, px)
			group := 0

			if !r.unit {
				group = 1
			}

			groups[group] = append(groups[group], r)
		}

		pixels = active

		for i, g := range groups {
			if len(g) == 0 {
				continue
			}

			if err := dispatch(b.Level, plane, g, i == 0, run); err != nil {
				return err
			}
		}
	}

	return nil
}

func dispatch(level prism.Level, plane *prism.Plane, group []*request, unit bool, run Transform) error {
	packet := prism.Packet{Level: level, Unit: unit, Lanes: make([]prism.Lane, len(group)), Inspect: -1}

	for i, r := range group {
		packet.Lanes[i] = r.lane

		if r.inspect {
			packet.Inspect = i
		}
	}

	result, id, err := run(packet)
	if err != nil {
		return err
	}

	if len(result.Lanes) != len(group) || result.Unit != unit || result.Level != level {
		return relay.Reject("invalid_transform")
	}

	for i, r := range group {
		r.lane = result.Lanes[i]
	}

	if k := packet.Inspect; k >= 0 {
		plane.Ray = &prism.Reflection{
			Lane:      result.Lanes[k],
			Mirror:    result.Mirror,
			MirrorRun: id,
			VectorRun: result.VectorRun,
			Stages:    result.Stages,
		}
	}

	plane.Packets++
	count := int64(len(group))
	if unit {
		plane.Units += count
	} else {
		plane.Reflections += count
	}
	plane.VectorCalls += result.VectorCalls
	plane.ScalarCalls += result.ScalarCalls
	plane.Scalars += result.Scalars

	return nil
}
