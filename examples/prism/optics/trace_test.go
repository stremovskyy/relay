package optics

import (
	"bytes"
	"context"
	"errors"
	"math"
	"testing"

	"github.com/stremovskyy/relay/examples/prism"
	"github.com/stremovskyy/relay/examples/prism/algebra"
)

func testPatch() prism.Patch {
	return prism.Patch{
		Settings: prism.Settings{
			Level:   prism.Bands,
			Packet:  128,
			Window:  10,
			Seconds: 300,
			Scene:   "afterglow",
			Mode:    "split",
			Width:   960,
			Size:    96,
			Samples: 4,
			Bounces: 8,
		},
	}
}

func TestSphereIntersection(t *testing.T) {
	b := sphere{radius: 1}

	for _, test := range []struct {
		from, dir vec
		distance  float64
	}{
		{vec{0, 0, 4}, vec{0, 0, -1}, 3},
		{vec{0, 0, 0}, vec{1, 0, 0}, 1},
		{vec{0, 0, 1}, vec{0, 0, -1}, 2},
		{vec{0, 0, 1}, vec{0, 0, 1}, math.Inf(1)},
	} {
		if got := b.hit(test.from, test.dir); got != test.distance {
			t.Fatalf("from %v: distance %g, want %g", test.from, got, test.distance)
		}
	}
}

func TestProbeMatchesTile(t *testing.T) {
	for _, scene := range []string{"afterglow", "studio", "ion"} {
		for _, mode := range []string{"sample", "split"} {
			p := testPatch()
			p.Mode, p.Scene = mode, scene
			p.Size, p.Index = 48, 110
			b := prism.Band{Patch: p, Channel: 1}
			full, err := Trace(t.Context(), b, nil)
			if err != nil {
				t.Fatal(err)
			}

			p.Probe, p.X, p.Y = true, 484, 251
			p.Level = prism.Mirror
			b.Patch = p
			calls := 0
			one, err := Trace(t.Context(), b, func(p prism.Packet) (prism.Packet, string, error) {
				calls++
				algebra.Local(&p)

				return p, "local", nil
			})
			start := ((p.Y-240)*p.Size + p.X - 480) * 4

			if err != nil || int64(calls) != one.Units+one.Reflections || one.Rays != one.Units || one.Ray == nil ||
				!bytes.Equal(full.Data[start:start+4], one.Data) {
				t.Fatalf("%s %s: probe disagrees with render (%d calls): %v", scene, mode, calls, err)
			}
		}
	}
}

func TestProbeFailureAndCancellation(t *testing.T) {
	p := testPatch()
	p.Probe, p.X, p.Y = true, 480, 270
	b := prism.Band{Patch: p, Channel: 1}
	b.Level = prism.Scalar
	failure := errors.New("child unavailable")
	_, err := Trace(t.Context(), b, func(p prism.Packet) (prism.Packet, string, error) { return p, "", failure })

	if !errors.Is(err, failure) {
		t.Fatalf("child error was lost: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := Trace(ctx, b, func(p prism.Packet) (prism.Packet, string, error) {
		t.Fatal("dispatched after cancellation")

		return p, "", nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	b.Channel = 3

	if _, err := Trace(t.Context(), b, nil); err == nil {
		t.Fatal("accepted invalid channel")
	}
}

func TestDevelopRejectsMixedPlanes(t *testing.T) {
	p := testPatch()
	p.Index = p.Count() - 1

	if p.Bounds().Dy() != 60 {
		t.Fatal(p.Bounds())
	}

	planes := make([]prism.Plane, 3)

	for i := range planes {
		planes[i] = prism.Plane{Band: prism.Band{Patch: p, Channel: i}, Data: make([]byte, 96*60*4)}
	}

	tile, err := Develop(planes)

	if err != nil || len(tile.Pixels) != 96*60*5 {
		t.Fatal(err)
	}

	planes[1].Frame++

	if _, err := Develop(planes); err == nil {
		t.Fatal("accepted mixed frames")
	}

	planes[1].Frame--
	planes[0].Data = nil

	if _, err := Develop(planes); err == nil {
		t.Fatal("accepted truncated plane")
	}
}

// Run the actual vector stages and the scalar calculator in-process. Count
// what crosses each boundary independently of the renderer telemetry.
type meter struct {
	packets, units, hits, scalars int64
}

func (m *meter) calculate(input []prism.Columns) ([]prism.Values, string, error) {
	out := make([]prism.Values, len(input))

	for i, column := range input {
		m.scalars += int64(len(column.A))
		value, err := prism.CalculateColumn(column)
		if err != nil {
			return nil, "", err
		}

		out[i] = value
	}

	return out, "arithmetic", nil
}

func (m *meter) transform(p prism.Packet) (prism.Packet, string, error) {
	m.packets++
	n := int64(len(p.Lanes))
	if p.Unit {
		m.units += n
	} else {
		m.hits += n
	}

	if p.Level == prism.Mirror {
		algebra.Local(&p)
	} else {
		for _, stage := range []string{"dot", "factor", "apply"} {
			if err := algebra.Step(&p, stage, "vector", m.calculate); err != nil {
				return p, "", err
			}
		}
	}

	return p, "math", nil
}

func TestEveryRay(t *testing.T) {
	for _, mode := range []string{"sample", "split"} {
		for c := range 3 {
			p := testPatch()
			p.Width, p.Size, p.Mode, p.Samples, p.Bounces = 16, 16, mode, 2, 4
			b := prism.Band{Patch: p, Channel: c}
			baseline, err := Trace(t.Context(), b, nil)
			if err != nil {
				t.Fatal(err)
			}

			for _, level := range []prism.Level{prism.Mirror, prism.Vector, prism.Scalar} {
				for _, size := range []int{1, 43, 256} {
					b.Level, b.Packet = level, size
					checkBand(t, b, baseline)
				}
			}
		}
	}
}

func checkBand(t *testing.T, b prism.Band, baseline prism.Plane) {
	t.Helper()
	var m meter
	got, err := Trace(t.Context(), b, func(p prism.Packet) (prism.Packet, string, error) {
		if len(p.Lanes) > b.Packet || len(p.Lanes) == 0 {
			t.Fatalf("packet size %d", len(p.Lanes))
		}

		return m.transform(p)
	})
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(got.Data, baseline.Data) || got.Rays != baseline.Rays || got.Tests != baseline.Tests {
		t.Fatalf("%s: %s band %d disagrees with the local render", b.Scene, b.Level, b.Channel)
	}

	if m.units != got.Rays || m.hits != got.Reflections || m.packets != got.Packets || m.hits == 0 {
		t.Fatalf(
			"%s %d %s %d: %d rays, %d normalized, %d reflected",
			b.Mode,
			b.Channel,
			b.Level,
			b.Packet,
			baseline.Rays,
			m.units,
			m.hits,
		)
	}

	var want int64

	if b.Level == prism.Scalar {
		want = m.units*9 + m.hits*12
	}

	if m.scalars != want || m.scalars != got.Scalars {
		t.Fatalf("%s: %d scalar operations, reported %d, want %d", b.Level, m.scalars, got.Scalars, want)
	}

	if b.Packet == 1 && got.ScalarCalls != m.scalars {
		t.Fatal("batched a single-lane request")
	}
}

func TestCancelBetweenPackets(t *testing.T) {
	p := testPatch()
	p.Level = prism.Scalar
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var m meter
	_, err := Trace(ctx, prism.Band{Patch: p}, func(packet prism.Packet) (prism.Packet, string, error) {
		cancel()

		return m.transform(packet)
	})

	if !errors.Is(err, context.Canceled) || m.packets != 1 {
		t.Fatalf("cancel returned %v after %d packets", err, m.packets)
	}
}

func TestGallery(t *testing.T) {
	var previous int64

	for i, name := range []string{"eclipse", "aurora", "helix", "orrery", "bloom"} {
		p := testPatch()
		p.Scene, p.Width, p.Size, p.Samples, p.Bounces = name, 16, 16, 1, 3

		if !p.Valid() {
			t.Fatalf("unknown scene %s", name)
		}

		if got, want := len(stage(name).objects), 8<<(2*i); got != want {
			t.Fatalf("%s has %d spheres, want %d", name, got, want)
		}

		var tests int64

		for channel := range 3 {
			b := prism.Band{Patch: p, Channel: channel}
			local, err := Trace(t.Context(), b, nil)
			if err != nil {
				t.Fatal(err)
			}

			tests += local.Tests
			b.Level = prism.Scalar
			checkBand(t, b, local)
		}

		if tests <= previous {
			t.Fatalf("%s took %d tests after %d", name, tests, previous)
		}

		previous = tests
	}
}
