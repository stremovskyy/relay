package optics

import (
	"bytes"
	"context"
	"errors"
	"math"
	"testing"

	"github.com/stremovskyy/relay/examples/prism"
)

func testPatch() prism.Patch {
	return prism.Patch{
		Settings: prism.Settings{Scene: "afterglow", Mode: "split", Width: 960, Size: 96, Samples: 4, Bounces: 8},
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
			b.Patch = p
			calls := 0
			one, err := Trace(t.Context(), b, func(r prism.Reflection) (prism.Reflection, error) {
				calls++
				d, n := r.Incident, r.Normal

				for i := range d {
					r.Out[i] = d[i] - 2*(d[0]*n[0]+d[1]*n[1]+d[2]*n[2])*n[i]
				}

				return r, nil
			})
			start := ((p.Y-240)*p.Size + p.X - 480) * 4

			if err != nil || calls != 1 || one.Ray == nil || !bytes.Equal(full.Data[start:start+4], one.Data) {
				t.Fatalf("%s %s: probe disagrees with render (%d calls): %v", scene, mode, calls, err)
			}
		}
	}
}

func TestProbeFailureAndCancellation(t *testing.T) {
	p := testPatch()
	p.Probe, p.X, p.Y = true, 480, 270
	b := prism.Band{Patch: p, Channel: 1}
	failure := errors.New("child unavailable")
	_, err := Trace(t.Context(), b, func(r prism.Reflection) (prism.Reflection, error) { return r, failure })

	if !errors.Is(err, failure) {
		t.Fatalf("child error was lost: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := Trace(ctx, b, nil); !errors.Is(err, context.Canceled) {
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
