//go:build relay_demo

package prism

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stremovskyy/relay/examples/infra/host"
)

type tileView struct {
	Tile

	Run     string
	Ordinal int
}

type workerView struct {
	Role                   string
	Runs                   map[string]int
	Waiting                map[string]int64
	BusyMicros, WaitMicros int64
	Waits, Calls           int64
	Active, Peak           int
	Items                  map[string]int64
	Number                 *Number
	History                []byte
}

type renderView struct {
	Settings

	Frame, Started, Updated, Until int64
	Issued, Finished, Total        int
	PendingPackets                 int
	Paused, Stopped                bool
	Problem                        string
	Tiles                          []tileView
	Slots                          map[string]int
	Live                           map[string]workerView
	Queues                         map[string]struct{ Pending int }
}

type prismCheck struct {
	t    *testing.T
	base string
}

func (c prismCheck) call(path string, body any, status int) []byte {
	c.t.Helper()

	return host.Call(c.t, c.base, "/api/"+path, body, status)
}

func (c prismCheck) frame(number int64, ready func(renderView) bool) (renderView, map[int]tileView) {
	c.t.Helper()

	var f renderView
	tiles := map[int]tileView{}

	host.Wait(c.t, 160*time.Second, fmt.Sprintf("Prism frame %d", number), func() bool {
		response, err := host.Request(
			c.t.Context(),
			c.base,
			fmt.Sprintf("/api/frame?frame=%d&after=%d", number, len(tiles)),
			nil,
			nil,
		)
		if err != nil {
			return false
		}

		if response.StatusCode == 503 {
			_ = response.Body.Close()

			return false
		}

		f = host.Decode[renderView](c.t, host.Read(c.t, response, 200))
		host.Require(
			c.t,
			f.Frame == number && f.Problem == "",
			"frame %d: %s (expected frame %d)",
			f.Frame,
			f.Problem,
			number,
		)
		host.Require(c.t, f.Issued >= f.Finished && f.Issued-f.Finished <= f.Window, "work outside the render window")

		for _, tile := range f.Tiles {
			_, exists := tiles[tile.Index]
			host.Require(
				c.t,
				!exists && tile.Frame == number && tile.Ordinal == len(tiles)+1,
				"repeated or unordered tile %d",
				tile.Index,
			)
			tiles[tile.Index] = tile
		}

		return ready(f) && len(tiles) == f.Finished
	})

	return f, tiles
}

func (c prismCheck) render(number int64) ([]byte, map[int]tileView) {
	c.t.Helper()

	f, tiles := c.frame(number, func(f renderView) bool { return f.Stopped || f.Finished == f.Total })
	host.Require(c.t, !f.Stopped, "frame %d exceeded its time budget", number)
	pixels := make([]byte, f.Width*f.Height()*5)

	for index, tile := range tiles {
		r := (Patch{Settings: f.Settings, Index: index}).Bounds()
		row := r.Dx() * 5
		host.Require(c.t, len(tile.Pixels) == row*r.Dy(), "wrong pixel count for tile %d", index)

		for y := range r.Dy() {
			offset := ((r.Min.Y+y)*f.Width + r.Min.X) * 5
			copy(pixels[offset:offset+row], tile.Pixels[y*row:(y+1)*row])
		}
	}

	c.t.Logf("frame %d: %d tiles, %d ms, sha256=%x", number, len(tiles), f.Updated-f.Started, sha256.Sum256(pixels))

	return pixels, tiles
}

func (c prismCheck) reset(level Level, configure ...func(*Settings)) {
	c.t.Helper()

	settings := Settings{
		Scene:   "afterglow",
		Mode:    "split",
		Level:   level,
		Width:   16,
		Size:    8,
		Samples: 1,
		Bounces: 3,
		Packet:  128,
		Window:  6,
		Seconds: 150,
	}

	for _, change := range configure {
		change(&settings)
	}

	c.call("reset", settings, 204)
}

func (c prismCheck) activity(number int64, ready func(renderView) bool) renderView {
	c.t.Helper()

	var f renderView
	host.Wait(c.t, 12*time.Second, fmt.Sprintf("activity for frame %d", number), func() bool {
		f = host.Decode[renderView](c.t, c.call(fmt.Sprintf("frame?live=1&frame=%d", number), nil, 200))
		host.Require(c.t, f.Frame == number, "activity returned frame %d instead of %d", f.Frame, number)

		return len(f.Live) != 0 && ready(f)
	})

	return f
}

func TestDockerDemo(t *testing.T) {
	project := host.CheckProject(t, "prism")
	base := host.CheckDashboard(t, project)
	check := prismCheck{t, base}
	first, tiles := check.render(1)

	if host.CheckChaos() {
		check.reset(Bands)
		reference, _ := check.render(2)
		host.VerifyChaos(t, project, "prism", "camera", func(t *testing.T, _ string, i int) {
			trial := prismCheck{t, base}
			trial.reset(Bands)
			pixels, _ := trial.render(int64(3 + i))
			host.Require(t, bytes.Equal(pixels, reference), "fault changed the rendered pixels")
		})

		return
	}

	tileWorkers := map[string]bool{}

	for _, tile := range tiles {
		for _, band := range tile.Bands {
			tileWorkers[band.Worker] = true
		}
	}

	host.Require(t, len(tileWorkers) > 1, "initial render used only one trace worker")
	check.call("reset", map[string]int{"Width": -1}, 400)
	check.call("scale", map[string]any{"role": "mysql", "count": 3}, 400)
	check.call("scale", map[string]any{"role": "trace", "count": 1}, 200)
	check.call("scale", map[string]any{"role": "caller", "count": 2}, 200)
	check.reset(Bands, func(s *Settings) { s.Width, s.Size, s.Samples, s.Bounces = 960, 80, 4, 8 })
	check.frame(2, func(f renderView) bool { return f.Finished > 0 })
	check.call("pause", struct{}{}, 204)
	paused, saved := check.frame(2, func(f renderView) bool { return f.Paused && f.Issued == f.Finished })
	host.Require(t, len(saved) > 0 && len(saved) < paused.Total, "pause did not preserve a partial frame")
	check.call("run", struct{}{}, 204)
	check.frame(2, func(f renderView) bool { return f.Issued > paused.Issued })

	if err := project.KillReplica(t.Context(), "caller"); err != nil {
		t.Fatal(err)
	}

	second, recovered := check.render(2)
	host.Require(t, bytes.Equal(first, second), "recovery changed the pixels")

	for index, tile := range saved {
		host.Require(t, reflect.DeepEqual(recovered[index], tile), "recovery changed saved tile %d", index)
	}

	check.call("scale", map[string]any{"role": "trace", "count": 3}, 200)
	check.call("scale", map[string]any{"role": "scalar", "count": 2}, 200)
	check.reset(Bands)
	reference, _ := check.render(3)

	var scalarTiles map[int]tileView

	for i, level := range []Level{Mirror, Vector, Scalar} {
		check.reset(level)
		pixels, tiles := check.render(int64(i + 4))
		host.Require(t, bytes.Equal(pixels, reference), "%s distribution changed the pixels", level)

		for _, tile := range tiles {
			for _, band := range tile.Bands {
				host.Require(t, band.Units == band.Rays && band.Rays > 0, "a ray missed normalization at %s", level)
				var vectorCalls, scalars int64

				if level != Mirror {
					vectorCalls = 3 * band.Packets
				}

				if level == Scalar {
					scalars = 9*band.Units + 12*band.Reflections
				}

				host.Require(
					t,
					band.VectorCalls == vectorCalls && band.Scalars == scalars,
					"wrong vector or scalar counts at %s",
					level,
				)
			}
		}

		if level == Scalar {
			scalarTiles = tiles
		}
	}

	check.checkWorkers(scalarTiles)
	check.checkProbe(reference)
	check.checkStop(reference)
	check.checkScenes()
	t.Log("Verified recovery, all ray levels, scalar calls, Stop, timeout, five scenes and Trace timings.")
}

func (c prismCheck) checkWorkers(tiles map[int]tileView) {
	t := c.t
	roles := host.Decode[map[string][]string](t, c.call("cluster", nil, 200))
	live := c.activity(6, func(f renderView) bool {
		seen := map[string]bool{}

		for _, row := range f.Live {
			if row.Active != 0 || roles[row.Role] == nil {
				return false
			}

			seen[row.Role] = true
		}

		return len(seen) == len(roles)
	}).Live

	operations := map[string]bool{}
	var calls, expected int64
	replicas := 0

	for worker, data := range live {
		host.Require(t, slices.Contains(roles[data.Role], worker), "unknown %s worker %s", data.Role, worker)
		host.Require(t, len(data.Waiting) == 0 && len(data.Runs) == 0, "worker %s is still waiting", worker)
		host.Require(t, data.WaitMicros >= 0 && data.WaitMicros <= data.BusyMicros, "wrong wait time")

		if slices.Contains([]string{"camera", "mirror", "vector"}, data.Role) {
			host.Require(t, data.Waits > 0 && data.WaitMicros > 0, "missing wait accounting for %s", data.Role)
		}

		host.Require(t, len(data.History) == 100 && slices.Max(data.History) > 0 &&
			int(
				slices.Max(data.History),
			) <= data.Peak && int64(data.Peak) <= data.Calls, "invalid %s occupancy history", data.Role)

		if data.Role == "scalar" {
			replicas++
			host.Require(t, data.Number != nil && data.Items[data.Number.Op] > 0, "missing scalar sample")

			for op, count := range data.Items {
				operations[op] = true
				calls += count
			}
		}
	}

	for _, tile := range tiles {
		for _, band := range tile.Bands {
			expected += band.Scalars
		}
	}

	host.Require(
		t,
		replicas == 2 &&
			maps.Equal(operations, map[string]bool{"+": true, "-": true, "*": true, "/": true, "sqrt": true}),
		"unexpected scalar replicas or operations",
	)
	host.Require(t, calls >= expected, "live counters missed scalar calls")
}

func (c prismCheck) checkProbe(reference []byte) {
	t := c.t
	pixel := map[string]int{"Frame": 6, "X": 8, "Y": 4}

	var probe tileView
	host.Wait(t, 15*time.Second, "pixel probe", func() bool {
		response, err := host.Request(t.Context(), c.base, "/api/probe", pixel, nil)
		if err != nil {
			t.Fatal(err)
		}

		if response.StatusCode == 202 {
			_ = response.Body.Close()

			return false
		}

		probe = host.Decode[tileView](t, host.Read(t, response, 200))

		return true
	})

	again := host.Decode[tileView](t, c.call("probe", pixel, 200))
	host.Require(t, reflect.DeepEqual(probe, again), "reopening the probe changed the result")
	start := (4*16 + 8) * 5
	host.Require(t, bytes.Equal(probe.Pixels, reference[start:start+5]), "probe differs from rendered pixel")
	ray := probe.Ray
	host.Require(t, ray != nil && len(ray.Stages) == 3, "missing reflection stages")
	runs := map[string]bool{probe.Run: true, probe.Exposure: true, ray.MirrorRun: true, ray.VectorRun: true}
	count := 0

	for i, stage := range ray.Stages {
		host.Require(t, stage.Name == []string{"dot", "factor", "apply"}[i], "out-of-order reflection stage")

		for _, batch := range stage.Batches {
			runs[batch.Run] = true

			for _, number := range batch.Results {
				want := map[string]float64{"+": number.A + number.B, "-": number.A - number.B, "*": number.A * number.B}
				value, ok := want[number.Op]
				host.Require(
					t,
					ok && number.Worker != "" && number.Value == value,
					"incorrect probe arithmetic: %+v",
					number,
				)
				count++
			}
		}
	}

	host.Require(t, len(runs) == 10 && count == 12, "incomplete reflection provenance")

	for i, value := range ray.Out {
		host.Require(t, value == ray.Incident[i]-ray.Factor*ray.Normal[i], "incorrect reflected vector")
	}
}

func (c prismCheck) checkStop(reference []byte) {
	t := c.t

	c.reset(Scalar, func(s *Settings) { s.Width, s.Size, s.Packet, s.Window, s.Bounces = 4, 2, 1, 2, 2 })
	_, tiny := c.render(7)

	for _, tile := range tiny {
		for _, band := range tile.Bands {
			host.Require(
				t,
				band.ScalarCalls == band.Scalars && band.Scalars > 0 && band.Units == band.Rays,
				"scalar lab did not use one call per operation",
			)
		}
	}

	c.reset(Scalar, func(s *Settings) { s.Packet, s.Window, s.Samples = 1, 1, 4 })
	early := c.activity(8, func(f renderView) bool {
		if f.PendingPackets <= 0 {
			return false
		}

		for _, r := range f.Live {
			if r.Role == "scalar" && r.Number != nil {
				return true
			}
		}

		return false
	})
	active := 0

	for _, r := range early.Live {
		active += r.Active
	}

	host.Require(t, early.Finished == 0 && active > 0, "no work before completion")

	linked := c.activity(8, func(f renderView) bool {
		if _, ok := f.Queues["scalar"]; !ok {
			return false
		}

		children := map[string]bool{}

		for _, row := range f.Live {
			if row.Role == "trace" {
				for run := range row.Runs {
					children[run] = true
				}
			}
		}

		for _, row := range f.Live {
			if row.Role == "camera" {
				for key := range row.Waiting {
					run, _, _ := strings.Cut(key, "/")

					if children[run] {
						return true
					}
				}
			}
		}

		return false
	})
	host.Require(t, linked.Queues["scalar"].Pending >= 0, "negative scalar queue")

	c.call("stop", map[string]int{"Frame": 8}, 204)
	stopped, _ := c.frame(8, func(f renderView) bool { return f.Stopped })
	c.reset(Mirror, func(s *Settings) { s.Packet, s.Window, s.Samples, s.Seconds = 1, 1, 8, 1 })
	c.call("stop", map[string]int{"Frame": 8}, 204)
	expired, _ := c.frame(9, func(f renderView) bool { return f.Stopped })
	host.Require(
		t,
		stopped.Issued == 1 && expired.Issued <= 1 && expired.Updated >= expired.Until,
		"Stop or render deadline left excess work",
	)

	c.reset(Bands)
	pixels, _ := c.render(10)
	host.Require(t, bytes.Equal(pixels, reference), "reset after Stop changed pixels")
	clean := c.activity(10, func(f renderView) bool {
		for _, item := range f.Live {
			if item.Role == "film" {
				return true
			}
		}

		return false
	})

	for _, row := range clean.Live {
		host.Require(
			t,
			slices.Contains([]string{"caller", "camera", "trace", "film"}, row.Role),
			"old work leaked into the new frame",
		)
	}
}

func (c prismCheck) checkScenes() {
	t := c.t
	images := map[[32]byte]bool{}

	var previous int64

	for i, scene := range []string{"eclipse", "aurora", "helix", "orrery", "bloom"} {
		c.reset(Bands, func(s *Settings) { s.Scene = scene })
		number := int64(11 + i)
		pixels, tiles := c.render(number)
		images[sha256.Sum256(pixels)] = true
		saved, _ := c.frame(number, func(renderView) bool { return true })
		host.Require(t, saved.Slots["trace"] == 4 && saved.Slots["scalar"] == 3, "wrong trace or scalar capacity")

		var tests int64

		for _, tile := range tiles {
			for _, band := range tile.Bands {
				host.Require(t, band.StartedMicros > 0 && band.Micros > 0, "missing trace timings")
				tests += band.Tests
			}
		}

		host.Require(t, tests > previous, "scene %s did not increase work", scene)
		previous = tests
	}

	host.Require(t, len(images) == 5, "scenes returned duplicate renders")
}
