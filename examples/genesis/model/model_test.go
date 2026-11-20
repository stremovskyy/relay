package model

import (
	"fmt"
	"math"
	"slices"
	"testing"
)

func TestTwoBodyForce(t *testing.T) {
	bodies := []Body{{Mass: 2}, {Position: Vec{1, 2, 2}, Mass: 3}}
	a, _ := Build(bodies).Forces(0, 2, Theta)

	for k, dx := range bodies[1].Position {
		want := 3 * dx / math.Pow(9+Softening*Softening, 1.5)

		if math.Abs(a[0][k]-want) > 1e-14 || math.Abs(a[0][k]*2+a[1][k]*3) > 1e-14 {
			t.Fatalf("force imbalance: %v", a)
		}
	}

	bodies[1].Position = Vec{}

	if a, _ := Build(bodies).Forces(0, 2, Theta); !slices.Equal(a, []Vec{{}, {}}) {
		t.Fatal("overlap should be finite")
	}
}

func TestBlocksMatchSinglePass(t *testing.T) {
	initial := Galaxies(257)
	reference := slices.Clone(initial)

	for step := 0; step < 20; step++ {
		a, _ := Build(reference).Forces(0, len(reference), Theta)
		Advance(reference, a, step == 0)
	}

	for _, size := range []int{16, 64, 128, 512} {
		bodies := Galaxies(257)

		for step := 0; step < 20; step++ {
			tree := Build(bodies)
			acc := make([]Vec, len(bodies))

			for end := len(bodies); end > 0; end -= size {
				start := max(0, end-size)
				part, _ := tree.Forces(start, end, Theta)
				copy(acc[start:], part)
			}

			Advance(bodies, acc, step == 0)
		}

		if !slices.Equal(reference, bodies) {
			t.Fatalf("trajectory changed with block size %d", size)
		}
	}
}

// Exact all-pairs reference for accuracy and timing comparisons.
func direct(bodies []Body, start, end int) []Vec {
	out := make([]Vec, end-start)

	for i := start; i < end; i++ {
		p := bodies[i].Position
		var a Vec

		for j := range bodies {
			if i == j {
				continue
			}

			b := &bodies[j]
			x, y, z := b.Position[0]-p[0], b.Position[1]-p[1], b.Position[2]-p[2]
			r2 := x*x + y*y + z*z + Softening*Softening
			scale := b.Mass / (r2 * math.Sqrt(r2))
			a[0] += x * scale
			a[1] += y * scale
			a[2] += z * scale
		}

		out[i-start] = a
	}

	return out
}

func BenchmarkStep(b *testing.B) {
	for _, n := range []int{256, 1000, 2048, 4096, 16384} {
		bodies := Galaxies(n)
		acc, _ := Build(bodies).Forces(0, n, Theta)

		b.Run(fmt.Sprintf("direct/%d", n), func(b *testing.B) {
			for b.Loop() {
				direct(bodies, 0, n)
			}
		})

		b.Run(fmt.Sprintf("build/%d", n), func(b *testing.B) {
			for b.Loop() {
				Build(bodies)
			}
		})

		b.Run(fmt.Sprintf("barnes-hut/%d", n), func(b *testing.B) {
			for b.Loop() {
				Build(bodies).Forces(0, n, Theta)
			}
		})

		b.Run(fmt.Sprintf("advance/%d", n), func(b *testing.B) {
			frame := slices.Clone(bodies)

			for b.Loop() {
				Advance(frame, acc, false)
			}
		})
	}
}

func TestAccuracy(t *testing.T) {
	for _, n := range []int{256, 1000, 2048, 4096} {
		bodies := Galaxies(n)
		tree := Build(bodies)
		want := direct(bodies, 0, n)

		for _, theta := range []float64{0, Theta} {
			got, terms := tree.Forces(0, n, theta)
			var diff, norm float64

			for i, a := range got {
				for k, v := range a {
					d := v - want[i][k]
					diff += d * d
					norm += want[i][k] * want[i][k]
				}
			}

			rms := math.Sqrt(diff / norm)
			t.Logf("N=%d theta=%g nodes=%d terms=%d relative RMS=%.7g", n, theta, len(tree.Cells), terms, rms)
			if theta == 0 {
				if !(rms < 1e-12) || terms != n*(n-1) {
					t.Fatal("exact traversal mismatch")
				}
			} else if !(rms < 0.01) || terms >= n*(n-1)/2 {
				t.Fatal("inaccurate or ineffective approximation")
			}
		}
	}
}

func TestCoincidentCluster(t *testing.T) {
	// Even at an extreme opening angle, a target's own branch must open.
	bodies := make([]Body, 12)

	for i := range bodies {
		bodies[i].Mass = 1
	}

	bodies[0] = Body{Position: Vec{4, 0, 0}, Mass: 11}
	tree := Build(bodies)
	root := tree.Cells[0]

	if root.Mass != 22 || root.Center != (Vec{2, 0, 0}) || len(tree.Cells) > 34 {
		t.Fatalf("invalid cluster: %+v (%d nodes)", root, len(tree.Cells))
	}

	got, _ := tree.Forces(0, len(bodies), 100)

	for i, a := range direct(bodies, 0, len(bodies)) {
		for k, x := range a {
			if !(math.Abs(x-got[i][k]) < 1e-14) {
				t.Fatalf("target %d: got %v, want %v", i, got[i], a)
			}
		}
	}
}
