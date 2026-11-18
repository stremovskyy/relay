package model

import (
	"fmt"
	"math"
	"slices"
	"testing"
)

func TestTwoBodyForce(t *testing.T) {
	bodies := []Body{{Mass: 2}, {Position: Vec{1, 2, 2}, Mass: 3}}
	a := Forces(bodies, 0, 2)

	for k, dx := range bodies[1].Position {
		want := 3 * dx / math.Pow(9+Softening*Softening, 1.5)

		if math.Abs(a[0][k]-want) > 1e-14 || math.Abs(a[0][k]*2+a[1][k]*3) > 1e-14 {
			t.Fatalf("force imbalance: %v", a)
		}
	}

	bodies[1].Position = Vec{}

	if !slices.Equal(Forces(bodies, 0, 2), []Vec{{}, {}}) {
		t.Fatal("overlap should be finite")
	}
}

func TestBlocksMatchSinglePass(t *testing.T) {
	initial := Galaxies(257)
	reference := slices.Clone(initial)

	for step := 0; step < 20; step++ {
		Advance(reference, Forces(reference, 0, len(reference)), step == 0)
	}

	for _, size := range []int{16, 64, 128, 512} {
		bodies := Galaxies(257)

		for step := 0; step < 20; step++ {
			acc := make([]Vec, len(bodies))

			for end := len(bodies); end > 0; end -= size {
				start := max(0, end-size)
				copy(acc[start:], Forces(bodies, start, end))
			}

			Advance(bodies, acc, step == 0)
		}

		if !slices.Equal(reference, bodies) {
			t.Fatalf("trajectory changed with block size %d", size)
		}
	}
}

func BenchmarkStep(b *testing.B) {
	for _, n := range []int{1000, 4096} {
		bodies := Galaxies(n)
		acc := Forces(bodies, 0, n)

		b.Run(fmt.Sprintf("forces/%d", n), func(b *testing.B) {
			for b.Loop() {
				Forces(bodies, 0, n)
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
