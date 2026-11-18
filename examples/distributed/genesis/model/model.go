// Package model implements a small, deterministic gravitational N-body simulation.
// All quantities use dimensionless units with G = 1.
package model

import (
	"math"
	"math/rand/v2"
)

type Vec [3]float64

type Body struct {
	Position, Velocity Vec
	Mass               float64
}

const (
	Softening = 0.065
	DT        = 0.012
)

// Galaxies creates two inclined disks. A massive core and approximate
// circular velocities give the disks time to interact before the first pass.
func Galaxies(count int) []Body {
	r := rand.New(rand.NewPCG(7341, 19))
	bodies := make([]Body, count)

	for i := range bodies {
		side := float64(i%2*2 - 1)
		center := Vec{side * 1.03, side * 0.205, side * 0.14}
		drift := Vec{-side * 0.14, side * 0.33, -side * 0.055}

		if i < 2 {
			bodies[i] = Body{center, drift, 0.78}
			continue
		}

		// Two loose spiral arms with a denser, warmer central bulge.
		u := r.Float64()
		radius := 0.045 + 1.04*u*u
		angle := float64(r.IntN(2))*math.Pi + side*(radius*5.4+0.4) + r.NormFloat64()*(0.22+0.38*(1-u))
		tilt := side*0.62 + 0.18
		s, c := math.Sincos(angle)
		st, ct := math.Sincos(tilt)
		speed := math.Sqrt((0.78 + 0.22*u) * radius * radius / math.Pow(radius*radius+Softening*Softening, 1.5))
		height := r.NormFloat64() * (0.022 + 0.04*(1-u))
		bodies[i] = Body{
			Position: Vec{
				center[0] + radius*c,
				center[1] + radius*s*ct - height*st,
				center[2] + radius*s*st + height*ct,
			},
			Velocity: Vec{drift[0] - speed*s, drift[1] + speed*c*ct, drift[2] + speed*c*st},
			Mass:     0.44 / float64(count-2),
		}
	}

	return bodies
}

// Forces computes accelerations for a disjoint range of targets against the
// same frozen sources. Each target sums in index order, independent of scheduling.
func Forces(bodies []Body, start, end int) []Vec {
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

// Advance uses leapfrog integration. After the first half kick, velocities
// are staggered by half a time step relative to positions.
func Advance(bodies []Body, acceleration []Vec, first bool) {
	kick := DT

	if first {
		kick /= 2
	}

	for i := range bodies {
		for k := range 3 {
			bodies[i].Velocity[k] += acceleration[i][k] * kick
			bodies[i].Position[k] += bodies[i].Velocity[k] * DT
		}
	}
}
