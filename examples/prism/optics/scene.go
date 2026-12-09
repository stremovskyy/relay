// Package optics traces one colour channel at a time. All distances are in scene units.
package optics

import "math"

type vec struct{ x, y, z float64 }

func (v vec) add(w vec) vec     { return vec{v.x + w.x, v.y + w.y, v.z + w.z} }
func (v vec) sub(w vec) vec     { return vec{v.x - w.x, v.y - w.y, v.z - w.z} }
func (v vec) mul(k float64) vec { return vec{v.x * k, v.y * k, v.z * k} }
func (v vec) dot(w vec) float64 { return v.x*w.x + v.y*w.y + v.z*w.z }
func (v vec) unit() vec         { return v.mul(1 / math.Sqrt(v.dot(v))) }
func square(x float64) float64  { return x * x }

type (
	colour   [3]float64
	material int
)

const (
	glass material = iota
	chrome
	matte
	gold
	obsidian
	planet
	jade
	ice
	rose
	amber
)

type sphere struct {
	center vec
	radius float64
	kind   material
}

type scene struct {
	name                   string
	objects                []sphere
	zenith, horizon, light colour
	studio                 bool
}

func stage(name string) scene {
	if name != "afterglow" && name != "studio" && name != "ion" {
		return gallery(name)
	}

	s := scene{
		objects: []sphere{
			{vec{0, 1.29, 0}, 1.08, glass},
			{vec{-1.82, .73, -.32}, .73, chrome},
			{vec{1.69, .62, .54}, .62, gold},
			{vec{-1.01, .29, 1.27}, .29, matte},
			{vec{.84, .16, 1.51}, .16, chrome},
		},
		zenith: colour{.006, .005, .04}, horizon: colour{1.42, .125, .08}, light: colour{1, .43, .14},
	}

	switch name {
	case "ion":
		s.zenith, s.horizon, s.light = colour{.003, .012, .037}, colour{.046, .38, .82}, colour{.1, 1, .86}
		s.objects = []sphere{
			{vec{0, 1.36, 0}, 1.24, chrome},
			{vec{-1.76, .64, .65}, .64, glass},
			{vec{1.62, 1.26, -.85}, .53, glass},
			{vec{2.2, .38, .36}, .38, chrome},
			{vec{-.77, 2.67, -.06}, .17, gold},
			{vec{.84, .34, 1.45}, .34, matte},
		}

	case "studio":
		s.studio = true
		s.zenith, s.horizon, s.light = colour{.012, .022, .06}, colour{.18, .16, .32}, colour{.78, .9, 1}
		s.objects = []sphere{
			{vec{0, 1.04, 0}, 1.04, glass},
			{vec{-1.74, .74, .38}, .74, matte},
			{vec{1.84, .89, -.27}, .89, chrome},
		}
	}

	return s
}

func (b sphere) hit(o, d vec) float64 {
	v := b.center.sub(o)
	proj := v.dot(d)
	disc := proj*proj - v.dot(v) + b.radius*b.radius

	if disc < 0 {
		return math.Inf(1)
	}

	delta := math.Sqrt(disc)

	if proj-delta > 1e-5 {
		return proj - delta
	}

	if proj+delta > 1e-5 {
		return proj + delta
	}

	return math.Inf(1)
}

// A luminous hoop at the back of the set and two large studio softboxes.
// The same environment is visible in all reflected and transmitted rays.
func (s *scene) sky(o, d vec, c int) float64 {
	h := max(0, d.y)
	v := s.zenith[c] + s.horizon[c]*math.Exp(-27*h)

	if d.z < -.01 {
		x := d.x / (-d.z)
		y := d.y / (-d.z)
		if s.name != "" {
			v += s.backdrop(x, y, c)
		} else {
			r := math.Hypot(x, y+.078)
			edge := math.Abs(r - .239)
			v += s.light[c] * (8*math.Exp(-square(edge/.003)) + .92*math.Exp(-edge*78) + .21*math.Exp(-r*r*17))

			if !s.studio {
				v += colour{.026, .006, .145}[c] * math.Exp(-square((h-.08)*14))
				v += stars(x, y) * .57

				// Three receding ridges. Haze preserves the colour of the horizon.
				for i := range 3 {
					a := float64(i)
					base := .013 + .011*a

					// The four waves together rise at most .021 above the base.
					if h > base+.022 {
						continue
					}

					x := x * (1 + .27*a)
					ridge := base + .011*math.Sin(
						27*x+7*a,
					) + .006*math.Sin(
						73*x+23*a,
					) + .003*math.Sin(
						162*x+21*a,
					) + .001*math.Sin(
						648*x,
					)

					if h < ridge {
						return s.zenith[c] + v*(.03+.09*a)*math.Exp(-50*h)
					}
				}
			}
		}
	}

	if d.y > .05 {
		p := o.add(d.mul((5 - o.y) / d.y))
		v += 2.6 * math.Exp(-square((p.x+1)/3.5)-square((p.z-1)/.52))
		v += s.light[c] * 3 * math.Exp(-square((p.x-3)/.2)-square(p.z/1.6))
	}

	if d.z > .1 {
		v += .15 * math.Exp(-square((d.y+.2)/.12))
		v += colour{.39, .56, 1}[c] * .85 * math.Exp(-square((d.x+.52)/.041)-square((d.y-.3)/.43))
		v += s.light[c] * 1.2 * math.Exp(-square((d.x-.58)/.05)-square((d.y-.26)/.3))
	}

	return v
}

func stars(x, y float64) float64 {
	u, v := x*92, y*92
	seed := uint32(math.Floor(u))*0x9e3779b1 ^ uint32(math.Floor(v))*0x85ebca77
	seed ^= seed >> 16
	seed *= 0x7feb352d

	if seed%7 != 0 {
		return 0
	}

	dx := u - math.Floor(u) - float64(seed>>8&255)/256
	dy := v - math.Floor(v) - float64(seed>>16&255)/256

	return float64(seed>>24) / 210 * math.Exp(-180*(dx*dx+dy*dy))
}
