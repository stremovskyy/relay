package optics

import "math"

// The five sets quadruple the sphere count at each step. All geometry
// participates in visibility, reflections and shadow tests.
func gallery(name string) scene {
	s := scene{name: name, zenith: colour{.002, .004, .018}}
	add := func(kind material, x, y, z, r float64) {
		s.objects = append(s.objects, sphere{vec{x, y, z}, r, kind})
	}

	switch name {
	case "eclipse":
		s.horizon, s.light = colour{1, .098, .014}, colour{1, .26, .035}
		add(obsidian, 0, 1.92, 0, .92)

		for i, k := range []material{gold, chrome, glass, gold, chrome, glass, gold} {
			x := float64(i-3) * .81
			r := .34 - .065*math.Abs(float64(i-3))
			add(k, x, .48+.075*x*x, .7-.22*x*x, r)
		}

	case "aurora":
		s.horizon, s.light = colour{.015, .14, .23}, colour{.13, 1, .68}
		// Two arcs meet at a suspended lens above the water.
		add(glass, 0, 1.22, 0, .84)
		add(gold, 0, 2.41, 0, .12)

		for side := -1.; side <= 1; side += 2 {
			for i := range 15 {
				t := float64(i) / 14
				r := .148 - .10*t
				k := chrome

				if i%4 == 0 {
					k = jade
				}

				add(k, side*(1.13+3.65*t), .32+2.3*math.Sin(t*2.89), .6-3.7*t, r)
			}
		}

	case "helix":
		s.horizon, s.light = colour{.18, .022, .35}, colour{1, .22, .6}

		for i := range 64 {
			x := float64(i)*.137 - 4.3
			a := x * 1.84

			for j, k := range []material{rose, ice} {
				if i%8 == 0 {
					k = glass
				} else if i%4 == 0 {
					k = chrome
				}
				y, z := math.Sincos(a + float64(j)*math.Pi)
				add(k, x, 1.43+.14*x+.81*y, .83*z, .116)
			}
		}

	case "orrery":
		s.horizon, s.light = colour{.062, .038, .16}, colour{1, .57, .26}
		add(planet, 0, 1.55, 0, 1.04)
		add(chrome, -2.1, 2.43, -1, .34)
		add(glass, 2.05, .54, .65, .41)
		add(gold, -1.6, .33, 1, .24)

		// The near side of the rings passes in front of the planet.
		for j, n := range []int{116, 168, 224} {
			r := 1.42 + float64(j)*.39

			for i := range n {
				y, x := math.Sincos(2 * math.Pi * float64(i) / float64(n))
				k := gold

				if j == 1 {
					k = chrome
				}

				if i%9 == 0 {
					k = amber
				}

				add(k, r*x, 1.55+r*(.32*x-.21*y), r*y, r*2.84/float64(n))
			}
		}

	case "bloom":
		s.horizon, s.light = colour{.013, .052, .128}, colour{.25, .62, 1}
		// Phyllotaxis. The golden angle keeps the spirals evenly populated.
		angle := math.Pi * (3 - math.Sqrt(5))

		for i := range 2048 {
			t := math.Sqrt((float64(i) + .5) / 2048)
			a := angle * float64(i)
			y, x := math.Sincos(a)
			petal := .5 + .5*math.Cos(11*a-9*t)
			r := 1.43 * t * (1 + .24*petal*t)
			k := jade

			switch {
			case t < .18 || i%13 == 0:
				k = amber
			case petal < .22:
				k = gold
			case petal < .55:
				k = chrome
			case t > .74:
				k = ice
			}

			add(k, x*r, 1.48+y*r*.83, .53*petal*t-.84*t*t, .027+.009*petal)
		}
	}

	return s
}

// Surface radiance on the orbiting bodies, seen by direct and reflected rays.
func (s *scene) surface(k material, n, d vec, c int) float64 {
	rim := math.Pow(1-math.Abs(n.dot(d)), 3)
	day := max(0., n.dot(vec{-.78, .56, .27}))

	switch k {
	case obsidian:
		return .001 + s.light[c]*(.87*rim+.04*day*day)

	case planet:
		lat := n.y - .32*n.x
		band := .53 + .18*math.Sin(24*lat) + .12*math.Cos(91*lat) + .07*math.Sin(337*lat)

		return (.025+day*1.8)*(.018+band*band*colour{1, .47, .23}[c]) + rim*colour{.35, .48, .93}[c]
	}

	tint := colour{1, .39, .038}

	switch k {
	case jade:
		tint = colour{.008, .92, .52}
	case rose:
		tint = colour{1, .024, .21}
	case ice:
		tint = colour{.026, .4, 1}
	}

	return tint[c]*(.083+day*day*.94+1.25*rim) + 1.8*math.Pow(day, 32)
}

func (s *scene) backdrop(x, y float64, c int) float64 {
	v := stars(x, y) * .88

	switch s.name {
	case "eclipse":
		r := math.Hypot(x, y-.014)
		a := math.Atan2(y-.014, x)
		edge := math.Abs(r - .159)
		flame := 1 + .18*math.Cos(19*a) + .07*math.Sin(93*a) + .052*math.Cos(371*a)
		v += s.light[c] * (9*math.Exp(-edge*640) + 1.46*math.Exp(-edge*48/flame) + .12*math.Exp(-edge*8))

	case "aurora":
		for i := range 3 {
			u := x + float64(i)*.36
			h := y - .10 - .042*math.Sin(9*u) - .022*math.Sin(21*u)
			folds := .63 + .21*math.Sin(158*u) + .14*math.Sin(418*u)
			tint := colour{.031, 1, .53}

			if i == 1 {
				tint = colour{.38, .16, 1}
			}

			v += .44 * tint[c] * folds * math.Exp(-math.Abs(h)*26+14*h)
		}

	case "helix":
		v += colour{.058, .011, .43}[c] * math.Exp(-square((y-.1*x)*9))
		v += colour{.35, .03, .12}[c] * math.Exp(-square((x+.23)*4))

	case "bloom":
		r := math.Hypot(x, y+.04)
		v += colour{.018, .15, .18}[c]*math.Exp(-9*r) + .25*stars(x*2.3, y*2.3)

		for i := range 2 {
			ring := r - .315 - .034*float64(i)
			v += colour{.045, .18, .2}[c] * math.Exp(-900*math.Abs(ring))
		}

	case "orrery":
		h := y + .21*x - .078 + .02*math.Sin(21*x)
		v += colour{.092, .043, .31}[c] * math.Exp(-math.Abs(h)*18)
		v += .45*stars(x*1.9, y*1.9) + .3*stars(x*3.1, y*3.1)
	}

	return v
}
