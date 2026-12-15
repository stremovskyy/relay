package machine

import (
	"fmt"
	"math"
)

// Finite binary16 values are integer multiples of 2^-24. Keep the exact
// magnitude through addition (41 bits) or multiplication (80 bits), then
// round once. This trades many gates for a particularly simple datapath.
type halfFloat struct {
	sign, special, nan, zero wire
	significand, shift       word
}

func (c *circuit) unpack(h word) halfFloat {
	exp := h[10:15]
	special := c.reduce("AND", exp)
	normal := c.reduce("OR", exp)
	sig := append(extend(h[:10], 10), normal)
	shift, _ := c.sub(exp, constant(5, 1))

	return halfFloat{
		sign: h[15], special: special, nan: c.binary("AND", special, c.reduce("OR", h[:10])),
		zero: c.not(c.reduce("OR", h[:15])), significand: sig,
		shift: c.bus("MUX", constant(5, 0), shift, normal),
	}
}

func (c *circuit) floating(op string, x, y word) word {
	a, b := c.unpack(x), c.unpack(y)
	diff := c.binary("XOR", a.sign, b.sign)
	special := c.binary("OR", a.special, b.special)
	nan := c.binary("OR", a.nan, b.nan)
	var magnitude word
	var sign, invalid wire
	fraction := 24
	if op == "MUL" {
		product := c.multiply(a.significand, b.significand, 22)
		shift, _ := c.add(extend(a.shift, 6), extend(b.shift, 6), 0)
		magnitude = c.barrel(extend(product, 80), shift, false, 0)
		fraction = 48
		sign = diff
		invalid = c.binary("AND", special, c.binary("OR", a.zero, b.zero))
	} else {
		l := c.barrel(extend(a.significand, 41), a.shift, false, 0)
		r := c.barrel(extend(b.significand, 41), b.shift, false, 0)
		sum, _ := c.add(l, r, 0)
		lr, ge := c.sub(l, r)
		rl, _ := c.sub(r, l)
		magnitude = c.bus("MUX", sum, c.bus("MUX", rl, lr, ge), diff)
		sign = c.mux(ge, b.sign, a.sign)
		sign = c.mux(c.reduce("OR", magnitude), c.binary("AND", a.sign, b.sign), sign)
		sign = c.mux(b.special, sign, b.sign)
		sign = c.mux(a.special, sign, a.sign)
		invalid = c.binary("AND", diff, c.binary("AND", a.special, b.special))
	}
	value := c.roundHalf(magnitude, fraction)
	value = c.bus("MUX", value, constant(15, 0x7c00), special)

	return c.bus("MUX", append(value, sign), constant(16, 0x7e00), c.binary("OR", nan, invalid))
}

// The highest set bit selects the fraction window and biased exponent.
// Below the first normal, keep the fixed subnormal window. Ties go to even.
func (c *circuit) roundHalf(mag word, fraction int) word {
	base := fraction - 24
	bits := extend(mag[base:base+10], 15)
	var guard, sticky wire

	if base > 0 {
		guard = mag[base-1]
		sticky = c.reduce("OR", mag[:base-1])
	}

	low := sticky

	for exp := 1; exp <= 30; exp++ {
		start := base + exp - 1
		active := mag[start+10]
		candidate := append(extend(mag[start:start+10], 10), constant(5, uint64(exp))...)
		bits = c.bus("MUX", bits, candidate, active)

		if start > 0 {
			guard = c.mux(active, guard, mag[start-1])
			sticky = c.mux(active, sticky, low)
			low = c.binary("OR", low, mag[start-1])
		}
	}

	up := c.binary("AND", guard, c.binary("OR", sticky, bits[0]))
	rounded, _ := c.add(bits, constant(15, 0), up)

	return c.bus("MUX", rounded, constant(15, 0x7c00), c.reduce("OR", mag[base+40:]))
}

// Formatting only. The circuit produces the raw 16-bit result.
func displayHalf(raw uint64) string {
	exp, mant := int(raw>>10)&31, int(raw)&1023

	if exp == 31 {
		if mant != 0 {
			return "NaN"
		}

		if raw>>15 != 0 {
			return "-Inf"
		}

		return "+Inf"
	}

	if exp != 0 {
		mant += 1024
	} else {
		exp = 1
	}
	v := math.Ldexp(float64(mant), exp-25)

	if raw>>15 != 0 {
		v = -v
	}

	return fmt.Sprint(v)
}
