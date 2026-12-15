package machine

func (c *circuit) half(a, b wire) (wire, wire) {
	return c.binary("XOR", a, b), c.binary("AND", a, b)
}

func (c *circuit) full(a, b, in wire) (wire, wire) {
	p, g := c.half(a, b)
	sum, carry := c.half(p, in)

	return sum, c.binary("OR", g, carry)
}

func (c *circuit) ripple(a, b word) (word, wire) {
	sum := make(word, len(a))
	var carry wire

	for i := range a {
		sum[i], carry = c.full(a[i], b[i], carry)
	}

	return sum, carry
}

// Parallel prefix addition. Each round doubles the span of carries that
// a bit knows about. All the gates in a round can share a Relay batch.
func (c *circuit) add(a, b word, in wire) (word, wire) {
	p, g := make(word, len(a)), make(word, len(a))

	for i := range a {
		p[i], g[i] = c.half(a[i], b[i])
	}

	sum := append(word(nil), p...)

	if in != 0 {
		g[0] = c.binary("OR", g[0], c.binary("AND", p[0], in))
	}

	for span := 1; span < len(a); span *= 2 {
		for i := len(a) - 1; i >= span; i-- {
			g[i] = c.binary("OR", g[i], c.binary("AND", p[i], g[i-span]))

			if i >= 2*span {
				p[i] = c.binary("AND", p[i], p[i-span])
			}
		}
	}

	sum[0] = c.binary("XOR", sum[0], in)

	for i := 1; i < len(a); i++ {
		sum[i] = c.binary("XOR", sum[i], g[i-1])
	}

	return sum, g[len(a)-1]
}

func (c *circuit) sub(a, b word) (word, wire) {
	return c.add(a, c.bus("NOT", b, b, 0), 1) // carry means no borrow
}

func extend(w word, width int) word {
	out := make(word, width)
	copy(out, w)

	return out
}

// Shift-and-add multiplication. Reduce partial products in a balanced tree.
func (c *circuit) multiply(a, b word, width int) word {
	rows := make([]word, len(b))
	x := extend(a, width)

	for i, bit := range b {
		if i > 0 {
			x = c.shift(x, 0)
		}

		rows[i] = make(word, width)

		for j := range x {
			rows[i][j] = c.binary("AND", x[j], bit)
		}
	}

	for len(rows) > 1 {
		var next []word

		for len(rows) > 1 {
			sum, _ := c.add(rows[0], rows[1], 0)
			next = append(next, sum)
			rows = rows[2:]
		}

		rows = append(next, rows...)
	}

	return rows[0]
}

// Restoring division. Zero divisor yields an all-ones quotient and the
// dividend as remainder, and raises the divide-by-zero flag.
func (c *circuit) divide(a, b word) (word, word, wire) {
	q, r := make(word, len(a)), make(word, len(a)+1)
	d := extend(b, len(r))

	for i := len(a) - 1; i >= 0; i-- {
		r = c.shift(r, 0)
		r[0] = a[i]
		diff, ok := c.sub(r, d)
		q[i] = ok
		r = c.bus("MUX", r, diff, ok)
	}

	return q, r[:len(a)], c.not(c.reduce("OR", b))
}

// Each bit of amount controls one stage of a barrel shifter.
func (c *circuit) barrel(a, amount word, right bool, fill wire) word {
	for stage, enable := range amount {
		next := make(word, len(a))

		for i := range a {
			j := i - (1 << stage)

			if right {
				j = i + (1 << stage)
			}

			next[i] = fill

			if j >= 0 && j < len(a) {
				next[i] = a[j]
			}
		}

		a = c.bus("MUX", a, next, enable)
	}

	return a
}

type aluResult struct {
	data  word
	flags map[string]word
}

func (c *circuit) alu(op string, a, b word) aluResult {
	var result word
	var carry, overflow, divZero wire

	switch op {
	case "ADD", "SUB":
		same := c.binary("XNOR", a[7], b[7])
		if op == "ADD" {
			result, carry = c.add(a, b, 0)
		} else {
			result, carry = c.sub(a, b)
			same = c.not(same)
		}
		changed := c.binary("XOR", a[7], result[7])
		overflow = c.not(c.binary("NAND", same, changed))

	case "MUL":
		product := c.multiply(a, b, 16)
		result = product[:8]
		carry = c.reduce("OR", product[8:])

	case "DIV", "MOD":
		var rem word
		result, rem, divZero = c.divide(a, b)

		if op == "MOD" {
			result = rem
		}

	case "SHL":
		result, carry = c.shift(a, 0), a[7]
	case "SHR":
		result, carry = c.shift(a, 1), a[0]
	default:
		result = c.bus(op, a, b, 0)
	}

	zero := c.binary("NOR", c.reduce("OR", result[:4]), c.reduce("OR", result[4:]))

	return aluResult{
		result,
		map[string]word{"C": {carry}, "Z": {zero}, "N": {result[7]}, "V": {overflow}, "DIV0": {divZero}},
	}
}
