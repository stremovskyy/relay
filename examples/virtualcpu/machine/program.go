package machine

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"
	"strings"
)

type lesson struct {
	Name, Hint, Program string
	Preview             preview
}

// Reference values for unedited programs only. The execution path never
// consumes them. The distributed check verifies the estimates against Relay.
type preview struct {
	Goal, Expected   string
	Gates, Workflows int
}

//go:embed programs/squares.asm
var squares string

//go:embed programs/squares.s
var rvSquares string

//go:embed programs/dual.asm
var dual string

//go:embed programs/vector.asm
var vector string

//go:embed programs/computer.asm
var computer string

var Levels = []lesson{
	{
		"Half adder", "Enter two bits. Change the second 1 to 0 to swap sum and carry.", "1 1",
		preview{"Add 1 + 1. XOR returns 0 and AND carries 1.", "0", 2, 2},
	},
	{
		"Full adder", "Enter A, B and carry-in as three bits. Try 1 0 1 and inspect the carry.", "1 1 1",
		preview{"Add 1 + 1 with a carry-in of 1. The sum and carry are both 1.", "1", 5, 5},
	},
	{
		"8-bit adder", "Enter two bytes from 0 to 255. Try 255 1 to see the carry leave bit 7.", "25 144",
		preview{"Add 25 + 144 through eight full adders. The carry stays 0.", "169", 40, 26},
	},
	{
		"64-bit adder",
		"Enter two unsigned 64-bit integers. Compare the number of bits per workflow with level 3.",
		"18446744073709551615 1",
		preview{"Add 1 to the largest 64-bit value. The sum wraps to 0 with carry 1.", "0", 1092, 35},
	},
	{
		"Multiplier", "Enter two bytes. Inspect AND to see how Relay forms the partial products.", "13 13",
		preview{"Multiply 13 × 13 and read the 16-bit product.", "169", 1500, 95},
	},
	{
		"Divider", "Enter a dividend and divisor from 0 to 255. Try 170 13 to leave a remainder of 1.", "169 13",
		preview{"Divide 169 by 13. Check for a quotient of 13 and no remainder.", "13", 896, 178},
	},
	{
		"ALU",
		"Use ADD, SUB, MUL, DIV, MOD, AND, OR, XOR, NAND, NOR or XNOR with two bytes. NOT, SHL and SHR take one.",
		"ADD 25 144",
		preview{"Add 25 + 144. The high bit sets the N flag. Check it in the trace.", "169", 79, 24},
	},
	{
		"Floating point unit",
		"Use ADD or MUL with two binary16 hex values. 0x4a80 encodes 13. Try ADD for a result of 26.",
		"MUL 0x4a80 0x4a80",
		preview{"Multiply 13 × 13 in half precision. The result bits should read 0x5948.", "169", 4767, 303},
	},
	{
		"8-bit CPU",
		"LDI loads a byte. MUL squares each input. ADD writes R0, which HALT returns. Try 3 and 4 for a result of 25.",
		strings.TrimSpace(squares),
		preview{"Compute 5² + 12². Watch R3 reach 25, R4 reach 144 and R0 reach 169.", "169", 3567, 334},
	},
	{
		"RISC-V CPU",
		"Edit GNU RV32IM assembly or load a .s or .hex file. End with EBREAK or ECALL to return a0 (x10).",
		strings.TrimSpace(rvSquares),
		preview{"Compute 5² + 12² on RISC-V. Compare the work with the 8-bit CPU.", "169", 35992, 714},
	},
	{
		"Multicore CPU",
		"Separate two programs with ---. Each core has its own registers and PC. The final adder sums both R0 values.",
		strings.TrimSpace(dual),
		preview{"Square 5 and 12 on separate cores. Look for 25 in C0.R0 and 144 in C1.R0.", "169", 3464, 166},
	},
	{
		"GPU",
		"VEC loads four bytes. Each lane runs the same instructions. REDUCE sums the four values into R0.",
		strings.TrimSpace(vector),
		preview{"Compute 1² + 2² + 8² + 10². Inspect MUL to see all four products.", "169", 6608, 201},
	},
	{
		"Virtual computer",
		"INPUT supplies bytes. IN reads one, ST stores a byte and LD retrieves it. The last OUT sets the result.",
		strings.TrimSpace(computer),
		preview{"Compute 5² + 12² using RAM. Select ST to find 25 in RAM[42], then OUT to see 169.", "169", 3843, 418},
	},
}

func lines(source string) [][]string {
	var code [][]string

	for _, line := range strings.Split(source, "\n") {
		line, _, _ = strings.Cut(line, "#")
		fields := strings.Fields(strings.ToUpper(strings.ReplaceAll(line, ",", " ")))

		if len(fields) > 0 {
			code = append(code, fields)
		}
	}

	return code
}

func number(s string, width int) (uint64, error) {
	base := 10

	if strings.HasPrefix(s, "0X") {
		s = s[2:]
		base = 16
	}

	n, err := strconv.ParseUint(s, base, width)
	if err != nil {
		return 0, fmt.Errorf("expected unsigned %d-bit value, got %q", width, s)
	}

	return n, nil
}

func operands(op string) int {
	switch op {
	case "ADD", "SUB", "MUL", "DIV", "MOD", "AND", "OR", "XOR", "XNOR", "NAND", "NOR":
		return 2
	case "SHL", "SHR", "NOT":
		return 1
	}

	return 0
}

// Run executes one program and returns the number of gates reached, even on failure.
func Run(
	ctx context.Context,
	key string,
	level int,
	program string,
	send Dispatch,
	emit func(Event) error,
) (int, error) {
	m := machine{ctx: ctx, key: key, send: send, emit: emit}
	err := m.execute(level, program)

	return m.count, err
}

func (m *machine) execute(level int, source string) error {
	code := lines(source)

	if level < 1 || level > len(Levels) || len(code) == 0 || len(code) > 128 {
		return fmt.Errorf("choose level 1–13 and supply 1–128 lines")
	}

	var result string
	var err error

	switch level {
	case 9, 11, 12, 13:
		result, err = m.cpu(level, code)
	case 10:
		result, err = m.riscv(source, code)

	default:
		if len(code) != 1 {
			return fmt.Errorf("expected a single line")
		}

		result, err = m.lab(level, code[0])
	}

	if err != nil {
		return err
	}

	return m.emit(Event{Type: "done", Result: result, Count: m.count})
}

func (m *machine) step(label string, values map[string]string) error {
	return m.emit(Event{Type: "step", Instruction: label, Values: values, Count: m.count})
}

func (m *machine) lab(level int, args []string) (string, error) {
	label := strings.Join(args, " ")
	width := []int{0, 1, 1, 8, 64, 8, 8, 8, 16}[level]
	n := 2
	op := ""

	switch level {
	case 2:
		n = 3

	case 7, 8:
		op, args = args[0], args[1:]
		n = operands(op)

		if n == 0 || level == 8 && op != "ADD" && op != "MUL" {
			return "", fmt.Errorf("invalid operation %q", op)
		}
	}

	if len(args) != n {
		return "", fmt.Errorf("expected %d inputs", n)
	}

	var inputs [3]uint64

	for i, arg := range args {
		v, err := number(arg, width)
		if err != nil {
			return "", err
		}

		inputs[i] = v
	}

	c := newCircuit()
	a, b := constant(width, inputs[0]), constant(width, inputs[1])
	var out word
	var carry wire
	extra := map[string]word{}

	switch level {
	case 1, 2:
		var sum wire
		if level == 1 {
			sum, carry = c.half(a[0], b[0])
		} else {
			sum, carry = c.full(a[0], b[0], wire(inputs[2]))
		}
		out = word{sum}

	case 3:
		out, carry = c.ripple(a, b)
	case 4:
		out, carry = c.add(a, b, 0)
	case 5:
		out = c.multiply(a, b, 16)

	case 6:
		var remainder word
		var zero wire
		out, remainder, zero = c.divide(a, b)
		extra["Remainder"], extra["DIV0"] = remainder, word{zero}

	case 7:
		r := c.alu(op, a, b)
		out, extra = r.data, r.flags

	case 8:
		out = c.floating(op, a, b)
	}

	if level <= 4 {
		extra["Carry"] = word{carry}
	}

	if err := m.clock(c, label); err != nil {
		return "", err
	}

	v := c.value(out)
	result := fmt.Sprint(v)
	values := map[string]string{"Result": result}

	for name, w := range extra {
		values[name] = fmt.Sprint(c.value(w))
	}

	if level == 8 {
		values["Bits"] = fmt.Sprintf("0x%04x", v)
		result = displayHalf(v)
		values["Result"] = result
	}

	return result, m.step(label, values)
}
