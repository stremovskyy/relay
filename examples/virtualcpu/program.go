package main

import (
	_ "embed"
	"fmt"
	"strconv"
	"strings"
)

type lesson struct{ Name, Hint, Program string }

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

var levels = []lesson{
	{"Half adder", "Enter two bits. XOR gives the sum and AND gives the carry.", "1 1"},
	{"Full adder", "Enter A, B and carry-in. Two half adders feed an OR gate.", "1 1 1"},
	{"8-bit adder", "Eight full adders pass the carry from bit 0 to bit 7.", "25 144"},
	{"64-bit adder", "Parallel prefix adder. Try 18446744073709551615 + 1.", "18446744073709551615 1"},
	{"Multiplier", "Two unsigned bytes produce a 16-bit product.", "13 13"},
	{"Divider", "Eight rounds of restoring division produce quotient and remainder.", "169 13"},
	{"ALU", "ADD SUB MUL DIV MOD AND OR XOR NAND NOR XNOR take two bytes. NOT SHL SHR take one.", "ADD 25 144"},
	{"Floating point unit", "ADD or MUL on two binary16 hex patterns. 0x4a80 is 13. Round to nearest, ties to even.", "MUL 0x4a80 0x4a80"},
	{"8-bit CPU", "Eight byte registers. Load two numbers, square each and add. HALT returns R0.", strings.TrimSpace(squares)},
	{"RISC-V CPU", "GNU RISC-V assembly (RV32IM) or hex. Use EBREAK or ECALL to return a0.", strings.TrimSpace(rvSquares)},
	{"Multicore CPU", "Separate two independent programs with ---. The final adder joins both R0 values.", strings.TrimSpace(dual)},
	{"GPU", "Four SIMD lanes share one instruction stream. VEC loads four bytes. REDUCE sums a vector into R0.", strings.TrimSpace(vector)},
	{"Virtual computer", "INPUT supplies bytes. IN reads one, ST and LD access RAM, OUT writes the result.", strings.TrimSpace(computer)},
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

func (m *machine) execute(level int, source string) error {
	code := lines(source)
	if level < 1 || level > len(levels) || len(code) == 0 || len(code) > 128 {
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
	return m.emit(event{Type: "done", Result: result, Count: m.count})
}

func (m *machine) step(label string, values map[string]string) error {
	return m.emit(event{Type: "step", Instruction: label, Values: values, Count: m.count})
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
