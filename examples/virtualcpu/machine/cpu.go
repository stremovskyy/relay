package machine

import (
	"fmt"
	"strings"
)

type instruction struct {
	text, op string
	args     []uint64
}

type core struct {
	code          []instruction
	pc            uint64
	r             [8]uint64
	ram           [256]uint64
	input, output []uint64
	halted        bool
}

func assemble(level int, code [][]string) (core, error) {
	var cpu core

	if level == 13 && len(code) > 0 && code[0][0] == "INPUT" {
		for _, s := range code[0][1:] {
			v, err := number(s, 8)
			if err != nil {
				return cpu, err
			}

			cpu.input = append(cpu.input, v)
		}

		code = code[1:]
	}

	if len(code) == 0 {
		return cpu, fmt.Errorf("missing program")
	}

	formats := map[string]string{"LDI": "ri", "HALT": ""}
	if level != 12 {
		formats["JMP"], formats["JZ"], formats["JNZ"] = "i", "ri", "ri"
	} else {
		formats["VEC"], formats["REDUCE"] = "riiii", "r"
	}

	if level == 13 {
		formats["IN"], formats["OUT"], formats["LD"], formats["ST"] = "r", "r", "ri", "ir"
	}

	for pc, line := range code {
		ins := instruction{text: strings.Join(line, " "), op: line[0]}
		format, ok := formats[ins.op]

		if n := operands(ins.op); n > 0 {
			format, ok = strings.Repeat("r", n+1), true
		}

		if !ok || len(line) != 1+len(format) {
			return cpu, fmt.Errorf("PC %d: invalid instruction %s", pc, ins.text)
		}

		for i, kind := range format {
			s := line[i+1]
			if kind == 'r' {
				if len(s) != 2 || s[0] != 'R' || s[1] < '0' || s[1] > '7' {
					return cpu, fmt.Errorf("PC %d: expected R0–R7, got %s", pc, s)
				}

				ins.args = append(ins.args, uint64(s[1]-'0'))
			} else {
				v, err := number(s, 8)
				if err != nil {
					return cpu, fmt.Errorf("PC %d: %w", pc, err)
				}

				ins.args = append(ins.args, v)
			}
		}

		cpu.code = append(cpu.code, ins)
	}

	return cpu, nil
}

func byteWord(v uint64) word { return constant(8, v) }

func (c *circuit) latch(old uint64, data word) word {
	return c.bus("REG", constant(len(data), old), data, 1)
}

func assembleCores(level int, code [][]string) ([]core, error) {
	var cores []core
	start := 0

	for i, line := range code {
		if level == 11 && len(line) == 1 && line[0] == "---" {
			first, err := assemble(level, code[start:i])
			if err != nil {
				return nil, err
			}

			cores = append(cores, first)
			start = i + 1
		}
	}

	last, err := assemble(level, code[start:])
	if err != nil {
		return nil, err
	}

	cores = append(cores, last)

	if level == 11 && len(cores) != 2 {
		return nil, fmt.Errorf("expected two cores separated by ---")
	}

	if level == 12 {
		cores = []core{last, last, last, last}
	}

	return cores, nil
}

func corePrefix(level, lane int) string {
	switch level {
	case 11:
		return fmt.Sprintf("C%d.", lane)
	case 12:
		return fmt.Sprintf("L%d.", lane)
	default:
		return ""
	}
}

// Fetch and decode are local. Each active core wires its next state into
// the same circuit. No register is updated before the clock barrier.
func (m *machine) cpu(level int, code [][]string) (string, error) {
	cores, err := assembleCores(level, code)
	if err != nil {
		return "", err
	}

	for cycle := 0; cycle < 128; cycle++ {
		c := newCircuit()
		var labels []string
		var commits []func()
		values := map[string]string{}
		var simdPC, reduction word

		for lane := range cores {
			cpu := &cores[lane]

			if cpu.halted {
				continue
			}

			if cpu.pc >= uint64(len(cpu.code)) {
				return "", fmt.Errorf("PC %d outside program, missing HALT?", cpu.pc)
			}

			ins := cpu.code[cpu.pc]
			prefix := corePrefix(level, lane)

			if level != 12 || lane == 0 {
				labels = append(labels, fmt.Sprintf("%s%02d  %s", prefix, cpu.pc, ins.text))
			}

			if ins.op == "HALT" {
				cpu.halted = true
				continue
			}

			args := ins.args
			reg := func(i int) word { return byteWord(cpu.r[args[i]]) }
			var data word
			dst := args[0]
			var jump wire
			var target uint64

			switch ins.op {
			case "LDI":
				data = byteWord(args[1])
			case "VEC":
				data = byteWord(args[1+lane])

			case "REDUCE":
				if lane == 0 {
					a, _ := c.add(reg(0), byteWord(cores[1].r[dst]), 0)
					b, _ := c.add(byteWord(cores[2].r[dst]), byteWord(cores[3].r[dst]), 0)
					reduction, _ = c.add(a, b, 0)
				}

				dst, data = 0, reduction

			case "JMP":
				jump, target = 1, args[0]

			case "JNZ", "JZ":
				jump, target = c.reduce("OR", reg(0)), args[1]

				if ins.op == "JZ" {
					jump = c.not(jump)
				}

			case "IN":
				if len(cpu.input) == 0 {
					return "", fmt.Errorf("PC %d: input exhausted", cpu.pc)
				}

				data = byteWord(cpu.input[0])
				commits = append(commits, func() { cpu.input = cpu.input[1:] })

			case "OUT":
				out := c.latch(0, reg(0))
				commits = append(commits, func() {
					cpu.output = append(cpu.output, c.value(out))
					values["OUT"] = fmt.Sprint(cpu.output)
				})

			case "LD":
				data = byteWord(cpu.ram[args[1]])

			case "ST":
				w := c.latch(cpu.ram[dst], reg(1))
				commits = append(commits, func() {
					cpu.ram[dst] = c.value(w)
					values[fmt.Sprintf("RAM[%d]", dst)] = fmt.Sprint(cpu.ram[dst])
				})

			default:
				b := byteWord(0)

				if len(args) == 3 {
					b = reg(2)
				}

				r := c.alu(ins.op, reg(1), b)
				data = r.data
				commits = append(commits, func() {
					for k, w := range r.flags {
						values[prefix+k] = fmt.Sprint(c.value(w))
					}
				})
			}

			if data != nil {
				w := c.latch(cpu.r[dst], data)
				commits = append(commits, func() { cpu.r[dst] = c.value(w) })
			}

			if level != 12 || lane == 0 {
				next, _ := c.add(byteWord(cpu.pc), byteWord(1), 0)
				simdPC = c.latch(cpu.pc, c.bus("MUX", next, byteWord(target), jump))
			}

			pc := simdPC
			commits = append(commits, func() { cpu.pc = c.value(pc) })
		}

		label := strings.Join(labels, "  |  ")
		halted := len(commits) == 0
		var joined word

		if halted && level == 11 {
			joined, _ = c.add(byteWord(cores[0].r[0]), byteWord(cores[1].r[0]), 0)
		}

		if err := m.clock(c, label); err != nil {
			return "", err
		}

		for _, commit := range commits {
			commit()
		}

		for i, core := range cores {
			prefix := corePrefix(level, i)

			for j, v := range core.r {
				values[fmt.Sprintf("%sR%d", prefix, j)] = fmt.Sprint(v)
			}

			values[prefix+"PC"] = fmt.Sprint(core.pc)
		}

		if err := m.step(label, values); err != nil {
			return "", err
		}

		if halted {
			result := cores[0].r[0]

			if level == 11 {
				result = c.value(joined)
			}

			if level == 13 && len(cores[0].output) > 0 {
				out := cores[0].output
				result = out[len(out)-1]
			}

			return fmt.Sprint(result), nil
		}
	}

	return "", fmt.Errorf("execution stopped after 128 cycles")
}
