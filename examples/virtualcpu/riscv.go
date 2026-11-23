package main

import (
	"fmt"
	"strconv"
	"strings"
)

func rvWord(n uint32) word { return constant(32, uint64(n)) }

func (c *circuit) less(a, b word, signed bool) wire {
	_, ge := c.sub(a, b)
	lt := c.not(ge)
	if signed {
		lt = c.mux(c.binary("XOR", a[31], b[31]), lt, a[31])
	}
	return lt
}

func (c *circuit) rvALU(a, b word, f3, f7 uint32, immediate bool) word {
	if immediate && f3 != 1 && f3 != 5 {
		f7 = 0
	}
	switch {
	case f7 == 1 && f3 == 0 && !immediate:
		return c.multiply(a, b, 32)
	case f7 == 32 && f3 == 0 && !immediate:
		diff, _ := c.sub(a, b)
		return diff
	case f7 == 32 && f3 == 5:
		return c.barrel(a, b[:5], true, a[31])
	case f7 != 0:
		return nil
	}
	switch f3 {
	case 0:
		sum, _ := c.add(a, b, 0)
		return sum
	case 1:
		return c.barrel(a, b[:5], false, 0)
	case 2, 3:
		return extend(word{c.less(a, b, f3 == 2)}, 32)
	case 4:
		return c.bus("XOR", a, b, 0)
	case 5:
		return c.barrel(a, b[:5], true, 0)
	case 6:
		return c.bus("OR", a, b, 0)
	default:
		return c.bus("AND", a, b, 0)
	}
}

// RV32 integer machine words, separate instruction ROM and 1 KiB data RAM.
// Decode just rewires immediate fields. ALU, branch, address calculation
// and write-back all use the same workers as the byte machine.
func (m *machine) riscv(code [][]string) (string, error) {
	rom := make([]uint32, len(code))
	for i, line := range code {
		s := strings.TrimPrefix(line[0], "0X")
		u, err := strconv.ParseUint(s, 16, 32)
		if err != nil || len(line) != 1 || len(s) != 8 {
			return "", fmt.Errorf("expected 8 hex digits at PC %d", 4*i)
		}
		rom[i] = uint32(u)
	}
	var pc uint32
	var regs [32]uint32
	var ram [1024]byte
	for cycle := 0; cycle < 128; cycle++ {
		if pc%4 != 0 || pc/4 >= uint32(len(rom)) {
			return "", fmt.Errorf("invalid instruction address %d", pc)
		}
		ins := rom[pc/4]
		label := fmt.Sprintf("%04x  %08x", pc, ins)
		if ins == 0x00100073 || ins == 0x00000073 {
			trap := "EBREAK"
			if ins == 0x73 {
				trap = "ECALL"
			}
			result := fmt.Sprint(regs[10])
			return result, m.step(label+"  "+trap, map[string]string{"x10": result})
		}
		c := newCircuit()
		op, rd, f3, f7 := ins&127, (ins>>7)&31, (ins>>12)&7, ins>>25
		a, b := rvWord(regs[(ins>>15)&31]), rvWord(regs[(ins>>20)&31])
		imm := uint32(int32(ins) >> 20)
		next, _ := c.add(rvWord(pc), rvWord(4), 0)
		var data, address word
		invalid := fmt.Errorf("unsupported instruction at %s", label)
		switch op {
		case 0x13, 0x33:
			if op == 0x13 {
				b = rvWord(imm)
			}
			data = c.rvALU(a, b, f3, f7, op == 0x13)
			if data == nil {
				return "", invalid
			}
		case 0x37:
			data = rvWord(ins & 0xfffff000)
		case 0x17:
			data, _ = c.add(rvWord(pc), rvWord(ins&0xfffff000), 0)
		case 0x6f:
			data = next
			offset := uint32(int32(ins)>>31)<<20 | ins&0xff000 | (ins>>9)&0x800 | (ins>>20)&0x7fe
			next, _ = c.add(rvWord(pc), rvWord(offset), 0)
		case 0x67:
			if f3 != 0 {
				return "", invalid
			}
			data = next
			next, _ = c.add(a, rvWord(imm), 0)
			next[0] = 0
		case 0x63:
			var take wire
			switch f3 {
			case 0, 1:
				take = c.reduce("AND", c.bus("XNOR", a, b, 0))
			case 4, 5, 6, 7:
				take = c.less(a, b, f3 < 6)
			default:
				return "", invalid
			}
			if f3%2 != 0 {
				take = c.not(take)
			}
			offset := uint32(int32(ins)>>31)<<12 | (ins<<4)&0x800 | (ins>>20)&0x7e0 | (ins>>7)&0x1e
			target, _ := c.add(rvWord(pc), rvWord(offset), 0)
			next = c.bus("MUX", next, target, take)
		case 0x0f:
			// FENCE is already satisfied by the sequential clock barrier.
			if f3 != 0 {
				return "", invalid
			}
		case 0x03, 0x23:
			if f3 > 2 && !(op == 0x03 && (f3 == 4 || f3 == 5)) {
				return "", invalid
			}
			if op == 0x23 {
				imm = imm&^31 | rd
			}
			address, _ = c.add(a, rvWord(imm), 0)
		default:
			return "", invalid
		}
		next = c.latch(uint64(pc), next)
		values := map[string]string{}
		var store word
		var dest []byte
		var addr uint64
		if address != nil {
			if err := m.clock(c, label+"  address"); err != nil {
				return "", err
			}
			addr = c.value(address)
			size := uint64(1) << (f3 & 3)
			if addr%size != 0 || addr+size > uint64(len(ram)) {
				return "", fmt.Errorf("invalid %d-byte access at %d", size, addr)
			}
			next = rvWord(uint32(c.value(next)))
			c = newCircuit()

			// Wire consecutive bytes to the low end of the register.
			dest = ram[addr : addr+size]
			var memory word
			for _, v := range dest {
				memory = append(memory, byteWord(uint64(v))...)
			}
			if op == 0x23 {
				store = c.bus("REG", memory, b[:len(memory)], 1)
			} else {
				data = extend(memory, 32)
				if f3 < 2 {
					for i := len(memory); i < 32; i++ {
						data[i] = memory[len(memory)-1]
					}
				}
			}
		}
		if data != nil {
			enable := wire(1)
			if rd == 0 {
				enable = 0
			}
			data = c.bus("REG", rvWord(regs[rd]), data, enable)
		}
		if err := m.clock(c, label); err != nil {
			return "", err
		}
		pc = uint32(c.value(next))
		if data != nil {
			regs[rd] = uint32(c.value(data))
		}
		if store != nil {
			for i := range dest {
				dest[i] = byte(c.value(store[i*8 : i*8+8]))
			}
			values[fmt.Sprintf("RAM[%d]", addr)] = fmt.Sprint(c.value(store))
		}
		values["PC"] = fmt.Sprint(pc)
		for i, v := range regs {
			if v != 0 || i == int(rd) {
				values[fmt.Sprintf("x%d", i)] = fmt.Sprint(v)
			}
		}
		if err := m.step(label, values); err != nil {
			return "", err
		}
	}
	return "", fmt.Errorf("execution stopped after 128 cycles")
}
