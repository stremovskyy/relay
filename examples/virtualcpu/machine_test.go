package main

import (
	"context"
	"math/bits"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// Test oracle for wiring. Only tests bypass transport. check.py sends the
// same programs to separate processes using Redis and inspects the journals.
func evaluate(_ context.Context, kind, key string, in []pins) ([]signal, string, bool, error) {
	out := make([]signal, len(in))

	for i, p := range in {
		out[i] = signal{gates[kind](p), kind}
	}

	return out, key, false, nil
}

func run(t *testing.T, level int, source string) (event, []event) {
	t.Helper()
	var last event
	var trace []event
	seen := map[string]bool{}
	count := 0
	m := machine{ctx: t.Context(), send: evaluate, emit: func(e event) error {
		last = e

		if e.Type == "step" {
			trace = append(trace, e)
		}

		for _, b := range e.Batches {
			if seen[b.Run] {
				t.Fatalf("reused run key %s", b.Run)
			}

			seen[b.Run] = true

			for _, n := range b.Workers {
				if n > 256 {
					t.Fatal("fanout exceeded")
				}

				count += n
			}
		}

		if count != e.Count {
			t.Fatalf("%d != %d", count, e.Count)
		}

		return nil
	}}

	if err := m.execute(level, source); err != nil {
		t.Fatal(err)
	}

	if last.Type != "done" {
		t.Fatal("missing completion")
	}

	return last, trace
}

func TestPrograms(t *testing.T) {
	for i, l := range levels {
		t.Run(l.Name, func(t *testing.T) {
			source := l.Program

			if i+1 == 10 {
				// The Docker check exercises GNU as. Local tests use raw words.
				hex, err := os.ReadFile("programs/squares.hex")
				if err != nil {
					t.Fatal(err)
				}

				source = string(hex)
			}

			end, trace := run(t, i+1, source)
			want := []string{"0", "1", "169", "0", "169", "13", "169", "169", "169", "169", "169", "169", "169"}[i]

			if l.Preview.Expected != want || l.Preview.Gates != end.Count || l.Preview.Goal == "" {
				t.Fatalf("invalid preview %#v for %s across %d gates", l.Preview, want, end.Count)
			}

			if end.Result != want {
				t.Fatalf("got %s want %s", end.Result, want)
			}

			t.Logf("%s across %d gates", end.Result, end.Count)

			if (i == 0 || i == 1 || i == 3) && trace[0].Values["Carry"] != "1" {
				t.Fatal("lost carry")
			}

			if i == 8 && (end.Count < 2000 || trace[2].Values["R3"] != "25" || trace[3].Values["R4"] != "144") {
				t.Fatal(trace)
			}

			if i == 12 && (trace[2].Values["RAM[42]"] != "25" || trace[7].Values["OUT"] != "[169]") {
				t.Fatal(trace)
			}
		})
	}
}

func settle(c *circuit) {
	for _, layer := range c.layers {
		for kind, ids := range layer {
			for _, id := range ids {
				g := &c.cells[id]
				g.bit = gates[kind](pins{c.cells[g.a].bit, c.cells[g.b].bit, c.cells[g.sel].bit})
			}
		}
	}
}

func TestWiring(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 12))

	for i := range 128 {
		x, y := rng.Uint64(), rng.Uint64()
		c := newCircuit()
		sum, carry := c.add(constant(64, x), constant(64, y), wire(i%2))
		want, high := bits.Add64(x, y, uint64(i%2))
		a, b := uint64(i*2), y%256

		if i < 2 {
			a, b = 255, uint64(i)
		}

		p := c.multiply(byteWord(a), byteWord(b), 16)
		q, r, z := c.divide(byteWord(a), byteWord(b))
		settle(c)

		if c.value(sum) != want || c.value(word{carry}) != high {
			t.Fatalf("prefix %d + %d", x, y)
		}

		if c.value(p) != a*b {
			t.Fatalf("%d * %d", a, b)
		}

		if b == 0 {
			if c.value(q) != 255 || c.value(r) != a || c.value(word{z}) != 1 {
				t.Fatal("zero divisor")
			}
		} else if c.value(q) != a/b || c.value(r) != a%b || c.value(word{z}) != 0 {
			t.Fatalf("%d / %d", a, b)
		}
	}
}

func TestHalfFloat(t *testing.T) {
	for _, tc := range []struct {
		op         string
		a, b, want uint64
	}{
		{"ADD", 0x3c00, 0xbc00, 0},
		{"ADD", 0x8000, 0x8000, 0x8000},
		{"ADD", 1, 1, 2},
		{"ADD", 0x03ff, 1, 0x0400},
		{"ADD", 0x3c00, 0x1000, 0x3c00},
		{"ADD", 0x3c01, 0x1000, 0x3c02},
		{"ADD", 0x7bff, 0x7bff, 0x7c00},
		{"ADD", 0x7c00, 0xfc00, 0x7e00},
		{"ADD", 0xff01, 1, 0x7e00},
		{"MUL", 1, 0x3800, 0},
		{"MUL", 3, 0x3800, 2},
		{"MUL", 0x3e00, 0xc000, 0xc200},
		{"MUL", 0x7c00, 0, 0x7e00},
		{"MUL", 0x8000, 0x4000, 0x8000},
		{"MUL", 0x7bff, 0x4000, 0x7c00},
	} {
		c := newCircuit()
		w := c.floating(tc.op, constant(16, tc.a), constant(16, tc.b))
		settle(c)

		if v := c.value(w); v != tc.want {
			t.Errorf("%s %04x %04x: %04x want %04x", tc.op, tc.a, tc.b, v, tc.want)
		}
	}
}

func TestCustomPrograms(t *testing.T) {
	for _, tc := range []struct {
		level         int
		program, want string
	}{
		{9, "LDI R1 3\nLDI R2 1\nADD R0 R0 R1\nSUB R1 R1 R2\nJNZ R1 2\nHALT", "6"},
		{9, "LDI R1 3\nLDI R2 4\nMUL R1 R1 R1\nMUL R2 R2 R2\nADD R0 R1 R2\nHALT", "25"},
		{10, "00100013\nfff00093\n00102023\n00002503\n00100073", "4294967295"},
		{10, "fff00093\n001000a3\n00104503\n00000073", "255"},
		{10, "fff00093\n00101123\n00201503\n00100073", "4294967295"},
		{10, "fff00093\n00101123\n00205503\n00100073", "65535"},
		{10, "fff00093\n00100023\n00000503\n00100073", "4294967295"},
		{10, "008000ef\n00100073\n00b00513\n00008067", "11"},
		{10, "fff00093\n00102513\n0ff0000f\n00100073", "1"},
		{10, "00100093\n00008463\n00009463\n00300513\n00100073", "0"},
		{11, "HALT\n---\nLDI R0 42\nHALT", "42"},
		{12, "VEC R3 1 2 3 4\nSHL R3 R3\nREDUCE R3\nHALT", "20"},
		{13, "INPUT 17 18\nIN R0\nST 255 R0\nIN R0\nLD R2 255\nOUT R2\nHALT", "17"},
		{7, "NOT 0", "255"},
		{7, "MOD 19 10", "9"},
		{7, "SUB 1 2", "255"},
	} {
		end, _ := run(t, tc.level, tc.program)

		if end.Result != tc.want {
			t.Errorf("%s: %s want %s", tc.program, end.Result, tc.want)
		}
	}
}

func TestInvalidPrograms(t *testing.T) {
	for _, tc := range []struct {
		level   int
		program string
	}{
		{1, "2 0"},
		{3, "25 256"},
		{4, "18446744073709551616 0"},
		{7, "WRONG 2 3"},
		{8, "AND 5 2"},
		{9, "#"},
		{9, "LDI R8 7"},
		{9, "LDI R1 256"},
		{9, "JMP 5"},
		{9, "JMP 0"},
		{10, "ffffffff"},
		{10, "00102003"},
		{10, "40002503"},
		{10, "fff"},
		{11, "HALT"},
		{12, "JZ R2 1"},
		{13, "IN R2\nHALT"},
	} {
		m := machine{ctx: t.Context(), send: evaluate, emit: func(event) error { return nil }}

		if m.execute(tc.level, tc.program) == nil {
			t.Errorf("accepted %q", tc.program)
		}
	}
}

func TestHTTP(t *testing.T) {
	handler := routes(nil, evaluate, nil)

	for _, tc := range []struct {
		body, origin string
		want         int
	}{
		{`{"Level":1,"Program":"1 1"}`, "", 200},
		{`{"Level":1,"Program":"1 1"}`, "http://example.org", 403},
		{`{}{}`, "", 400},
		{strings.Repeat(" ", 16385), "", 400},
	} {
		r := httptest.NewRequest(http.MethodPost, "http://localhost/api/run", strings.NewReader(tc.body))

		if tc.origin != "" {
			r.Header.Set("Origin", tc.origin)
		}

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)

		if w.Code != tc.want || tc.want == 200 && !strings.Contains(w.Body.String(), `"Count":2`) {
			t.Errorf("%d %s", w.Code, w.Body.String())
		}
	}
}

func TestRV32M(t *testing.T) {
	for _, pair := range [][2]uint32{
		{0, 0},
		{0x80000000, 0xffffffff},
		{0xffffffff, 0},
		{17, 5},
		{0xffffffef, 5},
		{0xffffffef, 0xfffffffb},
		{0x12345678, 0x98765432},
	} {
		x, y := pair[0], pair[1]
		sx, sy := int64(int32(x)), int64(int32(y))
		want := [8]uint32{
			x * y, uint32(sx * sy >> 32), uint32(sx * int64(y) >> 32), uint32(uint64(x) * uint64(y) >> 32),
			0xffffffff, 0xffffffff, x, x,
		}

		if y != 0 {
			want[4], want[5] = uint32(sx/sy), x/y
			want[6], want[7] = uint32(sx%sy), x%y
		}

		for op, expected := range want {
			c := newCircuit()
			out := c.rvALU(rvWord(x), rvWord(y), uint32(op), 1, false)
			settle(c)

			if v := c.value(out); v != uint64(expected) {
				t.Fatalf("RV32M funct3 %d, inputs %08x %08x: got %08x want %08x", op, x, y, v, expected)
			}
		}
	}
}
