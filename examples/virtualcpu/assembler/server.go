package assembler

import (
	"bytes"
	"context"
	"debug/elf"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

//go:embed memory.ld
var layout string

func Serve() error {
	mux := http.NewServeMux()
	slot := make(chan struct{}, 1)
	mux.HandleFunc("POST /assemble", func(w http.ResponseWriter, r *http.Request) {
		source, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16384))
		if err != nil {
			http.Error(w, "assembly source exceeds 16 KiB", http.StatusRequestEntityTooLarge)

			return
		}

		select {
		case slot <- struct{}{}:
			defer func() { <-slot }()
		default:
			http.Error(w, "assembler busy", http.StatusServiceUnavailable)

			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		img, err := build(ctx, source)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(img)
	})
	s := http.Server{Addr: ":8081", Handler: mux, ReadTimeout: 3 * time.Second, WriteTimeout: 10 * time.Second}

	return s.ListenAndServe()
}

// Discard excess diagnostics without blocking the process on a full pipe.
type output struct{ buf bytes.Buffer }

func (w *output) Write(p []byte) (int, error) {
	w.buf.Write(p[:min(len(p), 16384-w.buf.Len())])

	return len(p), nil
}

func tool(ctx context.Context, dir, name string, stdin []byte, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "/usr/bin/riscv-none-elf-"+name, args...)
	cmd.Dir = dir
	cmd.Env = []string{"LC_ALL=C"}
	cmd.Stdin = bytes.NewReader(stdin)
	var out, diagnostics output
	cmd.Stdout = &out
	cmd.Stderr = &diagnostics

	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("assembly timed out")
		}

		return "", fmt.Errorf("%s: %w %s", name, err, strings.TrimSpace(diagnostics.buf.String()))
	}

	return out.buf.String(), nil
}

// Never run the linked program. Only the virtual CPU may interpret its code.
func build(ctx context.Context, source []byte) (Image, error) {
	dir, err := os.MkdirTemp("", "rv32-")
	if err != nil {
		return Image{}, err
	}

	defer os.RemoveAll(dir)

	if err := os.WriteFile(filepath.Join(dir, "memory.ld"), []byte(layout), 0600); err != nil {
		return Image{}, err
	}

	if _, err = tool(ctx, dir, "as", append(source, '\n'), "-march=rv32im", "-mabi=ilp32", "-mno-relax", "-o", "program.o", "-"); err != nil {
		return Image{}, err
	}

	if _, err = tool(ctx, dir, "ld", nil, "-m", "elf32lriscv", "--no-relax",
		"--orphan-handling=error", "-T", "memory.ld", "-o", "program.elf", "program.o"); err != nil {
		return Image{}, err
	}

	f, err := elf.Open(filepath.Join(dir, "program.elf"))
	if err != nil {
		return Image{}, err
	}

	defer f.Close()

	text := f.Section(".text")

	if text == nil || text.Addr != 0 || text.Size == 0 || text.Size > 512 || text.Size%4 != 0 || f.Entry%4 != 0 ||
		f.Entry >= text.Size {
		return Image{}, fmt.Errorf("expected 1–128 aligned RV32 instructions and a valid entry point")
	}

	img := Image{Code: make([]uint32, text.Size/4), Entry: uint32(f.Entry), Listing: map[uint32]string{}}

	if err = binary.Read(text.Open(), binary.LittleEndian, img.Code); err != nil {
		return Image{}, err
	}

	if data := f.Section(".data"); data != nil && data.Size != 0 && data.Type != elf.SHT_NOBITS {
		if data.Addr != 512 || data.Size > 512 {
			return Image{}, fmt.Errorf("invalid data section")
		}

		img.Data, err = data.Data()
		if err != nil {
			return Image{}, err
		}
	}

	dump, err := tool(ctx, dir, "objdump", nil, "-d", "--no-show-raw-insn", "-M", "no-aliases", "program.elf")
	if err != nil {
		return Image{}, err
	}

	for _, line := range strings.Split(dump, "\n") {
		address, asm, ok := strings.Cut(strings.TrimSpace(line), ":")

		if !ok {
			continue
		}

		pc, err := strconv.ParseUint(address, 16, 32)
		if err != nil {
			continue
		}

		if pc%4 != 0 || strings.HasPrefix(strings.TrimSpace(asm), "c.") {
			return Image{}, fmt.Errorf("compressed instructions are unsupported at PC %d", pc)
		}

		img.Listing[uint32(pc)] = strings.Join(strings.Fields(asm), " ")
	}

	return img, nil
}
