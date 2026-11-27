// Package assembler connects the controller to the isolated GNU toolchain.
// Only code words, initial data and display text cross this boundary.
package assembler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type Image struct {
	Code    []uint32
	Entry   uint32
	Data    []byte
	Listing map[uint32]string
}

func Assemble(ctx context.Context, source string) (Image, error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		"http://assembler:8081/assemble",
		strings.NewReader(source),
	)
	if err != nil {
		return Image{}, err
	}

	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return Image{}, fmt.Errorf("assembler unavailable: %w", err)
	}

	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(response.Body, 4096))

		return Image{}, fmt.Errorf("assembly failed: %s", strings.TrimSpace(string(msg)))
	}

	var img Image

	if err := json.NewDecoder(io.LimitReader(response.Body, 65536)).Decode(&img); err != nil {
		return Image{}, err
	}

	if len(img.Code) > 128 || img.Entry%4 != 0 || int(img.Entry/4) >= len(img.Code) || len(img.Data) > 512 {
		return Image{}, fmt.Errorf("invalid RV32 program image")
	}

	return img, nil
}
