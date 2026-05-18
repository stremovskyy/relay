package relay

import (
	"bytes"
	"compress/zlib"
	"encoding/json"
	"errors"
	"io"
)

// Small records stay plain JSON. A binary tag distinguishes compressed
// records from JSON objects without relying on compressor internals.
const (
	compressAt      = 4 << 10
	zlibState  byte = 1
)

func (n *Node) encodeState(s *runState) ([]byte, error) {
	// The transaction is finished with s. Discard only projections
	// recoverable from local tasks, never reports or queued messages.
	if c := s.Control; c != nil {
		s.Snapshot.Steps = nil

		for id, o := range c.Global {
			if t := s.Tasks[id]; t != nil && (len(t.Children) > 0 || t.Pages != nil) {
				o.Items = nil
				o.Children = nil
				c.Global[id] = o
			}
		}
	}

	if s.InputPage != 0 {
		s.Input = nil
	}

	raw, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}

	if len(raw) > n.cfg.MaxStateBytes {
		return nil, errors.New("relay: state limit exceeded; split the workflow")
	}

	return packState(raw), nil
}

// A fast deflate writer owns about a megabyte of scratch space. Keep a
// small process-wide reserve across garbage collections. A busy worker
// never waits for another writer and excess writers are released.
var stateWriters = make(chan *zlib.Writer, 4)

func packState(raw []byte) []byte {
	if len(raw) < compressAt {
		return raw
	}

	var buf bytes.Buffer
	buf.WriteByte(zlibState)
	var w *zlib.Writer

	select {
	case w = <-stateWriters:
		w.Reset(&buf)
	default:
		w, _ = zlib.NewWriterLevel(&buf, zlib.BestSpeed)
	}

	_, err := w.Write(raw)
	closeErr := w.Close()
	w.Reset(io.Discard)

	select {
	case stateWriters <- w:
	default:
	}

	if err != nil || closeErr != nil || buf.Len() >= len(raw) {
		return raw
	}

	return buf.Bytes()
}

func unpackState(data []byte, limit int) ([]byte, error) {
	if len(data) == 0 || len(data) > limit {
		return nil, ErrCorruptState
	}

	if data[0] != zlibState {
		return data, nil
	}

	src := bytes.NewReader(data[1:])
	r, err := zlib.NewReader(src)
	if err != nil {
		return nil, ErrCorruptState
	}

	defer r.Close()

	// Cap speculative growth for poorly compressible or damaged data.
	var buf bytes.Buffer
	buf.Grow(min(len(data)*20, 128<<10, limit))
	// Read through the checksum even at the limit, and reject trailing data.
	_, err = buf.ReadFrom(io.LimitReader(r, int64(limit)+1))

	if err != nil || buf.Len() > limit || src.Len() != 0 {
		return nil, ErrCorruptState
	}

	return buf.Bytes(), nil
}
