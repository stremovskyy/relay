package relay

import (
	"bytes"
	"compress/zlib"
	"encoding/json"
	"errors"
	"io"
	"sync"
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
			if t := s.Tasks[id]; t != nil && len(t.Children) > 0 {
				o.Children = nil
				c.Global[id] = o
			}
		}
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

var stateWriters = sync.Pool{New: func() any {
	w, _ := zlib.NewWriterLevel(io.Discard, zlib.BestSpeed)

	return w
}}

func packState(raw []byte) []byte {
	if len(raw) < compressAt {
		return raw
	}

	var buf bytes.Buffer
	buf.WriteByte(zlibState)
	w := stateWriters.Get().(*zlib.Writer)
	w.Reset(&buf)
	_, err := w.Write(raw)
	closeErr := w.Close()
	w.Reset(io.Discard)
	stateWriters.Put(w)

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

	// Read through the checksum even at the limit, and reject trailing data.
	var buf bytes.Buffer
	buf.Grow(min(len(data)*8, limit))
	_, err = buf.ReadFrom(io.LimitReader(r, int64(limit)+1))

	if err != nil || buf.Len() > limit || src.Len() != 0 {
		return nil, ErrCorruptState
	}

	return buf.Bytes(), nil
}
