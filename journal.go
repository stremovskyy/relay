package relay

import (
	"bytes"
	"compress/zlib"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Small records stay plain JSON. A binary tag distinguishes compressed
// records from JSON objects without relying on compressor internals.
const (
	compressAt            = 4 << 10
	maxJournalBuffer      = 512 << 10
	zlibState        byte = 1
)

func (n *Node) encodeState(s *runState) ([]byte, error) {
	// Encoding is the last use of this state. Keep one canonical copy of
	// collection and workflow results, independent of the outbox.
	if c := s.Control; c != nil {
		s.Snapshot.Steps = nil

		for _, spec := range s.Manifest.Nodes {
			id := spec.ID
			t := s.Tasks[id]

			if t.Phase == success && !spec.Operation.Reversible {
				t.Input = nil

				for _, child := range t.Children {
					s.Tasks[child].Output = nil
				}
			}

			if id != s.Manifest.Result && t.Pages == nil && len(t.Children) == 0 {
				continue
			}

			if o, ok := c.Global[id]; ok {
				o.Items, o.Children = nil, nil

				if id == s.Manifest.Result && t.Phase == success {
					o.Output = nil
					s.Snapshot.Result = nil
				}

				c.Global[id] = o
			}

			if o, ok := s.Outcomes[id]; ok && t.Phase == success {
				o.Output = nil
				s.Outcomes[id] = o
			}
		}
	}

	if s.InputPage != 0 {
		s.Input = nil
	}

	return marshalState(s, n.cfg.MaxStateBytes, "relay: state limit exceeded; split the workflow")
}

// Keep the JSON scratch buffer alongside the expensive deflate writer.
// A busy worker never waits for another writer.
type stateWriter struct {
	buf bytes.Buffer
	z   *zlib.Writer
}

var stateWriters = make(chan *stateWriter, 4)

func marshalState(value any, limit int, limitMessage string) ([]byte, error) {
	var w *stateWriter

	select {
	case w = <-stateWriters:
	default:
		w = new(stateWriter)
	}

	defer w.release()

	w.buf.Reset()

	if err := json.NewEncoder(&w.buf).Encode(value); err != nil {
		return nil, err
	}

	// Encode appends a newline. Keep the same bytes and limit as Marshal.
	raw := w.buf.Bytes()[:w.buf.Len()-1]

	if len(raw) > limit {
		return nil, errors.New(limitMessage)
	}

	// Keep status reads bounded even for large, highly compressible results.
	var header []byte

	if s, ok := value.(*runState); ok && s.Parts == 0 && len(raw) >= statusReadLimit {
		var err error
		header, err = s.statusHeader()
		if err != nil {
			return nil, err
		}
	}

	if len(raw) >= compressAt {
		var packed bytes.Buffer
		packed.Write(header)
		packed.WriteByte(zlibState)
		if w.z == nil {
			w.z, _ = zlib.NewWriterLevel(&packed, zlib.BestSpeed)
		} else {
			w.z.Reset(&packed)
		}

		_, err := w.z.Write(raw)
		closeErr := w.z.Close()
		w.z.Reset(io.Discard)

		if err == nil && closeErr == nil && packed.Len() < len(header)+len(raw) {
			return packed.Bytes(), nil
		}
	}

	// An uncompressed record must not alias the next encoding.
	return append(header, raw...), nil
}

func (w *stateWriter) release() {
	if w.buf.Cap() > maxJournalBuffer {
		w.buf = bytes.Buffer{}
	}

	select {
	case stateWriters <- w:
	default:
	}
}

// Keep the inflater and its output together. JSON decoding copies retained
// values (including RawMessage) before another transaction can reuse them.
type stateReader struct {
	src bytes.Reader
	buf bytes.Buffer
	z   io.ReadCloser
}

var stateReaders = make(chan *stateReader, 4)

func unmarshalState(data []byte, limit int, dst any) error {
	if len(data) == 0 || len(data) > limit {
		return ErrCorruptState
	}

	if data[0] == zlibState {
		var r *stateReader

		select {
		case r = <-stateReaders:
		default:
			r = new(stateReader)
		}

		if err := r.inflate(data[1:], limit); err != nil {
			return err
		}

		defer r.release()

		data = r.buf.Bytes()
	}

	if err := json.Unmarshal(data, dst); err != nil {
		return fmt.Errorf("%w: malformed JSON", ErrCorruptState)
	}

	return nil
}

func (r *stateReader) inflate(data []byte, limit int) error {
	r.src.Reset(data)
	var err error
	if r.z == nil {
		r.z, err = zlib.NewReader(&r.src)
	} else {
		err = r.z.(zlib.Resetter).Reset(&r.src, nil)
	}

	if err != nil {
		return ErrCorruptState
	}

	// Read through the checksum even at the limit, and reject trailing data.
	r.buf.Reset()
	_, err = r.buf.ReadFrom(io.LimitReader(r.z, int64(limit)+1))
	closeErr := r.z.Close()

	if err != nil || closeErr != nil || r.buf.Len() > limit || r.src.Len() != 0 {
		return ErrCorruptState
	}

	return nil
}

func (r *stateReader) release() {
	r.src.Reset(nil)

	// Large results are rare. Keep only the working set of a normal window.
	if r.buf.Cap() > maxJournalBuffer {
		r.buf = bytes.Buffer{}
	}

	select {
	case stateReaders <- r:
	default:
	}
}
