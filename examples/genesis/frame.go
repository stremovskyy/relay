// Package genesis defines the data exchanged by the simulation services.
package genesis

import (
	"encoding/binary"

	"github.com/stremovskyy/relay/examples/genesis/model"
)

type Invalid string

func (e Invalid) Error() string { return string(e) }

type Unavailable string

func (e Unavailable) Error() string { return string(e) }

type Snapshot struct {
	Session   string
	Step      int
	Digest    string
	BlockSize int
}

type TreeRef struct {
	Frame, Digest string
	Stars, Nodes  int
}

type Block struct {
	Session    string
	Step       int
	Tree       TreeRef
	Start, End int
}

// Blocks partitions targets only. Every block sees the entire source tree.
func (s Snapshot) Blocks(tree TreeRef) []Block {
	return s.BlocksFrom(tree, 0)
}

// BlocksFrom bounds each workflow, not the number of stars in the simulation.
func (s Snapshot) BlocksFrom(tree TreeRef, first int) []Block {
	if first < 0 || s.BlockSize < 1 {
		return nil
	}

	var jobs []Block

	for start := first; start < tree.Stars && len(jobs) < 256; {
		end := start + min(s.BlockSize, tree.Stars-start)
		jobs = append(jobs, Block{
			Session: s.Session, Step: s.Step, Tree: tree,
			Start: start, End: end,
		})
		start = end
	}

	return jobs
}

type Result struct {
	Block        Block
	Worker       string
	Interactions int
	Acceleration []byte `json:",omitempty"`
	Digest       string `json:",omitempty"`
}

// Keep full float64 precision while storing a compact result in the journal.
// Relay's JSON codec encodes the byte slice as a single base64 string.
func NewResult(b Block, worker string, a []model.Vec, terms int) (Result, error) {
	raw, err := binary.Append(nil, binary.LittleEndian, a)

	return Result{Block: b, Worker: worker, Acceleration: raw, Interactions: terms}, err
}

func (r Result) Decode(dst []model.Vec) error {
	if len(r.Acceleration) != binary.Size(dst) {
		return Invalid("invalid_accelerations")
	}

	_, err := binary.Decode(r.Acceleration, binary.LittleEndian, dst)

	return err
}
