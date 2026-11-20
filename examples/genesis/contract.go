// Package genesis defines the operations shared by the three services.
package genesis

import (
	"encoding/binary"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/genesis/model"
)

const (
	Tree    = "tree"
	Gravity = "gravity"
)

var (
	BuildTree = relay.NewOperation[Snapshot, []Block](Tree, "build-octree").ReadOnly()
	Compute   = relay.NewOperation[Block, Result](Gravity, "accelerations").ReadOnly()
)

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
	if s.BlockSize < 1 {
		return nil
	}

	var jobs []Block

	for start := 0; start < tree.Stars; start += s.BlockSize {
		jobs = append(jobs, Block{
			Session: s.Session, Step: s.Step, Tree: tree,
			Start: start, End: min(start+s.BlockSize, tree.Stars),
		})
	}

	return jobs
}

type Result struct {
	Block        Block
	Worker       string
	Interactions int
	Acceleration []byte
}

// Keep full float64 precision while storing a compact result in the journal.
// Relay's JSON codec encodes the byte slice as a single base64 string.
func NewResult(b Block, worker string, a []model.Vec, terms int) (Result, error) {
	raw, err := binary.Append(nil, binary.LittleEndian, a)

	return Result{Block: b, Worker: worker, Acceleration: raw, Interactions: terms}, err
}

func (r Result) Decode(dst []model.Vec) error {
	if len(r.Acceleration) != binary.Size(dst) {
		return relay.Reject("invalid_accelerations")
	}

	_, err := binary.Decode(r.Acceleration, binary.LittleEndian, dst)

	return err
}
