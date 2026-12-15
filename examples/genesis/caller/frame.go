package main

import (
	"encoding/json"

	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
)

// Callers read the small cursor without fetching the entire checkpoint.
type world struct {
	Session                            string
	Step, Target, Completed, BlockSize int
	Started                            int64
	Tree                               genesis.TreeRef
}

func (w world) snapshot(digest string) genesis.Snapshot {
	return genesis.Snapshot{Session: w.Session, Step: w.Step, Digest: digest, BlockSize: w.BlockSize}
}

// Store the exact float64 checkpoint separately from the dashboard sample.
// Index order is deterministic and alternates between the two galaxies.
type preview struct {
	Count        int         `json:"count"`
	Positions    []model.Vec `json:"positions"`
	Workers      []string    `json:"workers"`
	Run          string      `json:"run"`
	Caller       string      `json:"caller"`
	Millis       int64       `json:"ms"`
	Nodes        int         `json:"nodes"`
	Interactions int         `json:"interactions"`
}

func (p preview) encode(bodies []model.Body) ([]byte, error) {
	p.Count = len(bodies)
	p.Positions = make([]model.Vec, min(len(bodies), 16384))

	for i := range p.Positions {
		// Sample whole pairs, including the two cores, across all blocks.
		j := 2*((i/2)*len(bodies)/len(p.Positions)) + i%2
		p.Positions[i] = bodies[j].Position
	}

	return json.Marshal(p)
}

// A page is durable until the last page atomically advances the whole world.
type page struct {
	First   int
	Vectors []model.Vec
	Workers []string
	Terms   int
}

func (w world) assemble(parts []genesis.Result) (page, error) {
	if len(parts) == 0 {
		return page{}, genesis.Invalid("empty_frame")
	}

	tree := parts[0].Block.Tree

	if tree.Stars < 1 || tree.Nodes < 1 || (w.Completed > 0 && w.Tree != tree) {
		return page{}, genesis.Invalid("unexpected_tree")
	}

	jobs := w.snapshot(tree.Frame).BlocksFrom(tree, w.Completed)

	if len(jobs) != len(parts) {
		return page{}, genesis.Invalid("incomplete_frame")
	}

	p := page{First: w.Completed, Vectors: make([]model.Vec, jobs[len(jobs)-1].End-w.Completed)}

	for i, job := range jobs {
		part := parts[i]

		if part.Block != job {
			return page{}, genesis.Invalid("unexpected_block")
		}

		if err := part.Decode(p.Vectors[job.Start-p.First : job.End-p.First]); err != nil {
			return page{}, err
		}

		p.Workers = append(p.Workers, part.Worker)
		p.Terms += part.Interactions
	}

	return p, nil
}
