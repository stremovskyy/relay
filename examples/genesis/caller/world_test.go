package main

import (
	"slices"
	"testing"

	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
)

func TestAssembleFrame(t *testing.T) {
	w := world{Session: "test", frame: frame{Bodies: model.Galaxies(131), BlockSize: 64}}
	tree := model.Build(w.Bodies)
	ref := genesis.TreeRef{Frame: "frame", Digest: "digest", Stars: len(w.Bodies), Nodes: len(tree.Cells)}
	jobs := w.snapshot(ref.Frame).Blocks(ref)

	if len(jobs) != 3 || jobs[2].Start != 128 || jobs[2].End != 131 {
		t.Fatal(jobs)
	}

	parts := make([]genesis.Result, len(jobs))

	for i, job := range jobs {
		a, terms := tree.Forces(job.Start, job.End, model.Theta)
		part, err := genesis.NewResult(job, "replica", a, terms)
		if err != nil {
			t.Fatal(err)
		}

		parts[i] = part
	}

	original := slices.Clone(w.Bodies)
	last := parts[2]
	parts[2].Acceleration = last.Acceleration[:1]

	if w.apply(parts) == nil || !slices.Equal(w.Bodies, original) {
		t.Fatal("partial update on truncated block")
	}

	parts[2] = last
	parts[2].Block.Tree.Digest = "different"

	if w.apply(parts) == nil {
		t.Fatal("accepted mixed trees")
	}

	parts[2] = last

	if w.apply(parts[:2]) == nil {
		t.Fatal("accepted incomplete frame")
	}

	parts[0], parts[1] = parts[1], parts[0]

	if w.apply(parts) == nil {
		t.Fatal("accepted misplaced block")
	}

	parts[0], parts[1] = parts[1], parts[0]

	want := slices.Clone(w.Bodies)
	a, terms := tree.Forces(0, len(want), model.Theta)
	model.Advance(want, a, true)

	if err := w.apply(parts); err != nil || !slices.Equal(w.Bodies, want) || w.Interactions != terms ||
		w.Nodes != ref.Nodes {
		t.Fatalf("wrong merged frame: %v", err)
	}
}
