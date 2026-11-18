package main

import (
	"slices"
	"testing"

	"github.com/stremovskyy/relay/examples/distributed/genesis"
	"github.com/stremovskyy/relay/examples/distributed/genesis/model"
)

func TestAssembleFrame(t *testing.T) {
	w := world{Session: "test", frame: frame{Bodies: model.Galaxies(131), BlockSize: 64}}
	jobs := w.blocks("digest")

	if len(jobs) != 3 || jobs[2].Start != 128 || jobs[2].End != 131 {
		t.Fatal(jobs)
	}

	parts := make([]genesis.Result, len(jobs))

	for i, job := range jobs {
		parts[i] = genesis.Result{
			Block:        job,
			Worker:       "replica",
			Acceleration: model.Forces(w.Bodies, job.Start, job.End),
		}
	}

	if w.apply(parts[:2]) == nil {
		t.Fatal("accepted incomplete frame")
	}

	parts[0], parts[1] = parts[1], parts[0]

	if w.apply(parts) == nil {
		t.Fatal("accepted misplaced block")
	}

	parts[0], parts[1] = parts[1], parts[0]

	want := slices.Clone(w.Bodies)
	model.Advance(want, model.Forces(want, 0, len(want)), true)

	if err := w.apply(parts); err != nil || !slices.Equal(w.Bodies, want) {
		t.Fatalf("wrong merged frame: %v", err)
	}
}
