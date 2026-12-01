package main

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
)

func TestAssembleFrame(t *testing.T) {
	w := world{Session: "test", BlockSize: 64}
	bodies := model.Galaxies(131)
	tree := model.Build(bodies)
	ref := genesis.TreeRef{Frame: "frame", Digest: "digest", Stars: len(bodies), Nodes: len(tree.Cells)}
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

	original := slices.Clone(bodies)
	last := parts[2]
	parts[2].Acceleration = last.Acceleration[:1]

	if _, err := w.assemble(parts); err == nil || !slices.Equal(bodies, original) {
		t.Fatal("partial update on truncated block")
	}

	parts[2] = last
	parts[2].Block.Tree.Digest = "different"

	if _, err := w.assemble(parts); err == nil {
		t.Fatal("accepted mixed trees")
	}

	parts[2] = last

	if _, err := w.assemble(parts[:2]); err == nil {
		t.Fatal("accepted incomplete frame")
	}

	parts[0], parts[1] = parts[1], parts[0]

	if _, err := w.assemble(parts); err == nil {
		t.Fatal("accepted misplaced block")
	}

	parts[0], parts[1] = parts[1], parts[0]

	want := slices.Clone(bodies)
	a, terms := tree.Forces(0, len(want), model.Theta)
	model.Advance(want, a, true)

	p, err := w.assemble(parts)
	if err != nil {
		t.Fatal(err)
	}

	model.Advance(bodies, p.Vectors, true)

	if !slices.Equal(bodies, want) || p.Terms != terms {
		t.Fatalf("wrong merged frame: %v", err)
	}
}

func TestPageBoundaries(t *testing.T) {
	for _, tc := range []struct{ stars, block int }{{1, 1}, {301, 1}, {65536, 127}, {1048576, 4096}, {1048576, 1048576}} {
		w := world{BlockSize: tc.block}
		tree := genesis.TreeRef{Stars: tc.stars, Nodes: 100}
		count := 0

		for w.Completed < tc.stars {
			jobs := w.snapshot("").BlocksFrom(tree, w.Completed)

			if len(jobs) == 0 || len(jobs) > 256 {
				t.Fatal(tc, len(jobs))
			}

			for _, job := range jobs {
				if job.Start != w.Completed || job.End != min(tc.stars, w.Completed+tc.block) {
					t.Fatal(tc, job)
				}

				w.Completed = job.End
				count++
			}
		}

		if count != (tc.stars+tc.block-1)/tc.block {
			t.Fatal(tc, count)
		}
	}
}

func TestPreviewSamplesPairsAcrossBlocks(t *testing.T) {
	for _, count := range []int{1, 3, 16384, 16385, 65536} {
		bodies := model.Galaxies(count)
		raw, err := (preview{}).encode(bodies)
		if err != nil {
			t.Fatal(err)
		}

		var p preview

		if err = json.Unmarshal(raw, &p); err != nil {
			t.Fatal(err)
		}

		if p.Count != count || len(p.Positions) != min(count, 16384) {
			t.Fatal(count)
		}

		for i, pos := range p.Positions {
			index := 2*((i/2)*count/len(p.Positions)) + i%2

			if pos != bodies[index].Position {
				t.Fatal(i, index)
			}
		}
	}
}
