package snapshots

import (
	"reflect"
	"testing"

	"github.com/stremovskyy/relay/examples/genesis"
	"github.com/stremovskyy/relay/examples/genesis/model"
)

func TestTreeSnapshot(t *testing.T) {
	tree := model.Build(model.Galaxies(257))
	raw, err := encodeTree(tree)
	if err != nil {
		t.Fatal(err)
	}

	ref := genesis.TreeRef{Digest: digest(raw), Nodes: len(tree.Cells), Stars: len(tree.Points)}
	got, err := decodeTree(raw, ref)

	if err != nil || !reflect.DeepEqual(tree, got) {
		t.Fatalf("tree round trip failed: %v", err)
	}

	if _, err := decodeTree(raw[:len(raw)-1], ref); err == nil {
		t.Fatal("accepted truncated tree")
	}

	wrong := ref
	wrong.Stars++

	if _, err := decodeTree(raw, wrong); err == nil {
		t.Fatal("accepted invalid tree dimensions")
	}

	raw[0] ^= 1

	if _, err := decodeTree(raw, ref); err == nil {
		t.Fatal("accepted corrupt tree")
	}
}
