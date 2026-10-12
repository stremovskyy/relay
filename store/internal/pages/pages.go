// Package pages stages immutable journal pages until the owner commits.
package pages

import (
	"bytes"

	"github.com/stremovskyy/relay/store"
)

type Batch struct {
	Count     uint64
	Discarded uint64

	Load func(uint64) ([]byte, error)

	Pending [][]byte
}

func (b *Batch) DiscardPages() {
	b.Discarded += b.Count
	b.Count = 0
	b.Pending = nil
}

func (b *Batch) AppendPage(data []byte) uint64 {
	b.Pending = append(b.Pending, bytes.Clone(data))

	return b.Total()
}

func (b *Batch) Total() uint64 { return b.Count + uint64(len(b.Pending)) }

func (b *Batch) ReadPage(id uint64) ([]byte, error) {
	if id == 0 || id > b.Total() {
		return nil, store.ErrNotFound
	}

	if id > b.Count {
		return bytes.Clone(b.Pending[id-b.Count-1]), nil
	}

	return b.Load(id)
}
