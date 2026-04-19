// Package schedule indexes wake times for the single-process journals.
// All access is protected by the owning store's lock.
package schedule

import (
	"container/heap"

	"github.com/stremovskyy/relay/store"
)

type (
	scope struct{ namespace, service string }
	Index map[scope]*queue
)

type entry struct {
	key store.Key
	at  int64
	pos int
}

type queue struct {
	items []*entry
	byKey map[store.Key]*entry
}

func (q *queue) Len() int { return len(q.items) }
func (q *queue) Less(i, j int) bool {
	a, b := q.items[i], q.items[j]

	if a.at != b.at {
		return a.at < b.at
	}

	if a.key.Run != b.key.Run {
		return a.key.Run < b.key.Run
	}

	return a.key.Tenant < b.key.Tenant
}

func (q *queue) Swap(i, j int) {
	q.items[i], q.items[j] = q.items[j], q.items[i]
	q.items[i].pos, q.items[j].pos = i, j
}

func (q *queue) Push(x any) {
	e := x.(*entry)
	e.pos = len(q.items)
	q.items = append(q.items, e)
}

func (q *queue) Pop() any {
	last := len(q.items) - 1
	e := q.items[last]
	q.items[last] = nil
	q.items = q.items[:last]

	return e
}

// Set publishes a committed deadline. Idle records need no index entry.
func (idx Index) Set(key store.Key, at int64) {
	id := scope{key.Namespace, key.Service}
	q := idx[id]
	if q == nil {
		if at == store.Idle {
			return
		}

		q = &queue{byKey: make(map[store.Key]*entry)}
		idx[id] = q
	}

	e := q.byKey[key]

	switch {
	case at == store.Idle:
		if e != nil {
			heap.Remove(q, e.pos)
			delete(q.byKey, key)

			if q.Len() == 0 {
				delete(idx, id)
			}
		}

	case e == nil:
		e = &entry{key: key, at: at}
		q.byKey[key] = e
		heap.Push(q, e)

	case at != e.at:
		e.at = at
		heap.Fix(q, e.pos)
	}
}

// Due is a non-destructive peek. Claims can fail or race another reader.
func (idx Index) Due(ns, service string, now int64, limit int) []store.Key {
	q := idx[scope{ns, service}]

	if q == nil || q.items[0].at > now || limit <= 0 {
		return nil
	}

	if q.Len() == 1 || limit == 1 {
		return []store.Key{q.items[0].key}
	}

	keys := make([]store.Key, 0, min(q.Len(), limit, 32))

	for q.Len() > 0 && len(keys) < limit && q.items[0].at <= now {
		keys = append(keys, heap.Pop(q).(*entry).key)
	}

	for _, key := range keys {
		heap.Push(q, q.byKey[key])
	}

	return keys
}
