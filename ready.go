package relay

import (
	"sync"

	"github.com/stremovskyy/relay/store"
)

// A local commit already knows which run is due. Coalesce its hints while
// queued and serialize only the short claim transaction, never the handlers.
type readyQueue struct {
	mu    sync.Mutex
	keys  chan store.Key
	state map[store.Key]claimState
}

type claimState uint8

const (
	queuedClaim claimState = iota + 1
	claiming
	claimAgain
)

func newReadyQueue(limit int) readyQueue {
	return readyQueue{keys: make(chan store.Key, limit), state: make(map[store.Key]claimState)}
}

// False asks the scheduler to fall back to a journal scan.
func (q *readyQueue) offer(key store.Key) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	switch q.state[key] {
	case queuedClaim:
		return true

	case claiming, claimAgain:
		q.state[key] = claimAgain

		return true

	default:
		return q.enqueue(key)
	}
}

func (q *readyQueue) enqueue(key store.Key) bool {
	select {
	case q.keys <- key:
		q.state[key] = queuedClaim

		return true
	default:
		return false
	}
}

func (q *readyQueue) begin(key store.Key, local bool) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	// A scan can find a run already queued locally or being claimed.
	if !local && q.state[key] != 0 {
		return false
	}

	q.state[key] = claiming

	return true
}

func (q *readyQueue) finish(key store.Key) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	again := q.state[key] == claimAgain
	delete(q.state, key)

	return !again || q.enqueue(key)
}

// While all slots are busy, peers can pick up our queued runs. Let the
// next scan refresh those hints without disturbing claims in progress.
func (q *readyQueue) discardQueued() {
	q.mu.Lock()
	defer q.mu.Unlock()

	for len(q.keys) > 0 {
		delete(q.state, <-q.keys)
	}
}
