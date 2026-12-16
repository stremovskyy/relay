package relay

import (
	"context"
	"sync"
	"time"

	"github.com/stremovskyy/relay/store"
)

const maxLeaseBatch = 32

type leaseQueue struct {
	mu      sync.Mutex
	pending map[string]*leaseGroup
}

type leaseGroup struct {
	joinUntil time.Time
	timer     *time.Timer
	active    map[*lease]struct{}
	writing   chan struct{}
}

type lease struct {
	call   Call
	cancel context.CancelFunc
}

// Share a timer among nearby starts. Even the oldest attempt renews at
// Lease/3. A slow write never holds the queue lock or admits new attempts.
func (n *Node) keepAlive(c Call, cancel context.CancelFunc, atomic bool) func() {
	q := &n.leases
	tenant := c.scope.key.Tenant
	interval := n.cfg.Lease / 3
	l := &lease{call: c, cancel: cancel}

	// Atomic handlers can hold a row lock for the entire call. Tenant slots
	// must be updated in the same SQL transaction as their owning attempt.
	_, batch := n.cfg.Store.(store.BatchUpdater)
	share := batch && !atomic && n.cfg.TenantConcurrency == 0

	q.mu.Lock()
	g := q.pending[tenant]

	if !share || g == nil || len(g.active) >= maxLeaseBatch || time.Now().After(g.joinUntil) {
		g = &leaseGroup{active: make(map[*lease]struct{}), joinUntil: time.Now().Add(interval / 3)}

		if share {
			if q.pending == nil {
				q.pending = make(map[string]*leaseGroup)
			}

			q.pending[tenant] = g
		}

		g.timer = time.AfterFunc(interval, func() { n.heartbeat(tenant, g) })
	}

	g.active[l] = struct{}{}
	q.mu.Unlock()

	return func() {
		q.mu.Lock()
		delete(g.active, l)

		if len(g.active) == 0 {
			g.timer.Stop()

			if q.pending[tenant] == g {
				delete(q.pending, tenant)
			}
		}

		done := g.writing
		q.mu.Unlock()

		if done != nil {
			<-done
		}
	}
}

func (n *Node) heartbeat(tenant string, g *leaseGroup) {
	next := time.Now().Add(n.cfg.Lease / 3)
	q := &n.leases

	q.mu.Lock()

	if q.pending[tenant] == g {
		delete(q.pending, tenant)
	}

	active := make([]*lease, 0, len(g.active))

	for l := range g.active {
		if l.call.Context().Err() != nil {
			delete(g.active, l)
			continue
		}

		active = append(active, l)
	}

	if len(active) == 0 {
		q.mu.Unlock()

		return
	}

	g.writing = make(chan struct{})
	q.mu.Unlock()

	n.renewLeases(active)

	q.mu.Lock()
	close(g.writing)
	g.writing = nil

	if len(g.active) != 0 {
		g.timer.Reset(time.Until(next))
	}

	q.mu.Unlock()
}

// Siblings share a journal record but each token must still own its lease.
func (n *Node) renewRun(ctx context.Context, leases []*lease) func(*runState, store.Transaction) error {
	return func(s *runState, tx store.Transaction) error {
		now := tx.Now().UnixMilli()
		until := now + n.cfg.Lease.Milliseconds()
		changed := false

		for _, l := range leases {
			t, err := checkTask(s, l.call, now)
			if err != nil {
				l.cancel()
				continue
			}

			t.LeaseUntil = until

			if err := n.updateSlot(ctx, tx, t, until); err != nil {
				return err
			}

			changed = true
		}

		if !changed {
			return errUnchanged
		}

		return nil
	}
}

func (n *Node) renewLeases(active []*lease) {
	ctx, cancel := detached(active[0].call.Context())
	defer cancel()

	var runs map[store.Key][]*lease

	if len(active) > 1 {
		runs = make(map[store.Key][]*lease)

		for _, l := range active {
			key := l.call.scope.key
			runs[key] = append(runs[key], l)
		}
	}

	if len(runs) <= 1 {
		key := active[0].call.scope.key

		if err := n.update(ctx, key, nil, n.renewRun(ctx, active)); err != nil {
			for _, l := range active {
				l.cancel()
			}
		}

		return
	}

	changes := make([]store.Change, 0, len(runs))
	notices := make([]commitNotice, len(runs))

	for key, leases := range runs {
		notice := &notices[len(changes)]
		renew := n.renewRun(ctx, leases)
		changes = append(changes, store.Change{Key: key, Apply: func(tx store.Transaction) error {
			return n.apply(tx, nil, renew, nil, notice)
		}})
	}

	err := n.cfg.Store.(store.BatchUpdater).UpdateBatch(ctx, changes)

	for i, change := range changes {
		if err != nil || change.Err != nil {
			for _, l := range runs[change.Key] {
				l.cancel()
			}

			continue
		}

		n.committed(change.Key, notices[i])
	}
}
