package relay

import (
	"context"
	"errors"
	"fmt"

	"github.com/stremovskyy/relay/store"
)

var errTenantBusy = errors.New("relay: tenant slots full")

func slotOwner(tx store.Transaction, task *taskState) string {
	return digest([]byte(fmt.Sprintf("%s/%s/%d", tx.Record().Key.Run, task.ID, task.Token)))
}

// Admission participates in the claim transaction. A busy tenant rolls
// back the speculative claim, including attempts and the final decision.
func (n *Node) acquireSlot(ctx context.Context, tx store.Transaction, t *taskState) error {
	return n.cfg.Store.(store.TenantSlots).UpdateSlots(ctx, tx, func(slots map[string]int64) error {
		for owner, until := range slots {
			if until <= tx.Now().UnixMilli() {
				delete(slots, owner)
			}
		}

		if len(slots) >= n.cfg.TenantConcurrency {
			return errTenantBusy
		}

		slots[slotOwner(tx, t)] = t.LeaseUntil

		return nil
	})
}

// Renew or release only the slot owned by this exact attempt.
func (n *Node) updateSlot(ctx context.Context, tx store.Transaction, t *taskState, until int64) error {
	if n.cfg.TenantConcurrency == 0 {
		return nil
	}

	return n.cfg.Store.(store.TenantSlots).UpdateSlots(ctx, tx, func(slots map[string]int64) error {
		owner := slotOwner(tx, t)

		if slots[owner] <= tx.Now().UnixMilli() {
			return ErrFenced
		}

		if until == 0 {
			delete(slots, owner)
		} else {
			slots[owner] = until
		}

		return nil
	})
}
