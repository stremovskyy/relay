package records

import (
	"errors"

	"github.com/stremovskyy/relay/store"
)

// CheckBatch rejects ambiguous input before invoking any callback.
func CheckBatch(changes []store.Change) error {
	seen := make(map[string]bool, len(changes))

	for _, c := range changes {
		first := changes[0].Key

		if c.Apply == nil || c.Key.Namespace != first.Namespace || c.Key.Service != first.Service ||
			c.Key.Tenant != first.Tenant {
			return errors.New("relay/store: invalid journal batch")
		}

		if seen[c.Key.Run] {
			return errors.New("relay/store: duplicate run in batch")
		}

		seen[c.Key.Run] = true
	}

	return nil
}

// UpdateBatch runs under the owning store's lock. The file store shares
// the final directory sync across all successfully renamed records.
func (m Map) UpdateBatch(changes []store.Change, update func(store.Key, func(store.Transaction) error) error) error {
	if err := CheckBatch(changes); err != nil {
		return err
	}

	for i := range changes {
		c := &changes[i]

		if _, ok := m[c.Key]; !ok {
			c.Err = store.ErrNotFound
			continue
		}

		c.Err = update(c.Key, c.Apply)
	}

	return nil
}
