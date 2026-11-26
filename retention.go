package relay

import (
	"context"
	"errors"
	"time"

	"github.com/stremovskyy/relay/store"
)

var (
	ErrPruned      = errors.New("relay: run payloads have been pruned")
	ErrNotPrunable = errors.New("relay: run is not eligible for pruning")
)

const prunedState byte = 3

// RunQuery selects a page of local projections. An empty Tenant includes
// all tenants in this service. Limit bounds records scanned before filtering.
type RunQuery struct {
	Tenant        string
	State         Status
	UpdatedBefore time.Time
	After         store.RunCursor
	Limit         int
}

func (q RunQuery) validCursor() bool {
	if q.After == (store.RunCursor{}) {
		return true
	}

	return q.After.Tenant != "" && (digestPattern.MatchString(q.After.ID) || isPart(q.After.ID)) &&
		(q.Tenant == "" || q.Tenant == q.After.Tenant)
}

// RunSummary includes identifiers. Authorize access before exposing it.
type RunSummary struct {
	Tenant, ID string

	RunStatus
}

// RunPage can be empty despite a nonzero Next cursor. Continue until Next.ID is empty.
type RunPage struct {
	Runs []RunSummary
	Next store.RunCursor
}

// ListRuns returns one bounded page without expanding inputs or results.
func (n *Node) ListRuns(ctx context.Context, q RunQuery) (RunPage, error) {
	var page RunPage
	reader, ok := n.cfg.Store.(store.RunScanner)

	if !ok {
		return page, ErrUnsupported
	}

	setDefault(&q.Limit, 50)

	if q.Limit < 1 || q.Limit > 256 || q.State != "" && !q.State.valid() || !q.validCursor() {
		return page, errors.New("relay: invalid run query")
	}

	rows, err := reader.ScanRuns(
		ctx,
		store.RunScan{
			Namespace: n.cfg.Namespace,
			Service:   n.cfg.Service,
			Tenant:    q.Tenant,
			After:     q.After,
			Limit:     q.Limit,
			Prefix:    statusReadLimit,
		},
	)
	if err != nil {
		return page, err
	}

	for _, row := range rows {
		if isPart(row.Key.Run) {
			continue
		}

		status, err := n.recordStatus(ctx, row)
		if err != nil {
			return RunPage{}, err
		}

		if q.State != "" && q.State != status.State ||
			!q.UpdatedBefore.IsZero() && status.UpdatedAt >= q.UpdatedBefore.UnixMilli() {
			continue
		}

		page.Runs = append(page.Runs, RunSummary{Tenant: row.Key.Tenant, ID: row.Key.Run, RunStatus: status})
	}

	if len(rows) == q.Limit {
		last := rows[len(rows)-1].Key
		page.Next = store.RunCursor{Tenant: last.Tenant, ID: last.Run}
	}

	return page, nil
}

// Prune irreversibly removes a settled single-service run's payloads and
// pages. The identity and final status remain. Future submissions with this
// key return ErrPruned. The cutoff applies to the last journal update.
func (n *Node) Prune(ctx context.Context, tenant, id string, before time.Time) error {
	if tenant == "" || !digestPattern.MatchString(id) || before.IsZero() {
		return ErrNotPrunable
	}

	return n.cfg.Store.Update(ctx, n.key(tenant, id), func(tx store.Transaction) error {
		row := tx.Record()

		if len(row.Data) == 0 {
			return store.ErrNotFound
		}

		s, err := n.decodeState(*row)
		if err != nil {
			return err
		}

		if s.Manifest == nil {
			return ErrNotPrunable
		}

		if n.definition(s.Manifest.Hash) == nil {
			return ErrUnsupported
		}

		if before.After(tx.Now()) || s.UpdatedAt >= before.UnixMilli() || !s.settled(n.cfg.Service) {
			return ErrNotPrunable
		}

		if row.PageCount != 0 {
			pages, ok := tx.(store.PagePruner)

			if !ok {
				return ErrUnsupported
			}

			pages.DiscardPages()
		}

		status := s.runStatus()
		status.Pruned = true
		status.Code = ""
		head, err := encodeStatus(s.ID, s.Tenant, status)
		if err != nil {
			return err
		}

		row.WakeAt = store.Idle
		row.Data = append(head, prunedState)

		return nil
	})
}

// A local success projection alone cannot prove remote quiescence.
func (s *runState) settled(service string) bool {
	if s.Origin != service || s.Control == nil || !s.localOnly(service) ||
		!s.Snapshot.State.Terminal() ||
		len(s.Outbox) > 0 ||
		len(s.Inbox) > 0 {
		return false
	}

	for _, task := range s.Tasks {
		if !task.Phase.terminal() || task.LeaseUntil != 0 {
			return false
		}

		for _, effect := range task.Effects {
			if effect.Phase != "succeeded" && effect.Phase != "rejected" {
				return false
			}
		}
	}

	return true
}
