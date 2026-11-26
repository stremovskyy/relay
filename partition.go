package relay

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/stremovskyy/relay/store"
)

// Keep at least two independent records when a window is too large
// for one worker. The width is fixed on first acceptance, even if the
// worker that resumes the run has a different concurrency setting.
const maxParts = 4

// A small window costs less than a second durable inbox and outbox.
// Keep atomic work, compensation and shared tenant admission together.
func (n *Node) splitWindow(op OperationSpec, count int) bool {
	return op.ReadOnly && !op.Reversible && !op.Atomic && n.cfg.TenantConcurrency == 0 &&
		count >= eachWindow/maxParts && count > 2*n.cfg.Concurrency
}

func partWidth(total int) int {
	return min(eachWindow/maxParts, (total+1)/2)
}

func (t *taskState) width() int { return partWidth(t.SplitTotal) }

func (t *taskState) validPartition(parts, limit int) bool {
	if t.SplitTotal < 8 || t.SplitTotal > limit || t.Operation == nil || !t.Operation.ReadOnly || t.Operation.Atomic ||
		t.Operation.Reversible || (t.Pages != nil) != (t.SplitTotal > eachWindow) {
		return false
	}

	count := t.partCount(min(t.SplitTotal, eachWindow))

	if t.part >= count || count > parts {
		return false
	}

	if t.Pages != nil {
		return t.Pages.Progress.Total == t.SplitTotal
	}

	start, end := t.bounds(t.SplitTotal)

	return len(t.Children) == end-start
}

func (t *taskState) partCount(items int) int {
	if t.SplitTotal == 0 {
		return 1
	}

	return (items + t.width() - 1) / t.width()
}

func partID(run string, part int) string {
	if part == 0 {
		return run
	}

	// Run IDs are hex. Reserve a disjoint range within the same 64-byte key.
	return "~" + digest([]byte(strconv.Itoa(part) + ":" + run))[:63]
}

func (t *taskState) bounds(count int) (int, int) {
	if t.SplitTotal == 0 {
		return 0, count
	}

	start := min(count, t.part*t.width())

	return start, min(count, start+t.width())
}

func (s *runState) parts(m message) int {
	if m.Kind == "stop" {
		return s.Parts
	}

	if m.Invoke != nil && m.Kind == "invoke" {
		t := s.Tasks[m.Invoke.Step]
		if t != nil {
			return t.partCount(len(m.Invoke.Batch))
		}
	}

	return 1
}

// A partial admission must not be acknowledged. A redelivery checks the
// original command hash in every part and repairs only missing records.
func (n *Node) acceptParts(ctx context.Context, m message, hash string, parts int, stopped bool) error {
	done := make(chan error, parts-1)

	for part := 1; part < parts; part++ {
		go func() {
			_, err := n.receivePart(ctx, m, hash, part, stopped)
			done <- err
		}()
	}

	var first error

	for range parts - 1 {
		if err := <-done; err != nil && first == nil {
			first = err
		}
	}

	return first
}

// Signals and operator retries use the public run and item IDs. Consult
// the original record first, including for unsplit collections.
func (n *Node) updateItem(
	ctx context.Context,
	tenant, id, step string,
	fn func(*runState, store.Transaction) error,
) error {
	if isPart(id) {
		return store.ErrNotFound
	}

	key := n.key(tenant, id)
	part := 0
	err := n.update(ctx, key, nil, func(s *runState, tx store.Transaction) error {
		if parent, suffix, ok := strings.Cut(step, "/item/"); ok {
			t := s.Tasks[parent]
			i, parseErr := strconv.Atoi(suffix)

			if t != nil && t.width() > 0 && parseErr == nil && i >= 0 {
				part = i % eachWindow / t.width()

				if part > 0 {
					return errUnchanged
				}
			}
		}

		return fn(s, tx)
	})

	if err != nil || part == 0 {
		return err
	}

	return n.update(ctx, n.key(tenant, partID(id, part)), nil, fn)
}

func isPart(id string) bool {
	return len(id) == 64 && id[0] == '~' && digestPattern.MatchString("0"+id[1:])
}

// Join only on a diagnostic read. Neither handlers nor the scheduler take
// a lock on the other partitions. Revisions increase on every part commit.
func (n *Node) joinParts(ctx context.Context, s *runState, rev uint64) (uint64, error) {
	if s.Parts == 0 {
		return rev, nil
	}

	records := make([]*runState, s.Parts)
	records[0] = s

	for part := 1; part < s.Parts; part++ {
		row, err := n.cfg.Store.Get(ctx, n.key(s.Tenant, partID(s.ID, part)))

		if errors.Is(err, store.ErrNotFound) {
			// The delivery is still being admitted.
			continue
		}

		if err != nil {
			return 0, err
		}

		other, err := n.decodeState(row)
		if err != nil {
			return 0, err
		}

		if other.Origin != s.Origin || other.ID != s.ID || other.Part != part {
			return 0, ErrCorruptState
		}

		records[part] = other
		rev += row.Revision

		for id, o := range other.Outbox {
			s.Outbox[id] = o
		}
	}

	for id, t := range s.Tasks {
		if t.SplitTotal == 0 {
			continue
		}

		merged := *t
		merged.Children = nil
		merged.parts = make([]*taskState, t.partCount(min(t.SplitTotal, eachWindow)))

		if t.Pages != nil {
			merged.Pages = &eachPages{Progress: itemProgress{Total: t.SplitTotal, Exceptions: map[int]StepStatus{}}}
		}

		missing := false

		for i, record := range records[:len(merged.parts)] {
			if record == nil || record.Tasks[id] == nil {
				missing = true

				if t.Pages == nil {
					for j := i * t.width(); j < min(t.SplitTotal, (i+1)*t.width()); j++ {
						child := newTask(itemID(id, j), id, t.After)
						child.Parent = id
						s.Tasks[child.ID] = child
						merged.Children = append(merged.Children, child.ID)
					}
				}

				continue
			}

			p := record.Tasks[id]

			if p.SplitTotal != t.SplitTotal || p.part != i {
				return 0, ErrCorruptState
			}

			merged.parts[i] = p
			if !p.Phase.terminal() {
				missing = true
			} else if p.Phase == rejected {
				merged.Phase = rejected
				merged.Problem = p.Problem
			}

			for _, child := range p.Children {
				s.Tasks[child] = record.Tasks[child]
				merged.Children = append(merged.Children, child)
			}

			if p.Pages != nil {
				progress := p.Pages.Progress
				a, b := p.bounds(progress.Done % eachWindow)
				merged.Pages.Progress.Done += progress.Done/eachWindow*t.width() + b - a

				for idx, st := range progress.Exceptions {
					merged.Pages.Progress.Exceptions[idx] = st
				}
			}
		}

		if missing {
			merged.Phase = grouping
		}

		s.Tasks[id] = &merged
	}

	return rev, nil
}

func (n *Node) inspectPart(
	ctx context.Context,
	s *runState,
	t *taskState,
	i, offset int,
	page *archivedPage,
) (LocalStep, error) {
	lane := i % eachWindow / t.width()
	part := t.parts[lane]

	if part != nil && part.Pages != nil && i < part.Pages.Progress.Done {
		index := i%eachWindow - lane*t.width()

		if i == offset || index == 0 {
			key := n.key(s.Tenant, partID(s.ID, lane))
			read := func(id uint64) ([]byte, error) { return n.cfg.Store.ReadPage(ctx, key, id) }

			if err := n.readHistory(read, part, i/eachWindow, page); err != nil {
				return LocalStep{}, err
			}
		}

		return inspectStep(page.taskAt(part, index)), nil
	}

	if child := s.Tasks[itemID(t.ID, i)]; child != nil {
		return inspectStep(child), nil
	}

	return LocalStep{Node: t.Node, Parent: t.ID, State: string(waiting), Effects: map[string]string{}}, nil
}
