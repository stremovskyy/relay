package relay

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"strings"

	"github.com/stremovskyy/relay/store"
)

// RunStatus is the latest workflow projection without step identities or
// business data. Code can contain an application-defined failure code.
// Counts cover admitted main-path Each items. Completed includes rejected
// and skipped items. A later collection may increase the total.
type RunStatus struct {
	State                 Status `json:"state"`
	Pruned                bool   `json:"pruned,omitempty"`
	Sequence              uint64 `json:"sequence"`
	UpdatedAt             int64  `json:"updated_at"`
	Code                  string `json:"code,omitempty"`
	CancellationRequested bool   `json:"cancellation_requested,omitempty"`
	ItemsTotal            int    `json:"items_total"`
	ItemsCompleted        int    `json:"items_completed"`
}

// Status reads the latest local projection without expanding collections.
func (r Run[O]) Status(ctx context.Context) (RunStatus, error) {
	if r.node == nil {
		return RunStatus{}, ErrInvalidRun
	}

	return r.node.Status(ctx, r.Tenant, r.ID)
}

// Status reads the same projection as Snapshot. At the initiating service
// the most recently delivered projection may lag the authority.
func (n *Node) Status(ctx context.Context, tenant, id string) (RunStatus, error) {
	if tenant == "" || len(id) != 64 {
		return RunStatus{}, store.ErrNotFound
	}

	key := n.key(tenant, id)
	var row store.Record
	var err error
	if reader, ok := n.cfg.Store.(store.PrefixReader); ok {
		row, err = reader.GetPrefix(ctx, key, statusReadLimit)
	} else {
		row, err = n.cfg.Store.Get(ctx, key)
	}

	if err != nil {
		return RunStatus{}, err
	}

	return n.recordStatus(ctx, row)
}

func (n *Node) recordStatus(ctx context.Context, row store.Record) (RunStatus, error) {
	if len(row.Data) == statusReadLimit && row.Data[0] != indexedState {
		var err error
		row, err = n.cfg.Store.Get(ctx, row.Key)
		if err != nil {
			return RunStatus{}, err
		}
	}

	head, _, err := splitStatus(row.Data)
	if err != nil {
		return RunStatus{}, err
	}

	if head != nil {
		var h statusIndex

		if json.Unmarshal(head, &h) != nil || h.ID != row.Key.Run || h.Tenant != row.Key.Tenant || !h.State.valid() ||
			h.ItemsCompleted < 0 ||
			h.ItemsCompleted > h.ItemsTotal {
			return RunStatus{}, ErrCorruptState
		}

		return h.RunStatus, nil
	}

	s, err := n.decodeState(row)
	if err != nil {
		return RunStatus{}, err
	}

	return s.runStatus(), nil
}

func (state Status) valid() bool {
	switch state {
	case Accepted, Running, Reconciling, Cancelling, Compensating, RequiresAttention:
		return true
	default:
		return state.Terminal()
	}
}

func (s *runState) runStatus() RunStatus {
	v := s.Snapshot
	status := RunStatus{
		State:                 v.State,
		Sequence:              v.Sequence,
		UpdatedAt:             v.UpdatedAt,
		Code:                  v.Code,
		CancellationRequested: v.CancellationRequested,
	}

	for _, spec := range s.Manifest.Nodes {
		if !spec.Each || spec.After {
			continue
		}

		id := spec.ID

		if s.Control == nil {
			if g, ok := s.Groups[id]; ok {
				status.addGroup(g, phase(v.Steps[id].State))
			}

			continue
		}

		// Local projections may already have been removed for storage.
		if t := s.Tasks[id]; t != nil {
			if t.Pages != nil {
				status.addGroup(t.Pages.Progress, t.Phase)
			}

			for _, child := range t.Children {
				status.addItem(s.Tasks[child].Phase, t.Pages != nil)
			}

			continue
		}

		o := s.Control.Global[id]

		if o.Items != nil {
			status.addGroup(*o.Items, o.Phase)
		}

		for _, child := range o.Children {
			status.addItem(child.Phase, o.Items != nil)
		}
	}

	if s.Control == nil {
		// The origin receives only the current window plus aggregate counts.
		for id, step := range v.Steps {
			parent, _, item := strings.Cut(id, "/item/")

			if item && !step.AfterSuccess {
				_, paged := s.Groups[parent]
				status.addItem(phase(step.State), paged)
			}
		}
	}

	return status
}

func (v *RunStatus) addGroup(g itemProgress, p phase) {
	v.ItemsTotal += g.Total
	if p.terminal() {
		v.ItemsCompleted += g.Total
	} else {
		v.ItemsCompleted += g.Done
	}
}

func (v *RunStatus) addItem(p phase, paged bool) {
	if !paged {
		v.ItemsTotal++
	}

	if p.terminal() {
		v.ItemsCompleted++
	}
}

// Large roots carry a separately checksummed projection. The prefix
// includes its own length so normal reads can skip decoding it.
const (
	statusReadLimit       = 16 << 10
	indexedState     byte = 2
	statusHeaderSize      = 7 // tag, uint16 length, CRC32
)

type statusIndex struct {
	ID     string
	Tenant string

	RunStatus
}

func (s *runState) statusHeader() ([]byte, error) {
	return encodeStatus(s.ID, s.Tenant, s.runStatus())
}

func encodeStatus(id, tenant string, status RunStatus) ([]byte, error) {
	raw, err := json.Marshal(statusIndex{ID: id, Tenant: tenant, RunStatus: status})
	if err != nil {
		return nil, err
	}

	if len(raw)+statusHeaderSize >= statusReadLimit {
		return nil, ErrCorruptState
	}

	head := make([]byte, statusHeaderSize, statusHeaderSize+len(raw))
	head[0] = indexedState
	binary.BigEndian.PutUint16(head[1:], uint16(len(raw)))
	binary.BigEndian.PutUint32(head[3:], crc32.ChecksumIEEE(raw))

	return append(head, raw...), nil
}

func splitStatus(data []byte) ([]byte, []byte, error) {
	if len(data) == 0 || data[0] != indexedState {
		return nil, data, nil
	}

	if len(data) < statusHeaderSize {
		return nil, nil, ErrCorruptState
	}

	end := statusHeaderSize + int(binary.BigEndian.Uint16(data[1:]))

	if end >= len(data) || end >= statusReadLimit {
		return nil, nil, ErrCorruptState
	}

	raw := data[statusHeaderSize:end]

	if binary.BigEndian.Uint32(data[3:]) != crc32.ChecksumIEEE(raw) {
		return nil, nil, ErrCorruptState
	}

	return raw, data[end:], nil
}
