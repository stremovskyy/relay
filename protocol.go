package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"strings"

	"github.com/stremovskyy/relay/internal/routing"
	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store"
)

const protocolVersion = 2

type message struct {
	Part      int               `json:"part,omitempty"`
	Trace     map[string]string `json:"trace,omitempty"`
	Protocol  int               `json:"protocol"`
	ID        string            `json:"id"`
	Kind      string            `json:"kind"`
	Namespace string            `json:"namespace"`
	Source    string            `json:"source"`
	Target    string            `json:"target"`
	Tenant    string            `json:"tenant"`
	Run       string            `json:"run"`
	Origin    string            `json:"origin"`
	Invoke    *invocation       `json:"invoke,omitempty"`
	Reply     string            `json:"reply,omitempty"`
	Ack       string            `json:"ack,omitempty"`
	Outcome   *outcome          `json:"outcome,omitempty"`
	Undo      *undoCommand      `json:"undo,omitempty"`
	Reason    string            `json:"reason,omitempty"`
}
type frame struct {
	Body json.RawMessage `json:"body"`
	Seal security.Seal   `json:"seal"`
}

func (n *Node) enqueue(s *runState, target, kind string, now int64, fill func(*message)) {
	s.MessageSequence++
	m := message{
		Trace:     traceHeaders(s.Trace),
		Protocol:  protocolVersion,
		ID:        n.cfg.Service + ":" + strconv.FormatUint(s.MessageSequence, 10),
		Kind:      kind,
		Namespace: n.cfg.Namespace,
		Source:    n.cfg.Service,
		Target:    target,
		Tenant:    s.Tenant,
		Run:       s.ID,
		Origin:    s.Origin,
	}

	if fill != nil {
		fill(&m)
	}

	if s.Part != 0 {
		m.Part = s.Part
		m.ID += ":" + strconv.Itoa(s.Part)
	}

	s.Outbox[m.ID] = &outbound{Message: m, NextAt: now}
}

func (n *Node) pack(m message) ([]byte, error) {
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}

	var seal security.Seal

	if n.cfg.Auth != nil {
		seal, err = n.cfg.Auth.Sign(n.cfg.Service, raw)
		if err != nil {
			return nil, err
		}
	}

	body, err := json.Marshal(frame{Body: raw, Seal: seal})

	if err == nil && len(body) > n.cfg.MaxMessageBytes {
		return nil, errors.New("relay: message size exceeds configured limit")
	}

	return body, err
}

func (n *Node) unpack(body []byte) (message, error) {
	var m message
	var f frame

	if len(body) > n.cfg.MaxMessageBytes {
		return m, ErrUnauthorized
	}

	if err := json.Unmarshal(body, &f); err != nil {
		return m, ErrUnauthorized
	}

	dec := json.NewDecoder(bytes.NewReader(f.Body))
	dec.DisallowUnknownFields()

	if err := dec.Decode(&m); err != nil {
		return m, ErrUnauthorized
	}

	if n.cfg.Auth != nil {
		if err := n.cfg.Auth.Verify(m.Source, f.Body, f.Seal); err != nil {
			return m, ErrUnauthorized
		}
	} else if !n.cfg.UnsafeDevelopment {
		return m, ErrUnauthorized
	}

	if m.Protocol != protocolVersion || m.Namespace != n.cfg.Namespace || m.Target != n.cfg.Service ||
		!routing.ValidIdentifier(m.Source) ||
		!routing.ValidIdentifier(m.Origin) ||
		m.Tenant == "" ||
		len(m.Tenant) > 128 ||
		len(m.Run) != 64 ||
		len(m.ID) > 256 ||
		m.ID == "" {
		return m, ErrUnauthorized
	}

	if m.Part < 0 || m.Part >= maxParts || (m.Part != 0 && m.Kind != "report" && m.Kind != "ack") ||
		!digestPattern.MatchString(m.Run) ||
		m.Source == m.Target ||
		(m.Source != m.Origin && m.Target != m.Origin) ||
		(m.Kind != "ack" && !strings.HasPrefix(m.ID, m.Source+":")) {
		return m, ErrUnauthorized
	}

	return m, nil
}

// Receive durably accepts a command before acknowledging ownership. Lost ACKs
// are safe: the sender retains its outbox and retries the same message ID.
func (n *Node) Receive(ctx context.Context, body []byte) error {
	if n.clientOnly {
		return ErrClientOnly
	}

	m, err := n.unpack(body)
	if err != nil {
		return err
	}

	raw, _ := json.Marshal(m)
	hash := digest(raw)
	part := 0

	if m.Kind == "ack" {
		part = m.Part
	}

	receipt, err := n.receivePart(ctx, m, hash, part, false)

	if m.Kind == "ack" && errors.Is(err, store.ErrNotFound) {
		return nil
	}

	if err != nil {
		return err
	}

	if m.Kind == "ack" {
		return nil
	}

	if receipt.parts > 1 {
		if err := n.acceptParts(ctx, m, hash, receipt.parts, receipt.stopped); err != nil {
			return err
		}
	}

	// Read-only batches usually reply before the first redelivery. The
	// caller can retire the invocation once all items have reported.
	// A duplicate still gets an explicit ACK even if handlers are slow.
	if !receipt.duplicate && n.worker.Load() != nil && m.Kind == "invoke" && m.Invoke != nil &&
		len(m.Invoke.Batch) > 0 &&
		m.Invoke.Operation.ReadOnly {
		return nil
	}

	ack := message{
		Part:      m.Part,
		Protocol:  protocolVersion,
		ID:        "ack/" + m.ID,
		Kind:      "ack",
		Namespace: n.cfg.Namespace,
		Source:    n.cfg.Service,
		Target:    m.Source,
		Tenant:    m.Tenant,
		Run:       m.Run,
		Origin:    m.Origin,
		Ack:       m.ID,
	}
	wire, err := n.pack(ack)
	if err != nil {
		return err
	}

	// ACK itself has no outbox: retrying the original elicits it again.
	if err = n.cfg.Transport.Publish(ctx, ack.Target, wire); err != nil {
		return err
	}

	return nil
}

type receipt struct {
	parts              int
	stopped, duplicate bool
}

func (n *Node) receivePart(ctx context.Context, m message, hash string, part int, stopped bool) (receipt, error) {
	key := n.key(m.Tenant, partID(m.Run, part))
	var result receipt
	var init func(int64) *runState

	// A stop may overtake its invocation. Persist it as a fence. Replies,
	// compensations and ACKs can only refer to an existing journal entry.
	if m.Source == m.Origin && (m.Kind == "invoke" || m.Kind == "stop") {
		init = func(now int64) *runState {
			s := newState(m.Run, m.Tenant, m.Origin, now)
			s.Trace = traceHeaders(m.Trace)
			s.Part = part
			s.Stopping = stopped

			return s
		}
	}

	err := n.updateAndPublish(ctx, key, init, func(s *runState, tx store.Transaction) error {
		if s.ID != m.Run || s.Part != part || s.Origin != m.Origin {
			return ErrConflict
		}

		if m.Kind == "ack" {
			if m.Ack == "" {
				return ErrUnauthorized
			}

			if pending := s.Outbox[m.Ack]; pending != nil {
				if pending.Message.Target != m.Source {
					return ErrUnauthorized
				}

				delete(s.Outbox, m.Ack)

				return nil
			}

			return errUnchanged
		}

		if old, seen := s.Inbox[m.ID]; seen {
			if old != hash {
				return ErrConflict
			}

			result.duplicate = true
		} else {
			if err := n.accept(s, m, tx.Now().UnixMilli()); err != nil {
				return err
			}

			s.Inbox[m.ID] = hash
		}
		result.parts = s.parts(m)
		result.stopped = s.Stopping

		if result.duplicate {
			return errUnchanged
		}

		return nil
	})

	return result, err
}

func setOutcome(dest map[string]outcome, o outcome) {
	old, ok := dest[o.Node]

	if ok && (old.Revision >= o.Revision || old.Phase.terminal()) {
		return
	}

	dest[o.Node] = o
}

func (n *Node) accept(s *runState, m message, now int64) error {
	if s.Control != nil {
		if n.definition(s.Manifest.Hash) == nil {
			return ErrUnsupported
		}

		return n.acceptReport(s, m, now)
	}

	switch m.Kind {
	case "invoke":
		return n.acceptInvocation(s, m, now)

	case "stop":
		s.Stopping = true
		s.StopReason = m.Reason

		return nil

	case "undo":
		if m.Undo == nil {
			return ErrUnauthorized
		}

		op, ok := s.operation(m.Undo.Node)

		if !ok || !op.Reversible {
			return ErrUnauthorized
		}

		return n.acceptUndo(s, *m.Undo, now)

	default:
		return ErrUnauthorized
	}
}

func (n *Node) claimMessages(s *runState, now int64) []message {
	var ids []string

	for id, out := range s.Outbox {
		if out.NextAt <= now {
			ids = append(ids, id)
		}
	}

	sort.Strings(ids)
	var batch []message

	for _, id := range ids[:min(32, len(ids))] {
		out := s.Outbox[id]
		out.Attempts++
		out.NextAt = now + n.cfg.retryPolicy(nil).backoff(out.Attempts, id).Milliseconds()
		batch = append(batch, out.Message)
	}

	return batch
}

func (n *Node) publish(ctx context.Context, batch []message) error {
	var errs []error

	for _, m := range batch {
		raw, e := n.pack(m)
		if e == nil {
			e = n.cfg.Transport.Publish(ctx, m.Target, raw)
		}

		if e != nil {
			errs = append(errs, e)
		}
	}

	return errors.Join(errs...)
}
