package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/stremovskyy/relay/internal/routing"
	"github.com/stremovskyy/relay/security"
	"github.com/stremovskyy/relay/store"
)

type message struct {
	Trace     map[string]string       `json:"trace,omitempty"`
	Protocol  int                     `json:"protocol"`
	ID        string                  `json:"id"`
	Kind      string                  `json:"kind"`
	Namespace string                  `json:"namespace"`
	Source    string                  `json:"source"`
	Target    string                  `json:"target"`
	Tenant    string                  `json:"tenant"`
	Run       string                  `json:"run"`
	Origin    string                  `json:"origin"`
	PlanHash  string                  `json:"plan_hash"`
	InputHash string                  `json:"input_hash"`
	Input     json.RawMessage         `json:"input,omitempty"`
	Ack       string                  `json:"ack,omitempty"`
	Outcome   *outcome                `json:"outcome,omitempty"`
	Outcomes  []outcome               `json:"outcomes,omitempty"`
	Undo      *undoCommand            `json:"undo,omitempty"`
	Groups    map[string]itemProgress `json:"groups,omitempty"`
	Status    *Snapshot               `json:"status,omitempty"`
	Reason    string                  `json:"reason,omitempty"`
}
type frame struct {
	Body json.RawMessage `json:"body"`
	Seal security.Seal   `json:"seal"`
}

func (n *Node) enqueue(s *runState, target, kind string, now int64, fill func(*message)) {
	s.MessageSequence++
	m := message{
		Trace:     traceHeaders(s.Trace),
		Protocol:  1,
		ID:        n.cfg.Service + ":" + strconv.FormatUint(s.MessageSequence, 10),
		Kind:      kind,
		Namespace: n.cfg.Namespace,
		Source:    n.cfg.Service,
		Target:    target,
		Tenant:    s.Tenant,
		Run:       s.ID,
		Origin:    s.Origin,
		PlanHash:  s.Manifest.Hash,
		InputHash: s.InputHash,
	}

	if fill != nil {
		fill(&m)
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

	if m.Protocol != 1 || m.Namespace != n.cfg.Namespace || m.Target != n.cfg.Service ||
		!routing.ValidIdentifier(m.Source) ||
		!routing.ValidIdentifier(m.Origin) ||
		m.Tenant == "" ||
		len(m.Tenant) > 128 ||
		len(m.Run) != 64 ||
		len(m.ID) > 256 ||
		m.ID == "" {
		return m, ErrUnauthorized
	}

	if !digestPattern.MatchString(m.Run) || !digestPattern.MatchString(m.PlanHash) ||
		!digestPattern.MatchString(m.InputHash) ||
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

	manifest := n.definition(m.PlanHash)

	if manifest == nil {
		return fmt.Errorf("%w: unknown plan version", ErrUnsupported)
	}

	if err := n.authorize(m, *manifest); err != nil {
		return err
	}

	key := n.key(m.Tenant, m.Run)
	raw, _ := json.Marshal(m)
	hash := digest(raw)
	init := func(now int64) *runState {
		s := newState(m.Run, m.Tenant, m.Origin, *manifest, n.cfg.Service, now)
		s.InputHash = m.InputHash
		s.Trace = traceHeaders(m.Trace)

		return s
	}

	if m.Kind == "ack" {
		init = nil
	}

	err = n.update(ctx, key, init, func(s *runState, tx store.Transaction) error {
		if s.Manifest.Hash != m.PlanHash || s.Origin != m.Origin || s.InputHash != m.InputHash {
			return ErrConflict
		}

		if m.Kind == "ack" {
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

			return errUnchanged
		}

		if err := n.accept(s, m, tx.Now().UnixMilli()); err != nil {
			return err
		}

		s.Inbox[m.ID] = hash

		return nil
	})

	if m.Kind == "ack" && errors.Is(err, store.ErrNotFound) {
		return nil
	}

	if err != nil {
		return err
	}

	if m.Kind == "ack" {
		return nil
	}

	ack := message{
		Protocol:  1,
		ID:        "ack/" + m.ID,
		Kind:      "ack",
		Namespace: n.cfg.Namespace,
		Source:    n.cfg.Service,
		Target:    m.Source,
		Tenant:    m.Tenant,
		Run:       m.Run,
		Origin:    m.Origin,
		PlanHash:  m.PlanHash,
		InputHash: m.InputHash,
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

func (n *Node) authorize(m message, p Manifest) error {
	authority := p.authority()

	switch m.Kind {
	case "start":
		if m.Source != m.Origin || !contains(p.services(false), m.Target) {
			return ErrUnauthorized
		}

		if len(m.Input) > 0 && digest(m.Input) != m.InputHash {
			return ErrUnauthorized
		}

	case "dependency", "report":
		if m.Outcome == nil {
			return ErrUnauthorized
		}

		spec, ok := p.node(m.Outcome.Node)

		if !ok || spec.Operation.Service != m.Source || m.Outcome.Step != spec.ID || m.Outcome.After != spec.After {
			return ErrUnauthorized
		}

		if m.Outcome.Items != nil && (!spec.Each || !m.Outcome.Items.valid(n.progressLimit())) {
			return ErrUnauthorized
		}

		if m.Kind == "report" {
			if m.Target != authority {
				return ErrUnauthorized
			}
		} else {
			allowed := false

			for _, child := range p.Nodes {
				if child.Operation.Service == m.Target && contains(child.Dependencies, spec.ID) {
					allowed = true
				}
			}

			if !allowed || !m.Outcome.Phase.terminal() {
				return ErrUnauthorized
			}
		}

	case "stop", "status", "undo":
		if m.Source != authority {
			return ErrUnauthorized
		}

		if m.Kind == "stop" && !contains(p.services(true), m.Target) {
			return ErrUnauthorized
		}

		if m.Kind == "status" &&
			(!validGroups(m.Groups, n.progressLimit()) || m.Target != m.Origin || m.Status == nil || m.Status.Authority != authority || m.Status.ID != m.Run || m.Status.Tenant != m.Tenant) {
			return ErrUnauthorized
		}

		if m.Kind == "undo" {
			if m.Undo == nil {
				return ErrUnauthorized
			}

			spec, ok := p.node(m.Undo.Node)

			if !ok || spec.Operation.Service != m.Target || !spec.Operation.Reversible || spec.After {
				return ErrUnauthorized
			}
		}

	case "quiesced":
		if m.Target != authority || !contains(p.services(true), m.Source) {
			return ErrUnauthorized
		}

		expected := 0

		for _, spec := range p.Nodes {
			if spec.Operation.Service == m.Source && !spec.After {
				expected++
			}
		}

		if len(m.Outcomes) != expected {
			return ErrUnauthorized
		}

		seen := map[string]bool{}

		for _, o := range m.Outcomes {
			spec, ok := p.node(o.Node)

			if !ok || spec.Operation.Service != m.Source || spec.After || o.Step != o.Node || !o.Phase.terminal() ||
				seen[o.Node] || (o.Items != nil && (!spec.Each || !o.Items.valid(n.progressLimit()))) {
				return ErrUnauthorized
			}

			seen[o.Node] = true
		}

	case "undo-result":
		if m.Target != authority || m.Outcome == nil {
			return ErrUnauthorized
		}

		spec, ok := p.node(m.Outcome.Node)

		if !ok || spec.Operation.Service != m.Source || !spec.Operation.Reversible {
			return ErrUnauthorized
		}

	case "cancel":
		if m.Source != m.Origin || m.Target != authority {
			return ErrUnauthorized
		}

	case "ack":
		if m.Ack == "" {
			return ErrUnauthorized
		}

	default:
		return ErrUnauthorized
	}

	return nil
}

func setOutcome(dest map[string]outcome, o outcome) {
	old, ok := dest[o.Node]

	if ok && (old.Revision >= o.Revision || old.Phase.terminal()) {
		return
	}

	dest[o.Node] = o
}

func (n *Node) accept(s *runState, m message, now int64) error {
	switch m.Kind {
	case "start":
		if len(m.Input) > 0 {
			if len(s.Input) > 0 && !bytes.Equal(s.Input, m.Input) {
				return ErrConflict
			}

			if s.InputPage == 0 {
				s.Input = append(json.RawMessage(nil), m.Input...)
			}
		}

	case "dependency":
		setOutcome(s.Outcomes, *m.Outcome)
	case "report":
		setOutcome(s.Control.Global, *m.Outcome)

	case "status":
		if m.Status.Sequence > s.Snapshot.Sequence {
			s.Snapshot = *m.Status
			s.Groups = m.Groups
		}

	case "cancel":
		c := s.Control

		if c.Decision == "" {
			n.stop(s, "cancelled", now)
		}
		// A request is not a successful cancellation. Once the result task has
		// claimed the decision, a late request cannot reverse that decision.

	case "stop":
		s.Stopping = true
		s.StopReason = m.Reason

	case "quiesced":
		if s.Control.Decision != "stopping" {
			return nil
		}

		s.Control.Quiesced[m.Source] = true

		for _, o := range m.Outcomes {
			setOutcome(s.Control.Global, o)
		}

	case "undo":
		return n.acceptUndo(s, *m.Undo, now)
	case "undo-result":
		s.acceptUndoResult(*m.Outcome)
	}

	return nil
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
