// Package asynq delivers Relay envelopes through github.com/hibiken/asynq.
// The Asynq handler durably accepts an envelope; Relay executes business work
// from its journal. Redis is a broker, not the business transaction journal.
package asynq

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync/atomic"
	"time"

	aq "github.com/hibiken/asynq"
	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/internal/routing"
)

const TaskType = "relay.envelope.v1"

var identity = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,63}$`)

type Config struct {
	Namespace       string
	Service         string
	DeliveryTimeout time.Duration
}

type Transport struct {
	client   *aq.Client
	server   *aq.Server
	cfg      Config
	consumed atomic.Bool
}

// NewWithServer binds a native Asynq client and server to one Relay service.
// Configure Redis/TLS, queue priorities, concurrency and logging with Asynq.
// Node.Serve owns Start/Shutdown of the supplied server; do not also call Run
// or Start. The caller owns the client and closes it after Node.Serve returns.
// A supplied server is single-use, matching Asynq's lifecycle.
func NewWithServer(client *aq.Client, server *aq.Server, cfg Config) (*Transport, error) {
	if client == nil || server == nil {
		return nil, errors.New("relay/asynq: native client and server required")
	}

	if _, err := Queue(cfg.Namespace, cfg.Service); err != nil {
		return nil, err
	}

	if cfg.DeliveryTimeout < 0 {
		return nil, errors.New("relay/asynq: negative delivery timeout")
	}

	if cfg.DeliveryTimeout == 0 {
		cfg.DeliveryTimeout = 15 * time.Second
	}

	return &Transport{client: client, server: server, cfg: cfg}, nil
}

// Queue returns the broker queue for a service. Use it in native asynq.Config.
func Queue(namespace, service string) (string, error) {
	if !identity.MatchString(namespace) || !identity.MatchString(service) {
		return "", errors.New("relay/asynq: invalid namespace or service")
	}

	return routing.Name(namespace, service), nil
}

func (t *Transport) Publish(ctx context.Context, service string, body []byte) error {
	queue, err := Queue(t.cfg.Namespace, service)
	if err != nil {
		return err
	}

	// No Unique/TaskID: broker archival must not prevent application redelivery.
	_, err = t.client.EnqueueContext(ctx, aq.NewTask(TaskType, body),
		aq.Queue(queue), aq.Timeout(t.cfg.DeliveryTimeout), aq.MaxRetry(10))

	return err
}

// Handler acknowledges only after accept commits. Infrastructure errors retry;
// an unauthenticated envelope is archived without repeated unauthorized work.
func Handler(accept func(context.Context, []byte) error) (aq.Handler, error) {
	if accept == nil {
		return nil, errors.New("relay/asynq: nil receiver")
	}

	return aq.HandlerFunc(func(ctx context.Context, task *aq.Task) error {
		if task == nil || task.Type() != TaskType {
			return fmt.Errorf("relay/asynq: unexpected task: %w", aq.SkipRetry)
		}

		err := accept(ctx, task.Payload())

		if errors.Is(err, relay.ErrUnauthorized) {
			return fmt.Errorf("relay/asynq: unauthorized envelope: %w", aq.SkipRetry)
		}

		return err
	}), nil
}

func (t *Transport) Consume(ctx context.Context, service string, accept func(context.Context, []byte) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if service != t.cfg.Service {
		return errors.New("relay/asynq: supplied server belongs to a different service")
	}

	handler, err := Handler(accept)
	if err != nil {
		return err
	}

	if !t.consumed.CompareAndSwap(false, true) {
		return errors.New("relay/asynq: supplied server already used")
	}

	if err = t.server.Start(handler); err != nil {
		return err
	}

	<-ctx.Done()
	t.server.Shutdown()

	return nil
}

var _ relay.Transport = (*Transport)(nil)
