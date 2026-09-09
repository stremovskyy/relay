// Package kafka delivers Relay envelopes over a topic per service.
// The application provisions topics, replication and ACLs.
package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/internal/routing"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Config selects the namespace, brokers and additional Kafka client options.
type Config struct {
	Namespace string
	Brokers   []string
	// Options typically supplies TLS/SASL and client metrics. Group, topics,
	// auto-commit and producer acknowledgement safety are controlled below.
	Options []kgo.Opt
}

// Transport publishes Relay envelopes and consumes the topic for a service.
type Transport struct {
	cfg      Config
	producer *kgo.Client
}

// New creates a producer. Call [Transport.Close] after the worker has stopped.
func New(cfg Config) (*Transport, error) {
	if !routing.ValidIdentifier(cfg.Namespace) || len(cfg.Brokers) == 0 {
		return nil, errors.New("relay/kafka: namespace and brokers required")
	}

	opts := append([]kgo.Opt{}, cfg.Options...)
	opts = append(opts, kgo.SeedBrokers(cfg.Brokers...), kgo.RequiredAcks(kgo.AllISRAcks()))
	producer, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}

	return &Transport{cfg: cfg, producer: producer}, nil
}

// Topic returns the exact name to provision for a service.
func Topic(namespace, service string) (string, error) {
	if !routing.ValidIdentifier(namespace) || !routing.ValidIdentifier(service) {
		return "", errors.New("relay/kafka: invalid namespace or service")
	}

	return routing.Name(namespace, service), nil
}

func (t *Transport) Publish(ctx context.Context, service string, body []byte) error {
	topic, err := Topic(t.cfg.Namespace, service)
	if err != nil {
		return err
	}

	return t.producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: body}).FirstErr()
}

func (t *Transport) Consume(ctx context.Context, service string, accept func(context.Context, []byte) error) error {
	topic, err := Topic(t.cfg.Namespace, service)
	if err != nil {
		return err
	}

	if accept == nil {
		return errors.New("relay/kafka: nil accept")
	}

	opts := append([]kgo.Opt{}, t.cfg.Options...)
	opts = append(
		opts,
		kgo.SeedBrokers(t.cfg.Brokers...),
		kgo.ConsumerGroup(topic+".workers"),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}

	defer client.Close()

	for ctx.Err() == nil {
		// Poll only available records, without waiting for a full batch.
		// Keep the assignment until all accepted offsets are committed.
		fetched := client.PollRecords(ctx, 32)

		if ctx.Err() != nil {
			client.AllowRebalance()

			return nil
		}

		if es := fetched.Errors(); len(es) > 0 {
			client.AllowRebalance()

			return fmt.Errorf("relay/kafka: fetch: %w", es[0].Err)
		}

		records := fetched.Records()
		var deliveryErr error

		for i, record := range records {
			if ctx.Err() != nil {
				client.AllowRebalance()

				return nil
			}

			if err := accept(ctx, record.Value); err != nil {
				// Commit only the accepted prefix. Never skip a failed
				// record, even when the poll spans multiple partitions.
				records = records[:i]
				deliveryErr = fmt.Errorf("relay/kafka: delivery not accepted: %w", err)
				break
			}
		}

		var commitErr error

		if len(records) != 0 {
			commitErr = client.CommitRecords(ctx, records...)
		}

		client.AllowRebalance()

		if err := errors.Join(deliveryErr, commitErr); err != nil {
			return err
		}
	}

	return nil
}

// Close releases the producer. The consumer is closed when Consume returns.
func (t *Transport) Close() { t.producer.Close() }

var _ relay.Transport = (*Transport)(nil)
