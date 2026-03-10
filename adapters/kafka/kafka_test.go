package kafka

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestConfigAndTopicValidation(t *testing.T) {
	for _, cfg := range []Config{{}, {Namespace: "test"}, {Namespace: "bad/topic", Brokers: []string{"localhost:9092"}}} {
		if tr, err := New(cfg); err == nil {
			tr.Close()

			t.Fatal("invalid config accepted")
		}
	}

	if _, err := Topic("test", "bad/topic"); err == nil {
		t.Fatal("invalid service")
	}

	if got, err := Topic("test", "receipts"); err != nil || got != "relay.4.test.receipts" {
		t.Fatal(got, err)
	}
}

// This test needs a disposable Kafka broker with automatic topic creation.
// It tests transport acceptance/commit, NOT broker failover or exactly-once I/O.
func TestKafkaTransportAcceptance(t *testing.T) {
	brokers := os.Getenv("KAFKA_BROKERS")

	if brokers == "" {
		t.Skip("KAFKA_BROKERS required")
	}

	tr, err := New(
		Config{
			Namespace: fmt.Sprintf("test%d", time.Now().UnixNano()),
			Brokers:   strings.Split(brokers, ","),
			Options:   []kgo.Opt{kgo.AllowAutoTopicCreation()},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	defer tr.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	accepted := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- tr.Consume(ctx, "worker", func(_ context.Context, body []byte) error {
			select {
			case accepted <- string(body):
			default:
			}

			return nil
		})
	}()

	if err = tr.Publish(ctx, "worker", []byte("test-envelope")); err != nil {
		t.Fatal(err)
	}

	select {
	case got := <-accepted:
		if got != "test-envelope" {
			t.Fatal(got)
		}
	case err = <-done:
		t.Fatalf("consumer stopped before acceptance: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	cancel()

	select {
	case err = <-done:
		// Context cancellation may race the final offset commit. An uncommitted
		// record is redelivered; application inbox handles that duplicate.
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("consumer did not stop")
	}
}

func TestDottedRoutesAreDistinct(t *testing.T) {
	seen := map[string]bool{}

	for _, pair := range [][2]string{{"sales", "eu.payments.api"}, {"sales.eu", "payments.api"}, {"sales.eu.payments", "api"}} {
		name, err := Topic(pair[0], pair[1])

		if err != nil || name == "" || seen[name] {
			t.Fatalf("ambiguous route for %q: %q %v", pair, name, err)
		}

		seen[name] = true
	}

	if !seen["relay.5.sales.eu.payments.api"] || !seen["relay.8.sales.eu.payments.api"] {
		t.Fatalf("unexpected route names: %v", seen)
	}
}
