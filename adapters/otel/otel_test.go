package otel

import (
	"context"
	"testing"

	"github.com/stremovskyy/relay"
	"go.opentelemetry.io/otel/baggage"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

func TestNoopInstrumentation(t *testing.T) {
	if _, err := New(nil, nil); err == nil {
		t.Fatal("nil instrumentation accepted")
	}

	o, err := New(tracenoop.NewTracerProvider().Tracer("test"), metricnoop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}

	ctx, finish := o.Attempt(
		context.Background(),
		relay.AttemptInfo{Service: "worker", Workflow: "test", Version: "v1"},
	)
	if ctx == nil {
		t.Fatal("nil context")
	}

	finish(relay.Retry("try_again", 0))
}

func TestPropagationDoesNotLeakBaggage(t *testing.T) {
	span := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), span)
	member, err := baggage.NewMember("private-user-id", "example")
	if err != nil {
		t.Fatal(err)
	}

	bag, err := baggage.New(member)
	if err != nil {
		t.Fatal(err)
	}

	ctx = baggage.ContextWithBaggage(ctx, bag)
	headers := (Propagation{}).Inject(ctx)

	if headers["baggage"] != "" || headers["traceparent"] == "" {
		t.Fatal(headers)
	}

	restored := (Propagation{}).Extract(context.Background(), headers)

	if trace.SpanContextFromContext(restored).TraceID() != span.TraceID() {
		t.Fatal("trace lost")
	}

	if baggage.FromContext(restored).Len() != 0 {
		t.Fatal("baggage leaked")
	}
}
