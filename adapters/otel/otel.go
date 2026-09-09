// Package otel adds attempt spans and bounded-cardinality metrics. The hosting
// service owns exporters, SDK setup, sampling and shutdown.
package otel

import (
	"context"
	"errors"
	"time"

	"github.com/stremovskyy/relay"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Observer records a span, a count and a duration for each handler attempt.
type Observer struct {
	tracer   trace.Tracer
	count    metric.Int64Counter
	duration metric.Float64Histogram
}

// New creates a Relay observer using the application’s tracer and meter.
func New(tracer trace.Tracer, meter metric.Meter) (*Observer, error) {
	if tracer == nil || meter == nil {
		return nil, errors.New("relay/otel: tracer and meter required")
	}

	count, err := meter.Int64Counter("relay.attempts")
	if err != nil {
		return nil, err
	}

	duration, err := meter.Float64Histogram("relay.attempt.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}

	return &Observer{tracer: tracer, count: count, duration: duration}, nil
}

func (o *Observer) Attempt(ctx context.Context, in relay.AttemptInfo) (context.Context, func(error)) {
	attrs := []attribute.KeyValue{
		attribute.String("relay.service", in.Service),
		attribute.String("relay.workflow", in.Workflow),
		attribute.String("relay.version", in.Version),
		attribute.Bool("relay.compensation", in.Compensation),
	}
	spanAttrs := append(
		append([]attribute.KeyValue{}, attrs...),
		attribute.String("relay.run_id", in.Run),
		attribute.String("relay.step", in.Step),
		attribute.Int("relay.attempt", in.Attempt),
	)
	ctx, span := o.tracer.Start(
		ctx,
		"relay.attempt",
		trace.WithAttributes(spanAttrs...),
		trace.WithSpanKind(trace.SpanKindConsumer),
	)
	began := time.Now()

	return ctx, func(err error) {
		result := "succeeded"

		if err != nil {
			result = "error"
			code := "execution_error"
			var failure *relay.Failure

			if errors.As(err, &failure) {
				code = failure.Code
			}

			span.SetStatus(codes.Error, code)
		}

		labels := append(attrs, attribute.String("relay.result", result))
		o.count.Add(ctx, 1, metric.WithAttributes(labels...))
		o.duration.Record(ctx, time.Since(began).Seconds(), metric.WithAttributes(labels...))
		span.End()
	}
}

// Propagation forwards traceparent and tracestate. It drops baggage
// because it can contain personal data or credentials.
type Propagation struct{}

func (Propagation) Inject(ctx context.Context) map[string]string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)

	return map[string]string(carrier)
}

func (Propagation) Extract(ctx context.Context, headers map[string]string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(headers))
}

var (
	_ relay.Observer    = (*Observer)(nil)
	_ relay.Propagation = Propagation{}
)
