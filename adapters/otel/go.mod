module github.com/stremovskyy/relay/adapters/otel

go 1.26.0

require (
	github.com/stremovskyy/relay v0.1.0-rc.3
	go.opentelemetry.io/otel v1.42.0
	go.opentelemetry.io/otel/metric v1.42.0
	go.opentelemetry.io/otel/trace v1.42.0
)

require github.com/cespare/xxhash/v2 v2.3.0 // indirect

replace github.com/stremovskyy/relay => ../..
