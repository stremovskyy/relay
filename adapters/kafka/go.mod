module github.com/stremovskyy/relay/adapters/kafka

go 1.26.0

require (
	github.com/stremovskyy/relay v0.1.0-rc.3
	github.com/twmb/franz-go v1.22.1
)

require (
	github.com/klauspost/compress v1.20.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.30 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.14.0 // indirect
)

replace github.com/stremovskyy/relay => ../..
