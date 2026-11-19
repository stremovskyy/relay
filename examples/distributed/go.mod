module github.com/stremovskyy/relay/examples/distributed

go 1.26.0

require github.com/stremovskyy/relay v0.1.0-rc.3

require (
	github.com/go-sql-driver/mysql v1.10.1 // indirect
	github.com/hibiken/asynq v0.26.0 // indirect
	github.com/redis/go-redis/v9 v9.14.1 // indirect
	github.com/stremovskyy/relay/adapters/asynq v0.1.0-rc.3 // indirect
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dgryski/go-rendezvous v0.0.0-20200823014737-9f7001d12a5f // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/robfig/cron/v3 v3.0.1 // indirect
	github.com/spf13/cast v1.10.0 // indirect
	github.com/stremovskyy/relay/examples/infra v0.0.0
	golang.org/x/sys v0.44.0 // indirect
	golang.org/x/time v0.14.0 // indirect
	google.golang.org/protobuf v1.36.10 // indirect
)

replace github.com/stremovskyy/relay => ../..

replace github.com/stremovskyy/relay/adapters/asynq => ../../adapters/asynq

replace github.com/stremovskyy/relay/examples/infra => ../infra
