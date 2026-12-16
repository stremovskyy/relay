#!/usr/bin/env bash
# Source this file; one manifest for dependency/bootstrap/verification tools.
RELAY_EXTERNAL_MODULES=(
  adapters/asynq adapters/kafka adapters/sql adapters/gorm adapters/otel
  integration/sql examples/infra examples/distributed examples/genesis examples/prism examples/virtualcpu
)
