# Contributing

Use Go 1.26+, Bash, Make, Python 3.9+ and a C compiler. The core also
supports Go 1.23. The [testing guide](docs/TESTING.md) covers SQLite
and the integration services.

## Where changes belong

- Keep the `relay` package independent of concrete transports and stores.
  The memory adapter is part of the root module. Third-party adapters,
  SQL integration tests, the [distributed example](examples/distributed/README.md)
  and [Genesis](examples/genesis/README.md) have separate modules. Keep
  shared Docker and worker setup in [examples/infra](examples/infra).
- Define dependencies in the plan and perform I/O in handlers. The final
  service decides completion and recovery. A failed `AfterSuccess` action
  must leave the main result intact.
- Commit the inbox, journal and outbox together. In [SQL callbacks](docs/LOCAL_SQL.md),
  use only the supplied transaction, propagate errors and let Relay commit.
  Keep network calls and nested managed operations outside the callback.
- Record intent before calling a provider. If the outcome is unknown,
  [resolve it](docs/EFFECTS.md) with the original `Invocation.Key`.
- Keep [Quickstart](examples/quickstart/main.go) self-contained. Show the
  handlers, workflow and worker in one file with fixed input.

## Checks

1. Test failure, duplicate delivery and restart. For journal or routing
   changes, verify [recovery of pending runs](docs/OPERATIONS.md#deployment-versions).
2. Run `make check` for core tests, Quickstart, lint and compilation of the
   nested modules. `go test ./...` at the root skips nested modules.
   Review dependency and checksum changes separately.
3. Run `make external` with [disposable services](docs/TESTING.md#external-modules).
   For generator or module changes, run `make check-consumer`.

Keep credentials, private keys, customer data and local logs out of commits.
Report [security issues](SECURITY.md) privately. See the [release checklist](docs/RELEASING.md)
for publication requirements.
