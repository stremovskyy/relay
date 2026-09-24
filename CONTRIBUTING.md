# Contributing

Use Go 1.26+, Bash, Make, Python 3.9+ and a C compiler. The core also
supports Go 1.23. The [testing guide](docs/TESTING.md) covers SQLite,
Docker Compose and the integration services.

## Where changes belong

- Keep the root module independent of transports and third-party packages.
  Each adapter has its own module, as do `examples` and `integration/sql`.
- Define dependencies in the plan and perform I/O in handlers. The final
  service decides completion and recovery. A failed `AfterSuccess` action
  must leave the main result intact.
- Commit the inbox, journal and outbox together. In [SQL callbacks](docs/LOCAL_SQL.md),
  use only the supplied transaction, propagate errors and let Relay commit.
  Keep network calls and nested managed operations outside the callback.
- Record intent before calling a provider. If the outcome is unknown,
  [resolve it](docs/EFFECTS.md) with the original `Invocation.Key`.
- Use [payment](examples/payment/README.md) and [workspace](examples/workspace/README.md)
  to exercise the same API in different services. Examples use MySQL and
  Redis. The [worker](examples/internal/local/worker.go) creates the Asynq
  client and server. `Node.Serve` manages the server lifecycle. Keep test
  doubles in tests.

## Checks

1. After editing the [annotated contracts](docs/API.md#optional-code-generation)
   in Payment or Workspace, run `make generate` and commit the bindings with
   the contracts. Quickstart uses plain Go.
2. Test failure, duplicate delivery and restart. For journal or routing
   changes, verify [recovery of pending runs](docs/OPERATIONS.md#deployment-versions).
3. Run `make check` for core tests, lint, generation checks and compilation
   of the nested modules. `go test ./...` at the root skips nested modules.
   Review dependency and checksum changes separately.
4. Run `make external` with [disposable services](docs/TESTING.md#external-modules).
   For example changes, also run `make quickstart`, then follow
   [setup](examples/README.md#setup) and run `make examples`.

Keep credentials, private keys, customer data and local logs out of commits.
Report [security issues](SECURITY.md) privately. See the [release checklist](docs/RELEASING.md)
for publication requirements.
