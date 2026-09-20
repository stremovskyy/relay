# Receive a callback

The [approval handler](main.go) calls `Await`. The client calls `Signal`
twice with the same approval. Relay stores it once, even if the first
delivery arrives before the handler starts waiting.

```sh
make demo-webhook
# APPROVED
```

Run from the [repository root](../README.md). The demo calls `Signal`
directly. In an HTTP handler, authenticate the sender and authorize the
tenant and run first. A second event with a different key or JSON value
under the same signal name returns `relay.ErrConflict`.

See [signal deadlines](../../docs/RECOVERY.md#signal-deadlines) for late callbacks.
