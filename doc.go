// Package relay implements durable, typed business operations across services.
//
// A workflow is a validated data-dependency graph, not a distributed SQL
// transaction. Each service persists its own progress and hands work to the
// next service through an acknowledged outbox. There is no mandatory central
// coordinator process. The final service owns completion, cancellation, and
// recovery decisions for that particular run.
//
// Handlers return values and errors; they never call Next, Done, or Commit.
// External effects must use Effect with an explicitly implemented resolver.
// Local SQL effects must use Local or an atomic handler. Ordinary errors never
// authorize blind re-execution of an external operation.
//
// Plans are immutable and versioned. Business handlers are replayed locally
// after a crash; journaled effects return their persisted results. Direct,
// unjournaled I/O inside managed handlers is outside Relay's guarantees.
package relay

// Version identifies this source build without the leading v of a Go module tag.
const Version = "0.1.0-rc.3"
