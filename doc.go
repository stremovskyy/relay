// Package relay runs typed workflows across services.
//
// Declare operations with [Op] and connect their results with [CallTask]
// inside a [Define] plan. Bind local handlers with [Bind] and [Provide].
// Start a worker with [New] and [Node.Serve]. An API process can use
// [NewClient] on the same journal to submit work with [Start] and read
// the result with [Run.Wait] or check progress with [Run.Status].
//
// Each service records its progress and retries outgoing messages until
// the receiver acknowledges them. The service running the final step
// decides completion, cancellation and recovery.
//
// A handler may run again after a crash. Use [Effect] for provider calls
// and [Local] or [BindAtomic] for SQL writes. Relay reuses saved results
// and calls [Adapter.Resolve] for uncertain provider outcomes. Direct I/O
// in a handler can repeat on every attempt.
package relay

// Version is the module version without the leading v.
const Version = "0.1.0-rc.3"
