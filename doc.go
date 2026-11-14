// Package relay runs typed workflows across services.
//
// Pass a handler to [NewOperation] to infer the operation types. [Func]
// adapts a plain Go function. For shared contracts, pass the service name
// and use [Operation.On] to attach a worker. [Operation.Bind], [Operation.BindFunc]
// and [Operation.BindAtomic] register local handlers and return the operation.
// Chain [Operation.ReadOnly] for operations without side effects.
// Chain [Pipeline.Each] and [Pipeline.Then] with [Pipe], or use [Define] for
// dependency graphs. [Pipeline.Build] checks the types between steps.
// Configure a worker with [NewNode] and [NodeBuilder.Build]. Use [Node.Start]
// and [Node.Stop] for background work or [Node.Serve] for a blocking worker.
// An API process can use [NewClient] on the same journal.
//
// [Register] registers a workflow and returns a typed [WorkflowClient].
// Scope the client with [WorkflowClient.ForTenant] and set the input with
// [WorkflowClient.WithInput]. [Submission.Submit] starts a fresh run unless
// you supply an idempotency key with [WorkflowClient.WithKey]. [Run.Wait]
// returns the result and [Run.Status] reports progress.
//
// Each service records its progress and retries outgoing messages until
// the receiver acknowledges them. Only the caller registers the workflow
// and decides completion, cancellation and recovery. Providers bind their
// operations and receive resolved arguments through the transport.
//
// A handler may run again after a crash. Use [Effect] for provider calls
// and [Local] or [Operation.BindAtomic] for SQL writes. Relay reuses saved results
// and calls [Adapter.Resolve] for uncertain provider outcomes. Direct I/O
// in a handler can repeat on every attempt.
package relay

// Version is the module version without the leading v.
const Version = "0.1.0-rc.3"
