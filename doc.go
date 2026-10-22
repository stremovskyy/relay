// Package relay runs typed workflows across services.
//
// Declare operations with [Op]. Connect [Operation.Each] and [Operation.Call]
// with [Pipe] for a sequence, or use [Define] for a dependency graph.
// Bind local handlers with [Bind] and [NewService].
// Construct a worker with [NewNode] and run it with [Node.Serve] or
// [Node.ServeAsync]. An API process can use [NewClient] on the same journal.
//
// Use [Workflow.On] and [WorkflowClient.ForTenant] to scope requests.
// [WorkflowClient.Submit] reopens a run by key. [WorkflowClient.SubmitNew]
// creates a fresh run. [Run.Wait] returns the result and [Run.Status] reports progress.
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
