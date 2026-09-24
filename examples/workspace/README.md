# Create a workspace

Storage and search both depend on the workspace draft ID. The
[plan](contracts/plan.go) lets them run in parallel and activates
the workspace once both results are available.

```sh
make demo-workspace
# Active workspace <id>
```

The [handlers](services/services.go) use a [MySQL store](mysql/store.go)
backed by the [workspace tables](schema.sql). Activation and workflow
completion commit in one transaction. If setup fails, each compensating
action checks ownership before deleting a resource.

For repeated runs, follow [local setup](../README.md#setup).

`AfterSuccess` writes the welcome message separately. The example keeps its
workers alive for this step after `Wait` returns the active workspace.

## Generate bindings

The [interfaces](contracts/contracts.go) declare the services and their
compensators. `//relay:plan Create Request Active` adds the `CreatePlan`
used by the [workflow](contracts/plan.go). Its `Activate` method joins
the draft, storage and search results in a single typed call.

The [generated file](contracts/relay_gen.go) is checked in. After editing
the interfaces, run `make generate` from the repository root. For a plan
written entirely by hand, see [Quickstart](../quickstart/contracts/plan.go).
