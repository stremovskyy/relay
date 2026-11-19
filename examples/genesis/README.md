# Genesis

Run a gravitational simulation of two rotating star disks. Change the number
of workers while the disks interact and watch which stars each replica
updates. The same starting conditions give the same trajectories across
block sizes and worker counts.

## Start

Use Docker Compose with `docker compose scale`, Make, Bash and Python 3.9+
on a local Docker host. From the repository root, run

```sh
make genesis
```

Open [Genesis](http://127.0.0.1:8090). Use `GENESIS_PORT=9090 make genesis`
if that port is busy. The first run builds the Go programs. The launcher
prepares temporary Ed25519 keys, using Docker if Go is unavailable.

1. The first step runs automatically. Press **Run simulation** to advance
   up to 300 more steps. Pause lets the current step finish. The button on
   the right of Play advances a single step.
2. Drag to orbit, scroll to zoom, or double-click to reset the camera.
   Switch **Color by** to **Worker**. The colors show which replica computed
   each block in the last committed step.
3. Use **+** and **−** under **Cluster** to change the caller or gravity
   count independently, from 1 to 8 per service. New workers pick up
   unclaimed work. Removing a busy worker can delay a step until its
   lease expires. An offline replica may still appear in the last step.
4. Change **Stars** or **Stars per block** and select **Apply and reset**.
   Compare the step duration and distribution with the same starting seed.
   Each reset starts a new timeline. All open tabs control the same world.

Press Ctrl+C in the terminal to remove this demo's containers, data and keys.
The journal grows with the number of steps until the demo is removed.

## One step, one workflow

The [caller](caller/main.go) owns the plan.

```go
save := relay.NewOperation[[]genesis.Result, int](service, "commit").BindAtomic(commit)
step := relay.Pipe[[]genesis.Block, int]("gravity-step").
    Each(genesis.Compute).
    Then(save).
    MustBuild()
```

- All callers share the `caller` MySQL schema. They use the simulation ID
  and step number as the idempotency key. `SubmitAtomic` marks the step in
  progress in the same transaction that accepts its workflow.
- The [gravity workers](gravity/main.go) share a separate `gravity` schema.
  They bind a [single operation](contract.go) with no workflow registration.
  Each worker computes a range of target stars against the same frozen
  positions. The default 1,000 stars produce eight blocks of at most 128.
- Redis carries signed Relay messages via Asynq. Each command references
  a [short-lived binary snapshot](cache.go) by its SHA-256 digest. This
  avoids embedding all the stars in every command. If Redis loses the
  snapshot, the caller can republish it from MySQL.
- Relay collects results in block order. The [final operation](caller/world.go)
  advances positions and velocities and commits the next frame together
  with workflow success. Late results from a previous timeline cannot
  overwrite a reset. The browser interpolates between committed frames.
- The [local launcher](../../../scripts/genesis.py) serves the dashboard on
  loopback, forwards controls to the callers and invokes Docker Compose for
  the two allowed services. No container receives the Docker socket.
  The demo is for local use. It has no account or tenant authentication.

## What to measure

The [model](model/model.go) uses direct summation, softened gravity and
a leapfrog integrator in dimensionless units. With N bodies each step
evaluates N × (N − 1) directed interactions, twice per unordered pair.
The disks have massive cores and approximate circular starting velocities.
The diffuse light, star halos and distant background are visual effects.
This is a teaching model for distributed computation.

**Duration** uses the MySQL clock from workflow acceptance to the start of
the final transaction. It includes queueing, delivery, computation and
retries. It excludes the final commit and browser rendering. Small blocks
can cost more to coordinate than they save in CPU time. A single collection
has at most 32 items active at once. Increasing caller replicas improves
availability, while gravity replicas can share the work within a step.

Compare the CPU costs of calculating forces and updating positions separately.

```sh
go -C examples/distributed test -run '^$' -bench BenchmarkStep -benchmem -cpu 1 ./genesis/model
```

## Test recovery and scaling

```sh
make check-genesis
```

The [test](../../../scripts/check-genesis.py) stops the workers, kills the
caller with an accepted step pending and restarts Redis. After recovery it
scales both services during execution. It then replays the first two steps
at a different block size and compares every position with the original.
The test uses a disposable project and an ephemeral HTTP port.
