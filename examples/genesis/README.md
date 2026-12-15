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

For [random worker failures](../../docs/TESTING.md#worker-failure-drills), run
`CHAOS=1 CHAOS_SERVICE=gravity make genesis` with Python 3.9+.
Press Run and watch the block assignments across replicas.

Open [Genesis](http://127.0.0.1:8090). Use `GENESIS_PORT=9090 make genesis`
if that port is busy. The first run builds the Go programs. The launcher
prepares temporary Ed25519 keys, using Docker if Go is unavailable.

1. The first step runs automatically. Press **Run simulation** to advance
   up to 300 more steps. Pause lets the current step finish. The button on
   the right of Play advances a single step.
2. Drag to orbit, scroll to zoom, or double-click to reset the camera.
   Switch **Color by** to **Worker**. The colors show which replica computed
   each block in the last committed step.
3. Use **+** and **−** under **Cluster** to change the caller, tree or gravity
   count independently, from 1 to 8 per service. New workers pick up
   unclaimed work. Removing a busy worker can delay a step until its
   lease expires. An offline replica may still appear in the last step.
4. Change **Stars** or **Stars per block** and select **Apply and reset**.
   Compare the step duration and distribution with the same starting seed.
   Each reset starts a new timeline. All open tabs control the same world.

Press Ctrl+C in the terminal to remove this demo's containers, data and keys.
The journal grows with the number of steps until the demo is removed.

## Choosing a workload

Enter positive whole numbers. A block can contain one star through the
entire frame. Suggestions in the fields are optional. Each block makes
one gravity call. The last block can be shorter.

| Stars | Stars per block | Calls per step |
|---:|---:|---:|
| 1,024 | 128 | 8 |
| 4,096 | 128 | 32 |
| 16,384 | 128 | 128 |
| 65,536 | 256 | 256 |
| 262,144 | 1,024 | 256 |
| 1,048,576 | 4,096 | 256 |

Try **Step** before starting continuous playback on a large world.
A million stars need 56 MiB for one binary checkpoint, plus the octree,
acceleration vectors and a copy of the tree on each active gravity worker.
The caller checks the server's MySQL packet budget before allocating a
checkpoint. Memory, disk space and processing time still bound the demo.
Very small blocks increase journal work. At one star per block, one
million stars require one million handler calls for a single step.

The dashboard draws up to 16,384 sampled stars, including both cores.
The star count, work distribution and forces cover the entire world.
A poll carrying the current session and step skips unchanged positions.

## One step

Only the [caller](caller/main.go) registers the simulation workflow.
[Operation contracts](contracts/operations.go) connect the three services.
The [frame types](frame.go) and [physics](model/model.go) use ordinary Go values.

```go
save := relay.NewOperation[[]genesis.Result, int](service, "commit").BindAtomic(c.commit)
step := relay.Pipe[genesis.Snapshot, int]("gravity-step").
    Then(contracts.BuildTree).
    Each(contracts.Compute).
    Then(save).
    MustBuild()
```

1. The caller publishes a frozen frame in Redis. All caller replicas use
   the same session, step number and first star as the idempotency key. `SubmitAtomic`
   marks the step in progress when MySQL accepts the workflow.
2. One [tree worker](tree/main.go) builds an [octree](model/tree.go) and
   [partitions the targets](tree/build.go). Each block contains a target range and a
   reference to the same tree. The default 1,000 stars produce eight
   blocks of up to 128 targets.
3. Each [gravity worker](gravity/main.go) downloads and verifies the tree
   once per frame. Its [solver](gravity/solver.go) computes accelerations, returning
   three float64 values per star in a compact byte slice.
4. Relay collects blocks in order. The [atomic handler](caller/workflow.go)
   uses Relay’s transaction to [check the ranges](caller/frame.go) and
   [save the next frame](caller/world.go) with the workflow result.
   A reset invalidates the old session.

One workflow handles up to 256 blocks, matching Relay's default
`MaxFanout`. A larger step continues with `gravity-page` workflows against
the same frozen tree. Each page stores its vectors and the next index in
one caller transaction. Another caller can resume from this cursor. The
final page combines the ordered vectors, commits the world and deletes
the staged pages. The dashboard shows the final page's run ID.

Blocks of up to 256 stars carry their vectors inline. A larger block
stores the vectors in Redis for one minute and returns their SHA-256
digest through Relay. This keeps a 256-block page within the message
budget even after base64 encoding. One block still runs on one replica.

The three services have separate schemas on one MySQL instance. Replicas
of each service share its journal, signing identity and Redis queue. Redis
carries signed messages via Asynq and stores short-lived [binary snapshots](snapshots/cache.go).
Commands carry SHA-256 digests so workers can verify downloaded inputs.

While a step is active, the caller refreshes the tree expiry across
pages. If Redis loses the frame, a caller can republish the MySQL checkpoint.
When the tree operation has already finished and blocks are pending, the
caller submits a separate `restore-tree` run to rebuild the missing tree.
The original run keeps its completed blocks. A missing or corrupted
acceleration payload triggers a separate `restore-vectors` run for just
the missing blocks. The caller checks the original signed digests again
before committing a page. Recovery runs cannot advance the world.

The [local launcher](../../scripts/genesis.py) serves the dashboard on
loopback and calls Docker Compose to scale the three application services.
No container receives the Docker socket. Use the demo locally. It has no
account or tenant authentication.

## Reading the dashboard

- **Tree nodes** counts occupied cells. Each subdivision splits a cube
  into eight octants. A cell stores its total mass and center of mass.
- **Force terms** counts individual stars and distant groups used in the
  last step. A group contributes one term when its width divided by its
  distance is below θ = 0.7 and it excludes the target. Nearby cells open
  until the calculation reaches individual stars. Hover over the count
  for the direct comparison of N × (N − 1) terms.
- **Duration** measures MySQL time from workflow acceptance to the start
  of the final transaction. It includes building and transferring the
  tree, queueing, computation and retries. It excludes the final commit
  and browser rendering. For small frames the extra operation can take
  longer than the computation it saves.

Each frame depends on the preceding one. Extra caller and tree replicas
provide failover. Each gravity replica takes one block at a time from the
shared journal. The dashboard shows the blocks and stars each replica
processed in the last committed step. A replica can claim another block
as it finishes. The split can vary with timing and the last block can be
shorter. At 1,000 stars per frame and 128 per block, there are only eight
blocks to share. At 256 stars there are two. Reduce the block size to
expose more parallel work, up to 32 active blocks. Smaller blocks cost
more to coordinate. Each participating replica downloads the tree once
per frame, so scaling out can increase Redis traffic.

The [model](model/model.go) uses softened gravity and leapfrog integration
in dimensionless units. Barnes–Hut approximates the forces, so trajectories
can diverge from direct summation over time. The browser interpolates
committed frames. The background stars and halos are decorative.

## Test accuracy, cost and recovery

From the repository root with Go 1.26+, compare the same initial disks.
The accuracy test reports the relative RMS acceleration error against
direct summation and checks exact traversal with θ = 0. The `barnes-hut`
benchmark includes tree construction. `build` measures that part alone.

```sh
go -C examples/genesis test -v -run TestAccuracy ./model
go -C examples/genesis test -run '^$' -bench BenchmarkStep -benchmem -cpu 1 ./model
```

Run the [recovery test](../../scripts/check-genesis.py) with Docker.

```sh
make check-genesis
```

The test stops gravity workers, waits for a queued block, kills the caller
and restarts Redis with persistence disabled. It checks recovery, scales
each service, then replays the first two steps at a different block size
and compares every position. It also checks a 257-block step and a sampled 65,536-star frame. It uses a disposable project and HTTP port.
