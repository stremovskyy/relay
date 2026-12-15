# Prism

Trace a reflection from a glass sphere all the way to the workers that
multiplied two numbers. The image, diagnostics and arithmetic come from
the same Go renderer.

From the repository root, with Make, Bash, Docker Compose v2 with
`scale` support and Python 3.9+ installed, run

```sh
make prism
```

For [random worker failures](../../docs/TESTING.md#worker-failure-drills), run
`CHAOS=1 CHAOS_SERVICE=trace make prism` with Python 3.9+.
Choose a long render and watch which workers wait for Trace.

Open [the light laboratory](http://127.0.0.1:8092). The first frame
starts automatically. Use `make prism PRISM_PORT=9092` to change the port.
Ctrl+C removes the private stack, journals and signing keys. Save a PNG
before stopping. Large renders keep tile data in several journals and can
use substantial disk space.

## What to try first

Choose a preset, then click **Render frame**. Presets keep the selected
scene and glass mode. The notes under both menus describe what to look
for. Hover or tap **?** for the effect of a control or metric. With the
keyboard, focus a help button, press Enter to open it and Escape to close.

| Preset | Experiment | What to compare |
| --- | --- | --- |
| Preview | Render a 960 × 540 frame, then select Workers. | Which replicas finished each RGB band? |
| Scalar lab | Render a 16 × 9 frame through all seven groups. | How many arithmetic operations shared each Scalar call? |
| One by one | Use 4 × 2 pixels and packets of one. | Scalar calls and scalar operations should match. |
| Cinema | Look at the edges of the glass and the rings at 1080p. | Do the extra samples justify the longer frame time? |
| 8K stress | Run the same scene for 60 seconds with different Trace counts. | How many tiles were saved before the deadline? |

## Compare geometry

Choose **Bands**, keep the resolution, samples, glass paths and bounce limit
fixed, and advance through the five [geometry scenes](optics/gallery.go).
Each step has four times as many spheres. Trace counts actual ray–sphere
intersection tests, including shadow tests. Reflections, occlusion and
early exits also affect the total, so elapsed time can vary.

| Scene | Spheres | What to look for |
| --- | ---: | --- |
| Eclipse | 8 | The solar corona mirrored by seven satellites. |
| Aurora | 32 | Polar lights refracted through a lens between two arcs. |
| Helix | 128 | Two coloured strands crossing at different depths. |
| Orrery | 512 | Three rings passing in front of and behind a striped planet. |
| Bloom | 2,048 | Eleven curled petals formed by golden-angle spirals. |

## Find what is holding up a frame

Start **Scalar lab**. Under **Live activity**, click **Freeze** while the
image is still rendering. The frame keeps running. Use **All groups** to
focus on one service, then select a replica for its operation counts.
For Scalar you can compare the five operators and see one sampled result.
Switch between the last five and twenty seconds without restarting.

**Wait map** shows who is waiting. Follow **Waiting replicas** from the
parent on the left to the worker on the right. The match uses the child
Run ID. Several workers can share that ID during fan-out. A child may
finish between samples, sit in a queue or be committing a result. In
those cases the panel can name the plan but may have no sampled handler.
Submitting a tile is asynchronous. Caller waits explicitly for pixel
probes. Camera waits for the RGB workflow including Film.

| Reading | Interpretation |
| --- | --- |
| Active / Peak / Starts | Latest open calls, maximum overlap and total starts on one replica. Counts include retries, rechecks and probes. Each bar records peak overlap within 200 ms relative to configured slots. |
| Waiting | Calls currently inside a child run’s `Wait`. A parent released for a recheck has no active wait. |
| Wait % | Fraction of cumulative handler time spent inside child waits. Concurrent waits add together, so their sum can exceed frame time. |
| Local % | Handler time outside child waits divided by elapsed time and configured slots across observed replicas. Includes I/O. Changing replica counts mid-frame makes this estimate less precise. |
| Queued / Oldest | Pending broker deliveries and age of the oldest pending message for that service, including replies across the whole demo. The journal has its own scheduling delays. A dash means no sample or no pending message. |

**Which group should I scale?** Follow high wait percentages downstream.
For example, if Camera waits on Trace and Trace spends most slot time
locally, try one more Trace replica. If Trace mostly waits on Mirror,
continue down the chain. Hold the scene, resolution and active tile
window constant. Change only one group and compare repeated runs.

On the 8K preset, compare **Local %** across Trace replicas before comparing
their band counts. Four busy slots per replica can compete for the same
Docker CPUs. Check `docker stats` alongside the wait map. If the CPUs are
already busy, adding replicas on that host may only increase contention.

Each of the three Trace replicas defaults to `GOMAXPROCS=3`. This gave
the best throughput of the settings tested on a six-CPU Docker host.
Try `make prism PRISM_TRACE_PROCS=4` on a larger host.
This controls how many goroutines can execute Go code simultaneously
per replica. The four Relay slots also cover time spent waiting for I/O.

Camera has 33 slots for a window of up to 32 tiles. After 15 seconds
of waiting, it yields the slot and later resumes the same child run.

Idle replicas check Redis every 10 ms. A local journal commit wakes Relay
when work is due. A separate 50 ms MySQL scan picks up scheduled work and
work left by other replicas. These intervals affect delivery latency and
idle traffic. A successful submission still requires a journal commit.
The shared demo worker sets `ResultBatchDelay` to 250 µs. Independent
results can share a MySQL commit. [Result commits](../../docs/ARCHITECTURE.md#result-commits)
explains which writes are eligible and when Relay acknowledges them.

The panel suggests a test after one second when local occupancy reaches
75% with less than 25% of handler time in child waits. It also flags
pending broker deliveries aged at least 500 ms. These are demo heuristics.
Low occupancy with long waits can warrant checking delivery, SQL and
journal work before adding replicas. The suggestion never changes the
cluster automatically.

Each replica publishes a bounded [activity snapshot](control/activity.go)
to Redis at most five times per second while busy. Snapshots use the
shared Docker host clock and expire after 15 minutes without an update
to the frame. Broker observations refresh about once per second while
the dashboard is open. **Left** marks a departed container and **Stale**
marks an active report older than two seconds. Samples are approximate.
The saved tile counters below exclude probes and repeated attempts.

## Read the cluster

**Replicas** are running containers. **Slots** are their combined configured
concurrency. **Calls** count completed work in the displayed tiles. A high
call count can come from one busy replica. Dimmed groups are outside the
current frame's path.

Camera starts three independent Trace bands per tile. Film joins them.
**RGB parallelism** puts the successful handlers of the last displayed
tile on a shared timeline using the Docker host clock. Bars that overlap
include time spent waiting for children. The peak describes this tile
only. The **Trace workers** bar below it covers all displayed tiles.

The active tile window sets a second limit. For example, four active tiles
can offer twelve bands. Three Trace replicas can run all twelve at once,
including when each band submits packets to Mirror. Waiting for a packet
occupies the band’s slot. Relay publishes the child request separately.
Vector stages run in order within each packet. Independent axes in a
scalar batch and packets from different bands can run concurrently.

## Choose how far each ray travels

Select **Scalar lab** and click **Render frame**. This tiny 16 × 9 image
runs the full hierarchy. Watch **Ray workload**, then change **Distribution**
and render the same scene again.

| Distribution | Where the work runs |
| --- | --- |
| **Bands** | Camera splits a tile into RGB bands. Trace does the ray math locally. |
| **Mirror** | Trace sends every direction and reflection to Mirror in packets. |
| **Vector** | Mirror submits a child workflow for dot product, factor and application. |
| **Scalar** | Vector delegates each arithmetic column to Scalar via `Each`. |

The level applies to every pixel, channel, sample and bounce. Even a ray
that misses the scene needs a unit direction. This includes shadow and
transmitted rays. Intersections, lighting and the refraction formula stay
on Trace. Remote results feed the next step of the actual render.

**Packet size** controls how many independent paths can share a call.
At **Scalar**, a unit direction takes 9 operations and a reflection takes
12. With **One by one** (4 × 2, packet size 1), each operation gets its own
Scalar call. Larger packets combine like operations without skipping rays.
For example, 96 rays and 30 reflections take `96 × 9 + 30 × 12 = 1,224`
operations. Compare the total with the call count in **Cluster**.

## Try a heavier workload

- **Cinema** renders at 1080p with 24 samples. **8K stress** uses 512
  samples, 20 bounces and 24 active tiles. A complete 8K frame would
  start over 50 billion RGB channel rays. This preset runs for up to
  60 seconds and can stop before any tile completes.
- Use **Bands** to exercise the CPU. Choose **Scalar** to exercise Relay,
  Redis and the MySQL journals. Start small. A single high-resolution
  scalar render can keep the cluster busy for hours and consume substantial
  disk space. The estimate counts primary rays only.
- **Active tiles** sets a shared window across all callers. Use **+** and
  **−** to scale each group independently. Replicas compete for work.
- **Pause** stops new tiles and lets active tiles finish. The time limit
  keeps counting. **Stop** interrupts tracing and preserves completed
  tiles. A new render replaces the frame for every open tab.

The packet count beside the countdown is a recent sample from unfinished
tiles. **Ray workload** and **Cluster** count only work in displayed tiles,
excluding retries and probes. A packet can contain fewer paths than the
configured maximum as rays terminate or need different operations.

## Follow one ray

1. In **Beauty**, click the big sphere. The inspector repeats the first RGB
   sample at that pixel with packet size 1 and the full Scalar hierarchy.
   It can differ from a multi-sample average. Click a Run ID to copy it.
   Clicking the same pixel again reopens the probe for this frame.
2. Expand **dot**, **factor** and **apply**. The mirror evaluates
   `R = D − 2(D · N)N`. The inspector shows the first green reflection
   and the workers responsible for its arithmetic. Sky rays have no hit.
3. Switch to **Workers**. The three strips per tile identify the RGB
   workers. Click a tile to see its original timings. Distributed modes
   retain one example reflection at the tile centre for inspection.

**Rays** shows the largest channel mean per pixel, including shadow rays.
**Depth** shows the deepest recursive call. **Time** measures the slowest
successful band handler per tile, including its nested waits. Frame time
also includes queues, persistence and pauses. **Save PNG** exports the
selected layer once all tiles arrive.

## Read the code

Start with the [shared contracts](contracts/operations.go) and two short pipelines.

```go
// caller
render := relay.Pipe[prism.Patch, int]("render-tile").
    Then(contracts.Expose).
    Then(save).
    MustBuild()

// camera
plan := relay.Pipe[[]prism.Band, prism.Tile]("exposure").
    Each(contracts.Trace).
    Then(contracts.Develop).
    MustBuild()
```

The [render data](render.go), [scalar math](math.go), [algebra](algebra/packet.go)
and [optics](optics/trace.go) have no Relay dependency. The services bind
operations and supply the callbacks that send work to another group.
For example, [Trace](trace/handler.go) gives each packet a stable child
key and passes the result back to the renderer.

| Group | Responsibility |
| --- | --- |
| [Caller](caller/main.go) | Admit tiles within the shared window and commit each result. |
| [Camera](camera/main.go) | Run a child workflow for three independent bands and join them at Film. |
| [Trace](trace/main.go) | Follow rays using [sphere and plane intersections](optics/trace.go). Group [independent paths](optics/packet.go) for Mirror. |
| [Mirror](mirror/main.go) | Normalize directions and reflect rays locally or through Vector. |
| [Vector](vector/main.go) | Fan out by axis and reduce products in a fixed order. |
| [Scalar](scalar/main.go) | Apply one arithmetic primitive to a column of values. |
| [Film](film/main.go) | Combine linear intensities, tone map and encode the pixel diagnostics. |

**Recursive** follows both reflected and transmitted glass paths, pruning
small contributions. **Monte Carlo** samples one of them using a Fresnel
probability. The [scenes](optics/scene.go) use three refractive indices
for dispersion, procedural lighting and an analytic water surface. This
is an RGB demonstration of optics and scheduling.

## Recovery

Redis carries signed commands and replies. Each group owns a separate
MySQL schema shared only by its replicas. An operation can also become a
caller. [Child.Run](nested/child.go) submits with a key derived from its
parent step, so retries observe the same child. When a bounded wait expires,
`relay.Recheck` releases the handler slot. Trace can wait up to the frame
deadline. A retry replays the same deterministic packet sequence.

[SubmitAtomic and BindAtomic](caller/workflow.go) pair admission and
completion with their respective journal updates. Redis carries a short-lived
stop signal and progress samples. MySQL fences late results from stopped
and replaced frames. A child already dispatched may finish independently.
Reloading the page reads completed tiles in commit order.

Run `make check-prism` to compare the image and diagnostic bytes across
tile sizes and all four levels, recover after losing a caller, inspect a
reflection and verify single-operation calls, progress, Stop and timeout.
The same check renders all five geometry scenes and checks timing metadata.
Run `go -C examples/prism test -race ./...` for the local optics tests.
