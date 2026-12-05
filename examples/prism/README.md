# Prism

Trace a reflection from a glass sphere all the way to the workers that
multiplied two numbers. The image, diagnostics and arithmetic come from
the same Go renderer.

From the repository root, with Make, Bash, Docker Compose v2 with
`scale` support and Python 3.9+ installed, run

```sh
make prism
```

Open [the light laboratory](http://127.0.0.1:8092). The first frame
starts automatically. Use `make prism PRISM_PORT=9092` to change the port.
Ctrl+C removes the private stack, journals and signing keys. Save a PNG
before stopping. Large renders keep tile data in several journals and can
use substantial disk space.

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

Start with the [shared contracts](contract.go) and two short pipelines.

```go
// caller
render := relay.Pipe[prism.Patch, int]("render-tile").
    Then(prism.Expose).
    Then(save).
    MustBuild()

// camera
plan := relay.Pipe[[]prism.Band, prism.Tile]("exposure").
    Each(prism.Trace).
    Then(prism.Develop).
    MustBuild()
```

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
parent step, so retries observe the same child. Short waits use `relay.Recheck`
to release scheduler slots. Trace reserves dispatch capacity while it
waits for a packet. A retry replays the same deterministic packet sequence.

[SubmitAtomic and BindAtomic](caller/render.go) pair admission and
completion with their respective journal updates. Redis carries a short-lived
stop signal and progress samples. MySQL fences late results from stopped
and replaced frames. A child already dispatched may finish independently.
Reloading the page reads completed tiles in commit order.

Run `make check-prism` to compare the image and diagnostic bytes across
tile sizes and all four levels, recover after losing a caller, inspect a
reflection and verify single-operation calls, progress, Stop and timeout.
Run `go -C examples/prism test -race ./...` for the local optics tests.
