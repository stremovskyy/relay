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

## Follow one ray

1. In **Beauty**, click the big sphere. The inspector submits a one-pixel
   render with the same scene, absolute pixel coordinates and sampling seed.
   Click a short Run ID to copy it. A second click on the same pixel reopens
   that probe for this frame.
2. Expand **dot**, **scale** and **subtract**. The mirror evaluates
   `R = D − 2(D · N)N`. A hit produces 12 scalar operations across six
   arithmetic runs. Their output determines the reflected direction used
   by the tracer. A ray that reaches the sky has no reflection.
3. Switch to **Workers**. Each tile has three strips for the red, green
   and blue workers. Click to inspect the original tile and its timings.
   **Deep trace** sends the first green sample at the centre of each tile
   through the mirror service. Other rays use the local vector operations.
   Turn it off and render again to compare the cost of orchestration.
   Pixel probes always use the deep path.
4. Change the replica count of any group with **+** or **−**. The cluster
   shows completed calls represented in the displayed tiles, excluding
   retries and separate probes. Replicas compete for work. Several bands
   can land on one worker.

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
| [Caller](caller/main.go) | Admit up to ten tiles across all callers and commit each result to the frame. |
| [Camera](camera/main.go) | Run a child workflow for three independent bands and join them at Film. |
| [Trace](trace/main.go) | Follow rays using [sphere and plane intersections](optics/trace.go). Delegate selected reflections to Mirror. |
| [Mirror](mirror/main.go) | Compose three vector operations into a reflection. |
| [Vector](vector/main.go) | Fan out by axis and reduce products in a fixed order. |
| [Scalar](scalar/main.go) | Multiply, add or subtract one pair of numbers. |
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
parent step, so retries observe the same child. A bounded wait and
`relay.Recheck` leave capacity to dispatch child work even with a single
replica. Each run has its own lifecycle. Replacing a frame lets outstanding
work finish and ignores its late results.

[SubmitAtomic and BindAtomic](caller/render.go) pair admission and
completion with their respective journal updates. Pause stops admission.
Reloading the page reads only completed tiles in commit order. A new frame
replaces the previous one for every open tab.

Run `make check-prism` to compare the image and diagnostic bytes across
tile sizes and deep mode, scale down to one tracer, kill a caller during
a render, recover and verify the centre pixel's ten runs. Run
`go -C examples/prism test -race ./...` for the local optics tests.
