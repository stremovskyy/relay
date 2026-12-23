//go:build relay_demo

package genesis

import (
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/stremovskyy/relay/examples/genesis/model"
	"github.com/stremovskyy/relay/examples/infra/host"
)

type frameView struct {
	Session, Run                   string
	Step, Target, Count, Completed int
	Nodes, Interactions            int
	Started                        int64
	Positions                      []model.Vec
	Workers                        []string
}

type resetInput struct {
	Count int `json:"count"`
	Block int `json:"block"`
}

type scaleInput struct {
	Role  string `json:"role"`
	Count int    `json:"count"`
}

func nextFrame(t *testing.T, base string, ready func(frameView) bool) frameView {
	t.Helper()

	var frame frameView

	host.Wait(t, 45*time.Second, "Genesis frame", func() bool {
		response, err := host.Request(t.Context(), base, "/api/frame", nil, nil)
		if err != nil {
			return false
		}

		if response.StatusCode == 503 {
			_ = response.Body.Close()

			return false
		}

		frame = host.Decode[frameView](t, host.Read(t, response, 200))

		return ready(frame)
	})

	return frame
}

func TestDockerDemo(t *testing.T) {
	project := host.CheckProject(t, "genesis")
	base := host.CheckDashboard(t, project)
	compose := func(args ...string) string { return host.Compose(t, project, args...) }

	for _, asset := range []string{"/", "/app.js", "/scene.js", "/style.css", "/orbit.svg"} {
		host.Require(t, len(host.Call(t, base, asset, nil, 200)) > 0, "missing asset %s", asset)
	}

	initial := host.Decode[map[string][]string](t, host.Call(t, base, "/api/cluster", nil, 200))
	host.Require(
		t,
		len(initial["caller"]) == 1 && len(initial["tree"]) == 1 && len(initial["gravity"]) == 2,
		"unexpected cluster: %v",
		initial,
	)
	first := nextFrame(t, base, func(f frameView) bool { return f.Step == 1 })
	host.Require(t, len(first.Positions) == 1000 && len(first.Workers) == 8, "incorrect initial frame")
	host.Require(t, first.Nodes > 1 && first.Interactions > 0 && first.Interactions < 1000*999, "incorrect tree work")

	for _, worker := range first.Workers {
		host.Require(t, slices.Contains(initial["gravity"], worker), "work came from unknown worker %s", worker)
	}

	if host.CheckChaos() {
		host.VerifyChaos(t, project, "genesis", "tree", func(t *testing.T, _ string, _ int) {
			previous := host.Decode[frameView](t, host.Call(t, base, "/api/frame", nil, 200)).Session
			host.Call(t, base, "/api/reset", resetInput{1000, 128}, 204)
			frame := nextFrame(t, base, func(f frameView) bool { return f.Session != previous && f.Step == 1 })
			host.Require(
				t,
				slices.Equal(frame.Positions, first.Positions) && len(frame.Workers) == 8,
				"unexpected frame after recovery",
			)
		})

		return
	}

	post := func(path string, input any, status int) []byte {
		return host.Call(t, base, "/api/"+path, input, status)
	}
	post("scale", scaleInput{"mysql", 2}, 400)
	post("scale", scaleInput{"gravity", 0}, 400)

	response, err := host.Request(
		t.Context(),
		base,
		"/api/scale",
		scaleInput{"caller", 2},
		map[string]string{"Origin": "http://invalid.example"},
	)
	if err != nil {
		t.Fatal(err)
	}

	host.Read(t, response, 403)

	// With gravity stopped, pending work proves the tree was already committed.
	compose("stop", "gravity")
	post("step", struct{}{}, 204)
	queue := host.Queue("genesis", "gravity")
	pending := nextFrame(
		t,
		base,
		func(f frameView) bool { return f.Started > 0 && host.Pending(t, project, queue) > 0 },
	)
	compose("kill", "-s", "SIGKILL", "caller")
	compose("restart", "redis")
	host.Require(
		t,
		compose("exec", "-T", "redis", "redis-cli", "--scan", "--pattern", "genesis:tree:*") == "",
		"tree survived Redis restart",
	)
	compose("start", "caller", "gravity")
	recovered := nextFrame(t, base, func(f frameView) bool { return f.Step == 2 })
	host.Require(t, recovered.Session == pending.Session && recovered.Run != first.Run, "lost pending frame")
	host.Require(t, !slices.Equal(recovered.Positions, first.Positions), "simulation did not move")

	post("run", struct{}{}, 204)

	for _, target := range []scaleInput{{"tree", 2}, {"gravity", 6}, {"gravity", 8}, {"caller", 2}, {"tree", 1}, {"gravity", 1}, {"caller", 1}} {
		instances := host.Decode[map[string][]string](t, post("scale", target, 200))
		host.Require(t, len(instances[target.Role]) == target.Count, "wrong number of %s replicas", target.Role)
		now := host.Decode[frameView](t, host.Call(t, base, "/api/frame", nil, 200))
		following := nextFrame(t, base, func(f frameView) bool { return f.Step > now.Step })

		if target.Role == "gravity" && target.Count > 1 {
			shared := nextFrame(t, base, func(f frameView) bool {
				return f.Step > following.Step && len(f.Workers) > 1 &&
					slices.ContainsFunc(f.Workers, func(worker string) bool {
						return worker != f.Workers[0]
					})
			})
			host.Require(t, len(shared.Workers) == 8, "wrong number of gravity blocks")

			for _, worker := range shared.Workers {
				host.Require(t, slices.Contains(instances[target.Role], worker), "unknown scaled worker %s", worker)
			}
		}

		host.Require(t, following.Session == first.Session, "scaling changed the session")
		t.Logf("%s × %d, reached step %d", target.Role, target.Count, following.Step)
	}

	post("pause", struct{}{}, 204)
	nextFrame(t, base, func(f frameView) bool { return f.Started == 0 && f.Step >= f.Target })
	post("reset", resetInput{1000, 32}, 204)
	repeated := nextFrame(t, base, func(f frameView) bool { return f.Step == 1 })
	host.Require(
		t,
		repeated.Interactions == first.Interactions && repeated.Nodes == first.Nodes,
		"tree changed with block size",
	)
	host.Require(
		t,
		repeated.Session != first.Session && len(repeated.Workers) == 32 &&
			slices.Equal(repeated.Positions, first.Positions),
		"first frame changed",
	)
	post("step", struct{}{}, 204)
	second := nextFrame(t, base, func(f frameView) bool { return f.Step == 2 })
	host.Require(t, slices.Equal(second.Positions, recovered.Positions), "second frame changed")

	for _, invalid := range []resetInput{{0, 1}, {100, 101}, {100, 0}} {
		post("reset", invalid, 400)
	}

	post("reset", resetInput{1000, 1000}, 204)
	bulk := nextFrame(t, base, func(f frameView) bool { return f.Step == 1 })
	host.Require(
		t,
		len(bulk.Workers) == 1 && slices.Equal(bulk.Positions, first.Positions),
		"single block changed positions",
	)
	unchanged := host.Decode[frameView](
		t,
		host.Call(t, base, "/api/frame?seen="+url.QueryEscape(bulk.Session+"/1"), nil, 200),
	)
	host.Require(t, unchanged.Positions == nil && unchanged.Step == 1, "already-seen positions were sent again")

	post("reset", resetInput{257, 1}, 204)
	paged := nextFrame(t, base, func(f frameView) bool { return f.Step == 1 })
	host.Require(t, len(paged.Workers) == 257 && paged.Completed == 0, "incomplete pages")
	post("reset", resetInput{257, 257}, 204)
	frame := nextFrame(t, base, func(f frameView) bool { return f.Step == 1 })
	host.Require(t, slices.Equal(frame.Positions, paged.Positions), "paging changed positions")

	post("reset", resetInput{65536, 1024}, 204)
	large := nextFrame(t, base, func(f frameView) bool { return f.Step == 1 })
	host.Require(
		t,
		large.Count == 65536 && len(large.Positions) == 16384 && len(large.Workers) == 64,
		"wrong large-frame counts",
	)
	t.Log("Genesis recovered the pending step and reproduced both frames after rescaling.")
}
