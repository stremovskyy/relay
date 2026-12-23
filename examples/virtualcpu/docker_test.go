//go:build relay_demo

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/infra/host"
	"github.com/stremovskyy/relay/examples/virtualcpu/machine"
)

type execution struct {
	runs    map[string]int
	batches []int
	workers map[string]map[string]int
	steps   []map[string]string
	count   int
}

type cpuCheck struct {
	t       *testing.T
	base    string
	project host.Project
}

func (c cpuCheck) cluster() []instance {
	c.t.Helper()

	return host.Decode[[]instance](c.t, host.Call(c.t, c.base, "/api/cluster", nil, 200))
}

func (c cpuCheck) scale(gate string, replicas, status int) map[string]bool {
	t := c.t
	t.Helper()
	host.Call(t, c.base, "/api/scale", map[string]any{"Gate": gate, "Replicas": replicas}, status)

	if status != 204 {
		return nil
	}

	role := strings.ToLower(gate)
	active := map[string]bool{}

	for _, id := range strings.Fields(host.Compose(t, c.project, "ps", "-q", role)) {
		active[id[:12]] = true
	}

	recent := map[string]bool{}

	for _, n := range c.cluster() {
		if n.Recent && n.Service == role {
			recent[n.Worker] = true
		}
	}

	host.Require(
		t,
		len(active) == replicas && maps.Equal(active, recent),
		"wrong %s scale or dashboard instances: %v %v",
		role,
		active,
		recent,
	)

	return active
}

func (c cpuCheck) run(level int, program, key string) *http.Response {
	c.t.Helper()

	var body bytes.Buffer

	if err := json.NewEncoder(&body).Encode(map[string]any{"Level": level, "Program": program, "ID": key}); err != nil {
		c.t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(c.t.Context(), 180*time.Second)
	c.t.Cleanup(cancel)

	req, err := http.NewRequestWithContext(ctx, "POST", c.base+"/api/run", &body)
	if err != nil {
		c.t.Fatal(err)
	}

	req.Header.Set("Content-Type", "application/json")

	res, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}

	if res.StatusCode != 200 {
		host.Read(c.t, res, 200)
	}

	return res
}

func (c cpuCheck) execute(level int, program, result, key string, replay bool) execution {
	t := c.t
	t.Helper()

	response := c.run(level, program, key)
	defer response.Body.Close()

	dec := json.NewDecoder(response.Body)
	run := execution{runs: map[string]int{}, workers: map[string]map[string]int{}}

	for {
		var event machine.Event

		if err := dec.Decode(&event); err != nil {
			if errors.Is(err, io.EOF) {
				t.Fatal("run ended without a result")
			}

			t.Fatal(err)
		}

		host.Require(t, event.Type != "error", "run failed: %s", event.Result)

		if event.Type == "step" {
			run.steps = append(run.steps, event.Values)
		}

		for _, batch := range event.Batches {
			_, exists := run.runs[batch.Run]
			host.Require(
				t,
				!exists && batch.Reopened == replay && batch.Workers[batch.SampleWorker] > 0 && batch.ElapsedMicros > 0,
				"unexpected batch %+v",
				batch,
			)

			if run.workers[batch.Gate] == nil {
				run.workers[batch.Gate] = map[string]int{}
			}

			bits := 0

			for worker, count := range batch.Workers {
				run.workers[batch.Gate][worker] += count
				bits += count
			}

			run.runs[batch.Run] = bits
			run.batches = append(run.batches, bits)
			run.count += bits
		}

		host.Require(t, event.Count == run.count, "reported %d gates, collected %d", event.Count, run.count)

		if event.Type == "done" {
			host.Require(
				t,
				event.Result == result && event.ElapsedMicros > 0,
				"wrong result %+v, expected %s",
				event,
				result,
			)

			break
		}
	}

	title := machine.Levels[level-1]

	if program == title.Program {
		preview := title.Preview
		host.Require(t, preview.Goal != "" && preview.Expected == result && preview.Gates == run.count &&
			preview.Workflows == len(run.runs), "wrong reference values at level %d: %+v", level, preview)
	}

	t.Logf("%02d %-22s %6d gates %4d workflows result %s", level, title.Name, run.count, len(run.runs), result)

	return run
}

func TestDockerDemo(t *testing.T) {
	project := host.CheckProject(t, "virtualcpu")
	base := os.Getenv("RELAY_DEMO_URL")
	host.Require(t, strings.HasPrefix(base, "http://127.0.0.1:"), "invalid Virtual CPU address")
	check := cpuCheck{t, base, project}
	levels := slices.Clone(machine.Levels)
	host.Wait(t, 10*time.Second, "Virtual CPU levels", func() bool {
		response, err := host.Request(t.Context(), base, "/api/levels", nil, nil)
		if err != nil {
			return false
		}

		data := host.Read(t, response, 200)

		if err := json.Unmarshal(data, &levels); err != nil {
			t.Fatal(err)
		}

		return true
	})
	host.Require(t, len(levels) == 13 && reflect.DeepEqual(levels, machine.Levels), "wrong dashboard lessons")
	source := levels[8].Program

	if host.CheckChaos() {
		host.VerifyChaos(t, project, "virtualcpu", "xor", func(t *testing.T, kind string, _ int) {
			trial := cpuCheck{t, base, project}
			run := trial.execute(9, source, "169", kind, false)
			host.Require(
				t,
				len(run.workers) == 10 && run.count >= 2000 && run.steps[len(run.steps)-1]["R0"] == "169",
				"incomplete CPU run after recovery",
			)
		})

		return
	}

	original := check.resumeQueued(source)
	steps := original.steps
	host.Require(
		t,
		steps[2]["R3"] == "25" && steps[3]["R4"] == "144" && steps[len(steps)-1]["R0"] == "169",
		"incorrect register trace",
	)
	host.Require(t, len(original.workers) == 10 && original.count >= 2000, "CPU run bypassed worker services")

	for gate, ids := range original.workers {
		active := map[string]bool{}

		for _, id := range strings.Fields(host.Compose(t, project, "ps", "-q", strings.ToLower(gate))) {
			active[id[:12]] = true
		}

		host.Require(t, len(active) == len(ids), "wrong workers for %s: %v", gate, ids)

		for id := range ids {
			host.Require(t, active[id], "unknown %s worker %s", gate, id)
		}
	}

	for run, bits := range original.runs {
		status := host.Decode[relay.RunStatus](t, host.Call(t, base, "/api/runs/"+run, nil, 200))
		host.Require(
			t,
			status.State == "SUCCEEDED" && status.ItemsCompleted == bits && status.ItemsTotal == bits,
			"wrong journal counts for %s",
			run,
		)
	}

	check.replayAndScale(source, original)
	otherInput := strings.NewReplacer("R1 5", "R1 3", "R2 12", "R2 4").Replace(source)
	other := check.execute(9, otherInput, "25", "check", false)

	for id := range other.runs {
		_, exists := original.runs[id]
		host.Require(t, !exists, "different input reused run %s", id)
	}

	for i, want := range []string{"0", "1", "169", "0", "169", "13", "169", "169", "169", "169", "169", "169", "169"} {
		if i != 8 {
			check.execute(i+1, levels[i].Program, want, "check", false)
		}
	}

	check.assembly()
	t.Log("Passed all 13 levels, queue recovery, journal counts, replay, scaling and RV32IM assembly.")
}

func (c cpuCheck) resumeQueued(source string) execution {
	t := c.t
	host.Compose(t, c.project, "stop", "xor")
	defer func() {
		if _, err := c.project.Compose(t.Context(), "start", "xor"); err != nil {
			t.Error(err)
		}
	}()

	var result execution
	done := make(chan struct{})
	go func() {
		defer close(done)

		t.Run("resume queued XOR", func(t *testing.T) {
			result = (cpuCheck{t, c.base, c.project}).execute(9, source, "169", "check", false)
		})
	}()

	queue := host.Queue("virtualcpu", "xor")
	host.Wait(t, 8*time.Second, "pending XOR command", func() bool {
		return host.Pending(t, c.project, queue) > 0
	})

	select {
	case <-done:
		t.Fatal("run completed while XOR was stopped")
	default:
	}

	c.scale("AND", 2, 409)
	host.Compose(t, c.project, "start", "xor")
	<-done
	host.Require(t, result.count > 0, "resumed run has no gate operations")

	return result
}

func (c cpuCheck) replayAndScale(source string, original execution) {
	t := c.t

	var before []instance
	host.Wait(t, 8*time.Second, "worker reports", func() bool {
		before = c.cluster()

		return len(before) == 11 && attempts(before, false) >= uint64(original.count) &&
			!slices.ContainsFunc(before, func(n instance) bool { return !n.Recent })
	})

	for _, n := range before {
		host.Require(t, n.Published > 0 && n.Bytes > n.Published, "wrong broker counters for %s", n.Service)
		if n.Service == "cpu" {
			host.Require(t, n.Attempts == 0, "controller executed a gate")
		} else {
			host.Require(t, n.Attempts-n.Retries == uint64(original.workers[strings.ToUpper(n.Service)][n.Worker]), "wrong gate attempts for %s", n.Worker)
		}
	}

	host.Require(t, attempts(before, false) == uint64(original.count), "wrong total attempts")
	replayed := c.execute(9, source, "169", "check", true)
	host.Require(t, reflect.DeepEqual(replayed, original), "replay changed the run")
	time.Sleep(time.Second)
	host.Require(t, attempts(c.cluster(), true) == attempts(before, true), "replay executed a new handler")
	t.Log("Replayed all workflows with no new handler attempts.")

	c.scale("CPU", 2, 400)
	c.scale("NOT", 0, 400)
	c.scale("AND", 5, 400)
	workers := c.scale("AND", 2, 204)
	scaled := c.execute(9, source, "169", "scaled", false)
	host.Require(
		t,
		reflect.DeepEqual(scaled.steps, original.steps) && slices.Equal(scaled.batches, original.batches),
		"scaling changed the execution",
	)

	for id := range scaled.runs {
		_, exists := original.runs[id]
		host.Require(t, !exists, "fresh execution reused run %s", id)
	}

	host.Require(t, len(scaled.workers["AND"]) == len(workers), "AND work was not distributed")

	for worker := range workers {
		host.Require(t, scaled.workers["AND"][worker] > 0, "AND worker %s did not receive work", worker)
	}

	host.Require(t, sum(scaled.workers["AND"]) == sum(original.workers["AND"]), "scaling changed the AND bit count")

	c.scale("AND", 1, 204)
	host.Require(
		t,
		attempts(c.cluster(), false) == 2*uint64(original.count),
		"incorrect gate counts after scaling down",
	)
	t.Logf("Scaled AND up and down. Same program, output and bit count: %v", scaled.workers["AND"])
}

func attempts(nodes []instance, includeRetries bool) uint64 {
	var count uint64

	for _, n := range nodes {
		count += n.Attempts

		if !includeRetries {
			count -= n.Retries
		}
	}

	return count
}

func sum(counts map[string]int) int {
	var total int

	for _, count := range counts {
		total += count
	}

	return total
}

func (c cpuCheck) assembly() {
	t := c.t
	program := `
.globl _start
inc:
    addi a0, a0, 1
    ret
_start:
    li a0, 41
    call inc
    ebreak
`
	run := c.execute(10, program, "42", "check", false)
	host.Require(t, run.steps[0]["PC"] == "12" && run.steps[0]["x10"] == "41", "incorrect assembled entry point")

	source, err := os.ReadFile("machine/programs/sum.s")
	if err != nil {
		t.Fatal(err)
	}

	run = c.execute(10, string(source), "169", "check", false)

	var branch []string

	for _, row := range run.steps {
		if row["PC"] == "20" {
			branch = append(branch, row["x7"])
		}
	}

	host.Require(t, slices.Equal(branch, []string{"25", "144"}), "incorrect backward branch trace: %v", branch)
	c.execute(10, "02a00513\n00100073", "42", "check", false)

	for _, bad := range []string{"invalid_op a0, x0", "call MissingLabel", ".text\n.space 516", ".data\n.space 516\n.text\nebreak"} {
		res := c.run(10, bad, "")
		event := host.Decode[machine.Event](t, host.Read(t, res, 200))
		host.Require(
			t,
			event.Type == "error" && event.Count == 0 && strings.Contains(event.Result, "assembly failed"),
			"invalid assembly executed: %+v",
			event,
		)
	}
}
