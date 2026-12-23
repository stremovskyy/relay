//go:build relay_demo

package distributed

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stremovskyy/relay/examples/infra/host"
)

type runView struct {
	ID        string `json:"id"`
	State     string `json:"state"`
	Total     int    `json:"items_total"`
	Completed int    `json:"items_completed"`
	Result    int    `json:"result"`
}

func request(t *testing.T, base, path, key string, numbers []int, status int) runView {
	t.Helper()

	var input any

	if numbers != nil {
		input = numbers
	}

	response, err := host.Request(t.Context(), base, path, input, map[string]string{"Idempotency-Key": key})
	if err != nil {
		t.Fatal(err)
	}

	data := host.Read(t, response, status)

	if status >= 400 {
		return runView{}
	}

	run := host.Decode[runView](t, data)

	if numbers != nil {
		host.Require(t, run.ID != "" && response.Header.Get("Location") == "/runs/"+run.ID, "bad submission: %+v", run)
	}

	return run
}

func TestDockerDemo(t *testing.T) {
	project := host.CheckProject(t, "quickstart")
	compose := func(args ...string) string { return host.Compose(t, project, args...) }
	a := "http://" + compose("port", "caller-a", "8080")
	b := "http://" + compose("port", "caller-b", "8080")

	online := func(address string) bool {
		response, err := host.Request(t.Context(), address, "/runs/"+strings.Repeat("0", 64), nil, nil)
		if err != nil {
			return false
		}

		defer response.Body.Close()

		return response.StatusCode == http.StatusNotFound
	}
	host.Wait(t, 30*time.Second, "both callers", func() bool { return online(a) && online(b) })

	numbers := []int{5, 12}

	if host.CheckChaos() {
		host.VerifyChaos(t, project, "math", "sum", func(t *testing.T, kind string, _ int) {
			run := request(t, a, "/runs", kind, numbers, 202)
			path := "/runs/" + run.ID
			host.Wait(t, 70*time.Second, "original sum", func() bool {
				return request(t, b, path, "", nil, 200).Result == 169
			})
			host.Require(t, request(t, b, "/runs", kind, numbers, 202) == run, "replay returned a different run")
			host.Require(t, request(t, a, path, "", nil, 200).State == "SUCCEEDED", "caller A did not observe success")
		})

		return
	}

	const key = "calculation-1"

	// Leave the final operation queued until both squares are committed.
	compose("stop", "sum")
	submission := request(t, a, "/runs", key, numbers, 202)
	path := "/runs/" + submission.ID
	progress := runView{ID: submission.ID, State: "RUNNING", Total: 2, Completed: 2}
	host.Wait(t, 30*time.Second, "two committed squares", func() bool {
		return request(t, b, path, "", nil, 200) == progress
	})

	compose("kill", "-s", "SIGKILL", "caller-a")
	host.Require(t, compose("ps", "--status", "running", "-q", "caller-a") == "", "caller A is still running")
	compose("start", "sum")

	// Let B finish A's original run before submitting anything again.
	progress.State = "SUCCEEDED"
	progress.Result = 169
	host.Wait(t, 30*time.Second, "caller B to finish", func() bool {
		return request(t, b, path, "", nil, 200) == progress
	})
	t.Logf("Caller B completed %s with 169 after SIGKILL on A", path)

	host.Require(t, request(t, b, "/runs", key, numbers, 202) == submission, "replay created another run")
	request(t, b, "/runs", key, []int{12, 5}, 409)
	compose("start", "caller-a")
	a = "http://" + compose("port", "caller-a", "8080")
	host.Wait(t, 30*time.Second, "caller A to restart", func() bool { return online(a) })
	host.Require(t, request(t, a, path, "", nil, 200) == progress, "restarted caller A lost the result")

	logs := compose("logs", "--no-color", "square", "sum")

	for _, line := range []string{"5 squared = 25", "12 squared = 144", "Adding [25 144] = 169"} {
		host.Require(t, strings.Count(logs, line) == 1, "expected one execution of %q", line)
	}

	t.Log("Both callers agree. One run, two squares, one sum. Conflicting input returned 409.")
}
