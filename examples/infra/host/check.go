//go:build relay_demo

package host

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

func CheckProject(t *testing.T, demo string) Project {
	t.Helper()

	project, err := OpenProject(demo)
	if err != nil {
		t.Fatal(err)
	}

	return project
}

func CheckDashboard(t *testing.T, project Project) string {
	t.Helper()

	dashboard, err := StartDashboard(project, "0")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = dashboard.Close() })

	return dashboard.URL
}

func Compose(t *testing.T, project Project, args ...string) string {
	t.Helper()

	out, err := project.Compose(t.Context(), args...)
	if err != nil {
		t.Fatal(err)
	}

	return out
}

func Require(t *testing.T, ok bool, format string, args ...any) {
	t.Helper()

	if !ok {
		t.Fatalf(format, args...)
	}
}

func Wait(t *testing.T, timeout time.Duration, description string, ready func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if ready() {
			return
		}

		time.Sleep(150 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for %s", description)
}

var Client = &http.Client{Timeout: 50 * time.Second}

func Request(ctx context.Context, base, path string, body any, headers map[string]string) (*http.Response, error) {
	method := http.MethodGet

	var data []byte

	if body != nil {
		method = http.MethodPost

		var err error
		data, err = json.Marshal(body)
		if err != nil {
			return nil, err
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}

	if body != nil {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", base)
	}

	for name, value := range headers {
		req.Header.Set(name, value)
	}

	return Client.Do(req)
}

func Read(t *testing.T, response *http.Response, status int) []byte {
	t.Helper()

	defer response.Body.Close()

	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}

	if response.StatusCode != status {
		t.Fatalf("%s: want HTTP %d, got %d: %.150s", response.Request.URL.Path, status, response.StatusCode, data)
	}

	return data
}

func Call(t *testing.T, base, path string, body any, status int) []byte {
	t.Helper()

	response, err := Request(t.Context(), base, path, body, nil)
	if err != nil {
		t.Fatal(err)
	}

	return Read(t, response, status)
}

func Decode[T any](t *testing.T, data []byte) T {
	t.Helper()

	var result T

	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}

	return result
}

func CheckChaos() bool {
	return os.Getenv("CHAOS") == "check"
}

func Queue(namespace, role string) string {
	return fmt.Sprintf("asynq:{relay.%d.%s.%s}:pending", len(namespace), namespace, role)
}

func Pending(t *testing.T, project Project, queue string) int {
	t.Helper()

	size, err := strconv.Atoi(Compose(t, project, "exec", "-T", "redis", "redis-cli", "LLEN", queue))
	if err != nil {
		t.Fatal(err)
	}

	return size
}

// VerifyChaos runs the same request under each fault and verifies that it
// reached the affected worker before allowing the request to complete.
func VerifyChaos(t *testing.T, project Project, namespace, role string, calculate func(*testing.T, string, int)) {
	t.Helper()

	for i, kind := range faults {
		started := time.Now()
		worker, restore, err := project.inject(t.Context(), role, kind)
		if err != nil {
			t.Fatal(err)
		}

		done := make(chan struct{})
		go func() {
			defer close(done)

			t.Run(kind, func(t *testing.T) { calculate(t, kind, i) })
		}()

		var checkErr error

		switch kind {
		case "crash":
			checkErr = recoverWhileRunning(t.Context(), project, done)
		case "delay", "network":
			checkErr = verifyBlocked(t.Context(), project, Queue(namespace, role), done)
		}

		restoreErr := restore()
		<-done

		if checkErr != nil || restoreErr != nil {
			t.Fatalf("%s: check=%v restore=%v", kind, checkErr, restoreErr)
		}

		if kind == "error" || kind == "crash" {
			verifyRetry(t, worker, kind)
		}

		t.Logf("[chaos] %s recovered after %s in %.2fs", role, kind, time.Since(started).Seconds())
	}
}

func recoverWhileRunning(ctx context.Context, project Project, done <-chan struct{}) error {
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()

	for {
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			if err := project.restartCrashed(ctx); err != nil {
				return err
			}
		}
	}
}

func verifyBlocked(ctx context.Context, project Project, queue string, done <-chan struct{}) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	for {
		select {
		case <-done:
			return fmt.Errorf("request completed while the worker was unavailable")
		case <-ctx.Done():
			return fmt.Errorf("no work reached %s: %w", queue, ctx.Err())
		default:
		}

		out, err := project.Compose(ctx, "exec", "-T", "redis", "redis-cli", "LLEN", queue)
		if err != nil {
			return err
		}

		pending, err := strconv.Atoi(out)
		if err != nil {
			return err
		}

		if pending > 0 {
			select {
			case <-done:
				return fmt.Errorf("request completed with queued work on %s", queue)
			case <-time.After(2 * time.Second):
				return nil
			}
		}

		time.Sleep(150 * time.Millisecond)
	}
}

func verifyRetry(t *testing.T, worker, kind string) {
	t.Helper()

	log, err := docker(t.Context(), 20*time.Second, "logs", "--tail", "200", worker)
	if err != nil {
		t.Fatal(err)
	}

	match := regexp.MustCompile(`chaos ` + kind + ` run=(\S+) attempt=1`).FindStringSubmatch(log)
	Require(t, len(match) == 2, "no logged %s on first attempt of %s", kind, worker)
	Require(t, strings.Contains(log, "chaos retry run="+match[1]+" attempt=2"), "no retry of run %s", match[1])
}
