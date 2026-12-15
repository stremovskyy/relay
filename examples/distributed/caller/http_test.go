package main

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/adapters/memory"
)

func TestRuns(t *testing.T) {
	service := relay.NewService("caller")
	calls := 0
	first := relay.NewOperation(service, "first", relay.Func(func(numbers []int) int {
		calls++

		return numbers[0]
	})).ReadOnly()

	node, err := relay.NewNode(memory.Config("http")).Service(service).Build()
	if err != nil {
		t.Fatal(err)
	}

	flow := relay.Pipe[[]int, int]("test").Then(first).MustBuild()
	client, err := relay.Register(node, flow)
	if err != nil {
		t.Fatal(err)
	}

	api := routes(calculator{node, client})

	request := func(method, path, body string, status int, keys ...string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))

		for _, key := range keys {
			req.Header.Add("Idempotency-Key", key)
		}

		w := httptest.NewRecorder()
		api.ServeHTTP(w, req)

		if w.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, w.Code, status, w.Body)
		}

		return w
	}

	request("POST", "/runs", "[0]", 400)
	request("POST", "/runs", "[0]", 400, " ")
	request("POST", "/runs", "[0]", 400, "one", "two")
	request("POST", "/runs", "[0]", 400, strings.Repeat("k", 513))
	request("GET", "/runs/"+strings.Repeat("0", 64), "", 404)

	for _, input := range []string{
		"null", "[]", "[null]", "[1.5]", "[1] [2]", "[1," + strings.Repeat("0,", 255) + "0]",
		"[" + strconv.Itoa(math.MaxInt) + "]", "[" + strconv.Itoa(math.MinInt) + "]",
		strings.Repeat(" ", 8192) + "[1]",
	} {
		request("POST", "/runs", input, 400, "same")
	}

	send := func() string {
		w := request("POST", "/runs", "[0,-2]", http.StatusAccepted, "same")
		var body response

		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || len(body.ID) != 64 ||
			w.Header().Get("Location") != "/runs/"+body.ID {
			t.Fatalf("invalid submission %s", w.Body)
		}

		return w.Header().Get("Location")
	}

	path := send()

	if send() != path {
		t.Fatal("in-flight replay changed run ID")
	}

	request("POST", "/runs", "[1]", 409, "same")
	request("GET", path, "", 200)

	if err := node.Tick(t.Context()); err != nil {
		t.Fatal(err)
	}

	if send() != path || calls != 1 {
		t.Fatalf("expected one execution, got %d", calls)
	}

	w := request("GET", path, "", 200)
	var body response

	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.State != relay.Succeeded ||
		body.Result == nil || *body.Result != 0 {
		t.Fatalf("missing zero result: %s", w.Body)
	}
}
