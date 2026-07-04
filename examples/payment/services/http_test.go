package services

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
)

type gatewayResult struct {
	ID string `json:"id"`
}

func (r gatewayResult) Validate() error {
	if r.ID == "" {
		return errors.New("ID required")
	}

	return nil
}

func testGateway(t *testing.T, h http.HandlerFunc) *HTTP[string, gatewayResult] {
	t.Helper()
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	adapter, err := NewHTTP[string, gatewayResult](server.URL, "test-token", &http.Client{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}

	return adapter
}

func requireKind(t *testing.T, err error, kind relay.ErrorKind) {
	t.Helper()
	var failure *relay.Failure

	if !errors.As(err, &failure) || failure.Kind != kind {
		t.Fatalf("got %v; want %s", err, kind)
	}
}

func TestGatewayExecuteAndResolve(t *testing.T) {
	var posts, gets atomic.Int32
	adapter := testGateway(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Idempotency-Key") != "logical-123" || r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("missing stable identity/authorization")
		}

		switch r.Method {
		case http.MethodPost:
			posts.Add(1)

			if r.URL.Path != "/operations" {
				t.Error(r.URL.Path)
			}

			body, _ := io.ReadAll(r.Body)

			if string(body) != `"input"` {
				t.Error("wrong request payload")
			}

		case http.MethodGet:
			gets.Add(1)

			if r.URL.Path != "/operations/logical-123" {
				t.Error(r.URL.Path)
			}

		default:
			t.Error("unexpected verb")
		}

		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"confirmed"}`)
	})
	k := relay.Invocation{Key: "logical-123"}
	a, err := adapter.Execute(context.Background(), k, "input")

	if err != nil || a.ID != "confirmed" {
		t.Fatalf("execute: %v %v", a, err)
	}

	b, err := adapter.Resolve(context.Background(), k, "input")

	if err != nil || b != a {
		t.Fatalf("resolve: %v %v", b, err)
	}

	if posts.Load() != 1 || gets.Load() != 1 {
		t.Fatal("Resolve must not execute")
	}
}

func TestGatewayResponseClassification(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		kind   relay.ErrorKind
	}{
		{"not-found", 404, `{}`, relay.Uncertain},
		{"pending", 202, `{}`, relay.Pending},
		{"refusal", 422, `{"state":"rejected"}`, relay.Rejected},
		{"ambiguous-refusal", 422, `{"error":"maybe"}`, relay.Uncertain},
		{"idempotency-conflict", 409, `{}`, relay.NeedsAttention},
		{"credentials", 401, `{}`, relay.NeedsAttention},
		{"server-error", 500, `{"id":"not-confirmed"}`, relay.Uncertain},
		{"trailing-data", 200, `{"id":"ok"} {}`, relay.Uncertain},
		{"extra-fields", 200, `{"id":"ok","unexpected":1}`, relay.Uncertain},
		{"null-output", 200, `null`, relay.NeedsAttention},
		{"invalid-output", 200, `{}`, relay.NeedsAttention},
		{"oversize", 200, strings.Repeat(" ", (1<<20)+1), relay.Uncertain},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			adapter := testGateway(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					posts.Add(1)
				}

				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			_, err := adapter.Resolve(context.Background(), relay.Invocation{Key: "key"}, "input")
			requireKind(t, err, tc.kind)

			if posts.Load() != 0 {
				t.Fatal("lookup must never become a new operation")
			}
		})
	}
}

func TestGatewayDoesNotRedirectCredentials(t *testing.T) {
	var calls atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer other.Close()

	adapter := testGateway(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	})
	_, err := adapter.Execute(context.Background(), relay.Invocation{Key: "key"}, "input")
	requireKind(t, err, relay.Uncertain)

	if calls.Load() != 0 {
		t.Fatal("followed provider redirect")
	}
}

func TestGatewayConfigAndCancellation(t *testing.T) {
	for _, endpoint := range []string{"", "//example.com", "http://example.com", "https://user:password@example.com", "https://example.com?a=b"} {
		if _, err := NewHTTP[string, gatewayResult](endpoint, "token", &http.Client{Timeout: time.Second}); err == nil {
			t.Errorf("accepted %q", endpoint)
		}
	}

	for _, client := range []*http.Client{nil, {}} {
		if _, err := NewHTTP[string, gatewayResult]("https://example.com", "token", client); err == nil {
			t.Fatal("missing timeout accepted")
		}
	}

	if _, err := NewHTTP[string, gatewayResult]("https://example.com", "bad\nheader", &http.Client{Timeout: time.Second}); err == nil {
		t.Fatal("unsafe token accepted")
	}

	adapter := testGateway(t, func(w http.ResponseWriter, r *http.Request) { t.Error("cancelled request transmitted") })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := adapter.Execute(ctx, relay.Invocation{Key: "key"}, "input")
	requireKind(t, err, relay.Uncertain)
	_, err = adapter.Execute(context.Background(), relay.Invocation{}, "input")
	requireKind(t, err, relay.NeedsAttention)
}
