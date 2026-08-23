//go:build relay_payment_integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/payment/contracts"
)

// Only the external gateways are test doubles. Run the actual payment command
// in separate processes so workers share only their configured MySQL and Redis.
func TestPaymentIntegration(t *testing.T) {
	// The CLI resolves the database and Redis settings as usual. The process
	// environment overrides every provider URL and token before it starts.
	t.Setenv("RELAY_NAMESPACE", "payment-test-"+rand.Text())
	t.Setenv("RELAY_TENANT", "integration")
	t.Setenv("RELAY_HMAC_KEY", rand.Text()+rand.Text())
	want := paymentGateways(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	bin := filepath.Join(t.TempDir(), "payment")

	if out, err := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build payment: %v\n%s", err, out)
	}

	worker := func(role string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, bin, "-service", role)
		var log bytes.Buffer
		cmd.Stderr = &log

		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}

		t.Cleanup(func() {
			_ = cmd.Process.Signal(os.Interrupt)

			if err := cmd.Wait(); err != nil {
				t.Errorf("%s worker: %v\n%s", role, err, log.String())
			}
		})
	}
	command := func(args ...string) relay.Snapshot {
		t.Helper()
		cmd := exec.CommandContext(ctx, bin, append([]string{"-client"}, args...)...)
		var log bytes.Buffer
		cmd.Stderr = &log
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("payment: %v\n%s", err, log.String())
		}

		var snap relay.Snapshot

		if err := json.Unmarshal(out, &snap); err != nil {
			t.Fatalf("payment: %v", err)
		}

		return snap
	}

	start := []string{"-key", "checkout-1", "-payment-id", want.PaymentID, "-method", "method-1"}
	run := command(start...)

	if run.ID == "" || run.State != relay.Accepted {
		t.Fatalf("expected durable acceptance before workers start, got %+v", run)
	}

	if replay := command(start...); replay.ID != run.ID {
		t.Fatalf("duplicate checkout created another run %q", replay.ID)
	}

	t.Log("The repeated checkout returned the same run ID.")

	// Payment must finish even with the notifier offline.
	worker("banker")
	worker("receipts")
	main := command("-run", run.ID)

	for !main.State.Terminal() {
		select {
		case <-ctx.Done():
			t.Fatal("payment did not finish", main.State)
		case <-time.After(100 * time.Millisecond):
			main = command("-run", run.ID)
		}
	}

	var got contracts.Completed

	if err := json.Unmarshal(main.Result, &got); err != nil || got != want || main.State != relay.Succeeded {
		t.Fatalf("payment result: %+v, err=%v", main, err)
	}

	var after string

	for id, step := range main.Steps {
		if step.AfterSuccess {
			after = id
		}
	}

	if after == "" || main.Steps[after].State != "waiting" {
		t.Fatalf("expected pending notification, got %+v", main.Steps)
	}

	t.Logf("Recovered the charge after a lost response. Receipt %s is ready with the notifier offline.", got.ReceiptID)

	worker("notifier")

	for {
		snap := command("-run", run.ID)

		if snap.State != relay.Succeeded || !bytes.Equal(snap.Result, main.Result) {
			t.Fatalf("notification changed payment outcome: %+v", snap)
		}

		if snap.Steps[after].State == "succeeded" {
			t.Log("The notifier finished later. The payment result stayed the same.")

			break
		}

		select {
		case <-ctx.Done():
			t.Fatalf("notification did not complete: %+v", snap.Steps)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func paymentGateways(t *testing.T) contracts.Completed {
	t.Helper()
	in := contracts.Request{
		PaymentID: "payment-1", CustomerID: "customer-001", MethodRef: "method-1", AmountMinor: 25900, Currency: "UAH",
		Items: []contracts.Item{{SKU: "service", Quantity: 1, UnitMinor: 25900}},
	}
	charged := contracts.Charged{
		PaymentID: in.PaymentID, CustomerID: in.CustomerID, AmountMinor: in.AmountMinor, Currency: in.Currency,
		ProviderPaymentID: "charge-1", Items: in.Items,
	}
	completed := contracts.Completed{
		PaymentID: in.PaymentID, CustomerID: in.CustomerID, AmountMinor: in.AmountMinor, Currency: in.Currency, ReceiptID: "receipt-1",
	}
	// An ambiguous POST followed by a lookup miss must only be retried by GET.
	calls := []struct {
		method, gateway string
		input           any
		status          int
		output          any
	}{
		{"POST", "acquirer", in, 502, nil},
		{"GET", "acquirer", nil, 404, nil},
		{"GET", "acquirer", nil, 200, charged},
		{"POST", "fiscal", charged, 201, completed},
		{"POST", "push", completed, 200, contracts.Submission{ProviderMessageID: "push-1"}},
	}
	var mu sync.Mutex
	var chargeKey string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		if len(calls) == 0 {
			t.Errorf("unexpected extra request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusConflict)

			return
		}

		want := calls[0]
		calls = calls[1:]
		path := "/" + want.gateway + "/operations"
		key := r.Header.Get("Idempotency-Key")
		if want.method == "GET" {
			path += "/" + chargeKey

			if key != chargeKey {
				t.Error("charge lookup changed the operation key")
			}
		} else if want.gateway == "acquirer" {
			chargeKey = key
		}

		if r.Method != want.method || r.URL.Path != path || key == "" ||
			r.Header.Get("Authorization") != "Bearer test-"+want.gateway {
			t.Errorf(
				"expected authenticated %s %s with an operation key, got %s %s",
				want.method,
				path,
				r.Method,
				r.URL.Path,
			)
			w.WriteHeader(http.StatusConflict)

			return
		}

		var body []byte

		if want.input != nil {
			body, _ = json.Marshal(want.input)
		}

		if got, err := io.ReadAll(r.Body); err != nil || !bytes.Equal(got, body) {
			t.Errorf("%s input: got %s, want %s, err=%v", want.gateway, got, body, err)
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(want.status)

		if want.output != nil {
			if err := json.NewEncoder(w).Encode(want.output); err != nil {
				t.Error(err)
			}
		}
	}))
	t.Cleanup(func() {
		server.Close()

		if len(calls) != 0 {
			t.Errorf("missing %d gateway calls, next is %s %s", len(calls), calls[0].method, calls[0].gateway)
		}
	})

	for _, name := range []string{"acquirer", "fiscal", "push"} {
		t.Setenv(strings.ToUpper(name)+"_URL", server.URL+"/"+name)
		t.Setenv(strings.ToUpper(name)+"_TOKEN", "test-"+name)
	}

	return completed
}
