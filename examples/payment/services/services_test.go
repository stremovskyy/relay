package services_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/payment/contracts"
	"github.com/stremovskyy/relay/examples/payment/gateway"
	"github.com/stremovskyy/relay/examples/payment/services"
	"github.com/stremovskyy/relay/store/memory"
	bus "github.com/stremovskyy/relay/transport/memory"
)

func TestConfirmationMismatchResumesWithLookup(t *testing.T) {
	in := contracts.Request{
		PaymentID: "pay", CustomerID: "customer", AmountMinor: 100, Currency: "UAH", MethodRef: "method",
		Items: []contracts.Item{{SKU: "item", Quantity: 1, UnitMinor: 100}},
	}
	charge := contracts.Charged{
		PaymentID: in.PaymentID, CustomerID: in.CustomerID, AmountMinor: in.AmountMinor,
		Currency: in.Currency, ProviderPaymentID: "provider", Items: in.Items,
	}

	t.Run("banker", func(t *testing.T) {
		testConfirmation(t, contracts.BankerChargeOperation, in, "payment_confirmation_mismatch",
			func(amount int64) contracts.Charged {
				out := charge
				out.AmountMinor = amount

				return out
			}, func(client relay.EffectClient[contracts.Request, contracts.Charged]) relay.Service {
				return contracts.BindBanker(&services.Banker{Acquirer: client})
			})
	})
	t.Run("receipts", func(t *testing.T) {
		testConfirmation(t, contracts.ReceiptsRegisterOperation, charge, "receipt_confirmation_mismatch",
			func(amount int64) contracts.Completed {
				return contracts.Completed{
					PaymentID:   in.PaymentID,
					CustomerID:  in.CustomerID,
					ReceiptID:   "receipt",
					AmountMinor: amount,
					Currency:    in.Currency,
				}
			}, func(client relay.EffectClient[contracts.Charged, contracts.Completed]) relay.Service {
				return contracts.BindReceipts(&services.Receipts{Fiscal: client})
			})
	})
}

func testConfirmation[I, O any](
	t *testing.T,
	op relay.Operation[I, O],
	input I,
	code string,
	result func(int64) O,
	bind func(relay.EffectClient[I, O]) relay.Service,
) {
	var mu sync.Mutex
	var key string
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		calls++
		if calls == 1 {
			key = r.Header.Get("Idempotency-Key")

			if r.Method != http.MethodPost || key == "" {
				t.Error("expected a keyed POST")
			}
		} else if r.Method != http.MethodGet || r.Header.Get("Idempotency-Key") != key || r.URL.Path != "/operations/"+key {
			t.Error("expected a lookup of the original operation")
		}

		// Both the create and the first lookup confirm the wrong amount.
		if err := json.NewEncoder(w).Encode(result(97 + int64(calls))); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()

	adapter, err := gateway.NewHTTP[I, O](server.URL, "test", &http.Client{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}

	svc := bind(relay.EffectClient[I, O]{Name: "gateway", Adapter: adapter})
	w := relay.MustDefine("confirm", "v1", func(b *relay.Builder, in relay.Ref[I]) relay.Plan[O] {
		return relay.Plan[O]{Result: relay.CallTask(b, op, in)}
	})
	cfg := relay.Config{
		Namespace: "test", Service: svc.Name, Store: memory.New(), Transport: bus.New(),
		UnsafeDevelopment: true, Definitions: []relay.Definition{w},
	}
	ctx := context.Background()
	n, err := relay.New(cfg, svc)
	if err != nil {
		t.Fatal(err)
	}

	r, err := relay.Start(ctx, n, w, relay.Key{Tenant: "t", Value: "k"}, input)
	if err != nil {
		t.Fatal(err)
	}

	step := w.Definition().Result

	for i := 0; i < 2; i++ {
		if err := n.Tick(ctx); err != nil {
			t.Fatal(err)
		}

		view, err := n.Inspect(ctx, r.Tenant, r.ID)

		if err != nil || view.Snapshot.Code != code || view.Steps[step].Effects["gateway"] != "uncertain" {
			t.Fatalf("view=%+v err=%v", view, err)
		}

		n, err = relay.New(cfg, svc)
		if err != nil {
			t.Fatal(err)
		}

		if err := n.Resume(ctx, r.Tenant, r.ID, step); err != nil {
			t.Fatal(err)
		}
	}

	if err := n.Tick(ctx); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()

	if s, err := r.Snapshot(ctx); err != nil || s.State != relay.Succeeded || calls != 3 {
		t.Fatalf("snapshot=%+v calls=%d err=%v", s, calls, err)
	}
}
