package services

import (
	"context"
	"reflect"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/payment/contracts"
)

// Validate the gateway's answer before Relay checkpoints it. On a mismatch
// Resume must look up the same operation, never replay the original POST.
func confirm[I, O any](call relay.Call, client relay.EffectClient[I, O], in I, validate func(O) error) (O, error) {
	check := func(out O, err error) (O, error) {
		if err == nil {
			err = validate(out)
		}

		if err != nil {
			var zero O

			return zero, err
		}

		return out, nil
	}
	adapter := client.Adapter
	if adapter == nil {
		return client.Do(call, in)
	}

	client.Adapter = relay.AdapterFuncs[I, O]{
		ExecuteFunc: func(ctx context.Context, key relay.Invocation, input I) (O, error) {
			return check(adapter.Execute(ctx, key, input))
		},
		ResolveFunc: func(ctx context.Context, key relay.Invocation, input I) (O, error) {
			return check(adapter.Resolve(ctx, key, input))
		},
	}

	return client.Do(call, in)
}

type Banker struct {
	Acquirer relay.EffectClient[contracts.Request, contracts.Charged]
}

func (s *Banker) Charge(call relay.Call, in contracts.Request) (contracts.Charged, error) {
	return confirm(call, s.Acquirer, in, func(out contracts.Charged) error {
		if out.PaymentID != in.PaymentID || out.CustomerID != in.CustomerID || out.AmountMinor != in.AmountMinor ||
			out.Currency != in.Currency ||
			!reflect.DeepEqual(out.Items, in.Items) {
			return relay.Attention("payment_confirmation_mismatch")
		}

		return nil
	})
}

type Receipts struct {
	Fiscal relay.EffectClient[contracts.Charged, contracts.Completed]
}

func (s *Receipts) Register(call relay.Call, in contracts.Charged) (contracts.Completed, error) {
	return confirm(call, s.Fiscal, in, func(out contracts.Completed) error {
		if out.PaymentID != in.PaymentID || out.CustomerID != in.CustomerID || out.AmountMinor != in.AmountMinor ||
			out.Currency != in.Currency {
			return relay.Attention("receipt_confirmation_mismatch")
		}

		return nil
	})
}

type Notifier struct {
	Push relay.EffectClient[contracts.Completed, contracts.Submission]
}

func (s *Notifier) PaymentSucceeded(call relay.Call, in contracts.Completed) (contracts.Submission, error) {
	return s.Push.Do(call, in)
}
