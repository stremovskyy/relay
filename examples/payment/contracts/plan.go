package contracts

import "github.com/stremovskyy/relay"

// Payment completes when the receipt is registered.
var Payment = MustPay("payment", "v2", func(p *PayPlan) relay.Plan[Completed] {
	charged := p.Banker.Charge(p.Input)
	completed := p.Receipts.Register(charged)

	return relay.Plan[Completed]{
		Result:       completed,
		AfterSuccess: []relay.Action{p.Notifier.PaymentSucceeded(completed)},
		// A failed receipt requires review before a refund.
		OnFailure: relay.Manual,
	}
})
