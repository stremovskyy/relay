package contracts

import "github.com/stremovskyy/relay"

// Payment contains no runtime I/O. The notifier is outside the main outcome.
var Payment = MustPay("payment", "v2", func(p *PayPlan) relay.Plan[Completed] {
	charged := p.Banker.Charge(p.Input)
	completed := p.Receipts.Register(charged)

	return relay.Plan[Completed]{
		Result:       completed,
		AfterSuccess: []relay.Action{p.Notifier.PaymentSucceeded(completed)},
		// A fiscal error does NOT automatically authorize a refund.
		OnFailure: relay.Manual,
	}
})
