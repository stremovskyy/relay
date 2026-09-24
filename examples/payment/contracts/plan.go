package contracts

import "github.com/stremovskyy/relay"

// Payment completes when the receipt is registered.
var Payment = relay.MustDefine("payment", "v2", func(b *relay.Builder, in relay.Ref[Request]) relay.Plan[Completed] {
	charged := relay.CallTask(b, BankerChargeOperation, in)
	completed := relay.CallTask(b, ReceiptsRegisterOperation, charged)
	notify := relay.CallTask(b, NotifierPaymentSucceededOperation, completed)

	return relay.Plan[Completed]{
		Result:       completed,
		AfterSuccess: []relay.Action{notify},
		// A failed receipt requires review before a refund.
		OnFailure: relay.Manual,
	}
})
