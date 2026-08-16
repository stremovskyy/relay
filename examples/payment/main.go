// The banker confirms the charge. The notifier runs after receipt registration.
package main

import (
	"context"
	"flag"
	"log"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/internal/local"
	"github.com/stremovskyy/relay/examples/payment/contracts"
	paymentworker "github.com/stremovskyy/relay/examples/payment/worker"
)

var (
	paymentID = flag.String("payment-id", "", "sandbox payment ID")
	method    = flag.String("method", "", "sandbox payment method reference")
	id        = flag.String("run", "", "read an existing payment")
)

func main() {
	local.Parse()
	const namespace = "payments-native-v2"

	if *local.Client {
		if *id == "" && (*local.Key == "" || *paymentID == "" || *method == "") {
			log.Fatal("provide -key, -payment-id and -method to submit, or -run to read")
		}

		local.Run(namespace, contracts.Payment, pay, relay.Provide("banker"))

		return
	}

	if *local.Service == "" {
		log.Fatal("choose -service banker, receipts or notifier, or use -client")
	}

	worker, err := paymentworker.Bind(*local.Service)
	if err != nil {
		log.Fatal(err)
	}

	local.Run(namespace, contracts.Payment, nil, worker)
}

func pay(ctx context.Context, node *relay.Node, key relay.Key) error {
	if *id != "" {
		run := relay.Get[contracts.Completed](node, key.Tenant, *id)

		return local.Snapshot(ctx, run)
	}

	client := contracts.NewPayClient(node, contracts.Payment)
	run, err := client.Pay(ctx, key, contracts.Request{
		PaymentID: *paymentID, CustomerID: "customer-001", MethodRef: *method,
		AmountMinor: 25900, Currency: "UAH",
		Items: []contracts.Item{{SKU: "service", Quantity: 1, UnitMinor: 25900}},
	})
	if err != nil {
		return err
	}

	return local.Snapshot(ctx, run)
}
