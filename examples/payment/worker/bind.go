// Package worker wires a payment service to its configured gateway.
package worker

import (
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/payment/contracts"
	"github.com/stremovskyy/relay/examples/payment/gateway"
	"github.com/stremovskyy/relay/examples/payment/services"
)

// Bind reads only the credentials for this worker.
func Bind(role string) (relay.Service, error) {
	switch role {
	case "banker":
		acquirer, err := client[contracts.Request, contracts.Charged]("ACQUIRER", "acquirer.charge.v1")
		if err != nil {
			return relay.Service{}, err
		}

		return contracts.BindBanker(&services.Banker{Acquirer: acquirer}), nil

	case "receipts":
		fiscal, err := client[contracts.Charged, contracts.Completed]("FISCAL", "fiscal.register.v1")
		if err != nil {
			return relay.Service{}, err
		}

		return contracts.BindReceipts(&services.Receipts{Fiscal: fiscal}), nil

	case "notifier":
		push, err := client[contracts.Completed, contracts.Submission]("PUSH", "push.submit.v1")
		if err != nil {
			return relay.Service{}, err
		}

		return contracts.BindNotifier(&services.Notifier{Push: push}), nil

	default:
		return relay.Service{}, fmt.Errorf("unknown payment service %q", role)
	}
}

func client[I, O any](prefix, name string) (relay.EffectClient[I, O], error) {
	adapter, err := gateway.NewHTTP[I, O](
		os.Getenv(prefix+"_URL"),
		os.Getenv(prefix+"_TOKEN"),
		&http.Client{Timeout: 12 * time.Second},
	)
	if err != nil {
		return relay.EffectClient[I, O]{}, fmt.Errorf("%s: %w", prefix, err)
	}

	return relay.EffectClient[I, O]{Name: name, Adapter: adapter}, nil
}
