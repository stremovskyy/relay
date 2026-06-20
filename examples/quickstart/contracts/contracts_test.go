package contracts

import (
	"errors"
	"testing"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store/memory"
	bus "github.com/stremovskyy/relay/transport/memory"
)

type nilGreeter struct{}

func (*nilGreeter) Compose(relay.Call, Request) (Draft, error) { return Draft{}, nil }
func TestGeneratedBindingRejectsNil(t *testing.T) {
	var typed *nilGreeter

	for _, server := range []Greeter{nil, typed} {
		binding := BindGreeter(server) // must not panic before New can report it
		_, err := relay.New(
			relay.Config{
				Namespace:         "test",
				Service:           "greeter",
				Store:             memory.New(),
				Transport:         bus.New(),
				UnsafeDevelopment: true,
				Definitions:       []relay.Definition{Welcome},
			},
			binding,
		)
		if err == nil {
			t.Fatal("accepted a nil implementation")
		}
	}
}

func TestGeneratedPlanRejectsNilBuilder(t *testing.T) {
	if _, err := DefineWelcome("invalid", "v1", nil); !errors.Is(err, relay.ErrInvalidPlan) {
		t.Fatal(err)
	}
}
