package contracts

import (
	"errors"
	"strings"
	"testing"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/store/memory"
	bus "github.com/stremovskyy/relay/transport/memory"
)

type notifications struct{}

func (*notifications) Welcome(relay.Call, Active) (relay.Unit, error) { return relay.Unit{}, nil }

func TestGeneratedBindingRejectsNil(t *testing.T) {
	var typed *notifications

	for _, server := range []Notifications{nil, typed} {
		binding := BindNotifications(server) // must not panic before New can report it
		_, err := relay.New(
			relay.Config{
				Namespace:         "test",
				Service:           "notifications",
				Store:             memory.New(),
				Transport:         bus.New(),
				UnsafeDevelopment: true,
				Definitions:       []relay.Definition{Creation},
			},
			binding,
		)

		if err == nil || !strings.Contains(err.Error(), "nil service implementation") {
			t.Fatalf("expected nil service implementation error, got %v", err)
		}
	}
}

func TestGeneratedPlanRejectsNilBuilder(t *testing.T) {
	if _, err := DefineCreate("invalid", "v1", nil); !errors.Is(err, relay.ErrInvalidPlan) {
		t.Fatal(err)
	}
}
