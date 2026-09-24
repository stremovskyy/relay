package main

import (
	"testing"

	"github.com/stremovskyy/relay"
	"github.com/stremovskyy/relay/examples/quickstart/contracts"
)

func TestGreeting(t *testing.T) {
	draft, err := compose(relay.Call{}, contracts.Request{Name: " Ada "})
	if err != nil {
		t.Fatal(err)
	}

	greeting, err := render(relay.Call{}, draft)

	if err != nil || greeting.Text != "Hello, Ada!" {
		t.Fatal(greeting, err)
	}
}
