// Package contracts defines the messages exchanged by the greeter and formatter.
package contracts

import (
	"errors"
	"strings"

	"github.com/stremovskyy/relay"
)

//go:generate go run github.com/stremovskyy/relay/cmd/relaygen -file contracts.go -out relay_gen.go
//relay:plan Welcome Request Greeting

//relay:service greeter
type Greeter interface {
	//relay:readonly
	Compose(relay.Call, Request) (Draft, error)
}

//relay:service formatter
type Formatter interface {
	//relay:readonly
	Render(relay.Call, Draft) (Greeting, error)
}

type Request struct {
	Name string `json:"name"`
}

func (r Request) Validate() error {
	if strings.TrimSpace(r.Name) == "" {
		return errors.New("name is required")
	}

	return nil
}

type Draft struct {
	Text string `json:"text"`
}
type Greeting struct {
	Text string `json:"text"`
}
