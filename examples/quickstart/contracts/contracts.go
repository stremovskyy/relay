// Package contracts defines the messages exchanged by the greeter and formatter.
package contracts

import (
	"errors"
	"strings"
)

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
