package gorm

import (
	"testing"

	"github.com/stremovskyy/relay"
)

func TestInvalidArguments(t *testing.T) {
	if _, err := Store(nil); err == nil {
		t.Fatal("nil database accepted")
	}

	if _, err := In(relay.Transaction{}, nil); err == nil {
		t.Fatal("nil database accepted")
	}

	_, err := Local[int](relay.Call{}, "test", nil, nil)
	if err == nil {
		t.Fatal("zero call accepted")
	}
}
