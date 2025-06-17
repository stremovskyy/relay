package memory

import (
	"testing"

	"github.com/stremovskyy/relay/internal/storetest"
	"github.com/stremovskyy/relay/store"
)

func TestStoreContract(t *testing.T) { storetest.Run(t, func(*testing.T) store.Store { return New() }) }
