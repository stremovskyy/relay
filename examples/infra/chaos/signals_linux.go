package chaos

import (
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/stremovskyy/relay"
)

// The host only signals Linux demo containers. Consume a signal after the
// lease is durable, so a crash really exercises recovery of in-flight work.
func init() {
	if os.Getenv("RELAY_DEMO_CHAOS") != "1" {
		return
	}

	pending := make(chan os.Signal, 1)
	signal.Notify(pending, syscall.SIGUSR1, syscall.SIGUSR2)
	beforeAttempt = func(call relay.Call) error {
		select {
		case fault := <-pending:
			if fault == syscall.SIGUSR2 {
				log.Printf("chaos crash run=%s attempt=%d", call.RunID(), call.Attempt())
				os.Exit(70)
			}

			log.Printf("chaos error run=%s attempt=%d", call.RunID(), call.Attempt())

			return relay.Retry("demo_unavailable", time.Second)
		default:
			if call.Attempt() > 1 {
				log.Printf("chaos retry run=%s attempt=%d", call.RunID(), call.Attempt())
			}

			return nil
		}
	}
}
