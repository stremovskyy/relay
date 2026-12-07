package control

import (
	"os"
	"sync"
	"time"

	"github.com/hibiken/asynq"
	transport "github.com/stremovskyy/relay/adapters/asynq"
	"github.com/stremovskyy/relay/examples/prism"
)

// Queues samples broker deliveries separately from application handlers.
// All browsers on a caller share the last observation.
type Queues struct {
	mu         sync.Mutex
	refreshing bool
	measured   time.Time
	data       map[string]Queue
}

type Queue struct {
	Pending, Active int
	OldestMillis    int64
}

func (q *Queues) Read(b Broker) map[string]Queue {
	q.mu.Lock()
	defer q.mu.Unlock()

	age := time.Since(q.measured)

	if age >= time.Second && !q.refreshing {
		q.refreshing = true
		go q.refresh(b)
	}

	if age > 4*time.Second {
		return nil
	}

	return q.data
}

func (q *Queues) refresh(b Broker) {
	inspector := asynq.NewInspectorFromRedisClient(b.Client)
	data := make(map[string]Queue)

	for role := range prism.Slots {
		name, err := transport.Queue(os.Getenv("RELAY_NAMESPACE"), role)
		if err != nil {
			continue
		}

		if info, err := inspector.GetQueueInfo(name); err == nil {
			data[role] = Queue{Pending: info.Pending, Active: info.Active, OldestMillis: info.Latency.Milliseconds()}
		}
	}

	q.mu.Lock()
	q.measured = time.Now()
	q.data = data
	q.refreshing = false
	q.mu.Unlock()
}
