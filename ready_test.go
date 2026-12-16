package relay

import (
	"context"
	"testing"
	"time"

	"github.com/stremovskyy/relay/store"
)

func TestReadyQueueCoalescesClaimsAndPreservesConcurrentCommit(t *testing.T) {
	q := newReadyQueue(1)
	a := store.Key{Run: "a"}
	b := store.Key{Run: "b"}

	offerTwice := func() {
		t.Helper()

		for range 2 {
			if !q.offer(a) {
				t.Fatal("rejected a repeated hint")
			}
		}
	}

	offerTwice()

	if q.offer(b) || q.begin(a, false) {
		t.Fatal("duplicate or overflow lost the pending hint")
	}

	if key := <-q.keys; key != a || !q.begin(key, true) || q.begin(key, false) {
		t.Fatal("concurrent claim")
	}

	offerTwice()

	if !q.finish(a) || len(q.keys) != 1 {
		t.Fatal("a racing commit needs exactly one more claim")
	}

	if !q.begin(<-q.keys, true) || !q.offer(b) || !q.offer(a) || q.finish(a) {
		t.Fatal("expected scan fallback when a follow-up does not fit")
	}

	if !q.begin(a, false) || !q.finish(a) || !q.begin(<-q.keys, true) || !q.finish(b) || len(q.state) != 0 {
		t.Fatal("stale reservation after fallback")
	}
}

func TestLocalCommitAvoidsFullScan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	c, flow := batchWorker(t, func(_ Call, x int) (int, error) { return x * x, nil })
	n := c.nodes[0]
	n.cfg.PollInterval = time.Hour
	scans := make(chan struct{}, 2)
	n.cfg.Store = observedScan{n.cfg.Store, scans}
	client := registered(t, n, flow).ForTenant("demo")

	if err := n.Start(ctx); err != nil {
		t.Fatal(err)
	}

	defer n.Stop()

	<-scans // initial recovery
	run, err := client.WithInput([]int{4}).Submit(ctx)
	if err != nil {
		t.Fatal(err)
	}

	result, err := run.Wait(ctx)

	if err != nil || len(result) != 1 || result[0] != 16 {
		t.Fatal(result, err)
	}

	if len(scans) != 0 {
		t.Fatal("known runnable key triggered another journal scan")
	}
}

func TestReadyQueueRefreshPreservesInFlightClaim(t *testing.T) {
	q := newReadyQueue(2)
	active, pending := store.Key{Run: "active"}, store.Key{Run: "pending"}

	if !q.begin(active, false) || !q.offer(active) || !q.offer(pending) {
		t.Fatal("expected active claim and queued hint")
	}

	q.discardQueued()

	if len(q.keys) != 0 || !q.begin(pending, false) || q.begin(active, false) {
		t.Fatal("scan should accept only the previously queued key")
	}

	if !q.finish(pending) || !q.finish(active) || len(q.keys) != 1 || <-q.keys != active {
		t.Fatal("concurrent commit lost on refresh")
	}
}
