package sql

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stremovskyy/relay"
)

type testQueue struct {
	actions             []string
	claimErr, finishErr error
}

func (q *testQueue) publish(context.Context, string, []byte) error {
	return errors.New("unexpected publish")
}

func (q *testQueue) claim(context.Context, string) (delivery, bool, error) {
	return delivery{id: 7, attempt: 3, body: []byte("work")}, q.claimErr == nil, q.claimErr
}

func (q *testQueue) remove(_ context.Context, d delivery) error {
	q.actions = append(q.actions, fmt.Sprintf("remove %d/%d", d.id, d.attempt))

	return q.finishErr
}

func (q *testQueue) park(_ context.Context, d delivery) error {
	q.actions = append(q.actions, fmt.Sprintf("park %d/%d", d.id, d.attempt))

	return q.finishErr
}

func TestDelivery(t *testing.T) {
	failure := errors.New("queue unavailable")
	unauthorized := fmt.Errorf("accept: %w", relay.ErrUnauthorized)

	for _, tc := range []struct {
		name                  string
		claim, accept, finish error
		want                  string
		wantErr               error
	}{
		{"accepted", nil, nil, nil, "[accept work remove 7/3]", nil},
		{"retry", nil, errors.New("temporary"), nil, "[accept work]", nil},
		{"unauthorized", nil, unauthorized, nil, "[accept work park 7/3]", nil},
		{"claim error", failure, nil, nil, "[]", failure},
		{"remove error", nil, nil, failure, "[accept work remove 7/3]", failure},
		{"park error", nil, unauthorized, failure, "[accept work park 7/3]", failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &testQueue{claimErr: tc.claim, finishErr: tc.finish}
			tr := Transport{queue: q}
			found, err := tr.deliver(t.Context(), "worker", func(_ context.Context, body []byte) error {
				q.actions = append(q.actions, "accept "+string(body))

				return tc.accept
			})

			if found != (tc.claim == nil) || !errors.Is(err, tc.wantErr) || fmt.Sprint(q.actions) != tc.want {
				t.Fatalf("found=%v err=%v actions=%v", found, err, q.actions)
			}
		})
	}
}
