package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stremovskyy/relay"
)

type testQueue struct {
	actions             []string
	claimErr, finishErr error
}

func (q *testQueue) check(context.Context) error { return q.claimErr }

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

type recoveringQueue struct {
	testQueue

	calls int
}

func (q *recoveringQueue) claim(ctx context.Context, s string) (delivery, bool, error) {
	q.calls++

	switch q.calls {
	case 1:
		return delivery{}, false, fmt.Errorf("connect: %w", driver.ErrBadConn)
	case 2:
		return q.testQueue.claim(ctx, s)
	default:
		return delivery{}, false, q.claimErr
	}
}

func TestConsumeRecoversAndReportsHealth(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	q := &recoveringQueue{}
	tr := Transport{queue: q, cfg: Config{PollInterval: time.Millisecond}}
	missing := &mysqldriver.MySQLError{Number: 1146}
	err := tr.Consume(ctx, "svc", func(context.Context, []byte) error {
		q.claimErr = missing

		return nil
	})
	h := tr.Health()

	if !errors.Is(err, missing) || q.calls != 3 || len(q.actions) != 1 || h.LastPoll.IsZero() ||
		h.LastDelivery.IsZero() ||
		h.LastFailure.Before(h.LastDelivery) {
		t.Fatalf("calls=%d actions=%v health=%+v err=%v", q.calls, q.actions, h, err)
	}
}

func TestQueueErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		err   error
		retry bool
	}{
		{&pgconn.PgError{Code: "57P01"}, true},
		{&pgconn.PgError{Code: "40001"}, true},
		{&pgconn.PgError{Code: "42P01"}, false},
		{&pgconn.PgError{Code: "42501"}, false},
		{&mysqldriver.MySQLError{Number: 1213}, true},
		{&mysqldriver.MySQLError{Number: 1142}, false},
		{context.Canceled, false},
	} {
		if transient(fmt.Errorf("queue: %w", tc.err)) != tc.retry {
			t.Errorf("wrong decision for %v", tc.err)
		}
	}
}
