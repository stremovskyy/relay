package main

import (
	"context"

	"github.com/stremovskyy/relay"
)

const tenant = "demo"

type response struct {
	ID        string       `json:"id"`
	State     relay.Status `json:"state,omitempty"`
	Completed int          `json:"items_completed,omitempty"`
	Total     int          `json:"items_total,omitempty"`
	Result    *int         `json:"result,omitempty"`
	Code      string       `json:"code,omitempty"`
}

type calculator struct {
	node *relay.Node
	flow relay.WorkflowClient[[]int, int]
}

func (c calculator) submit(ctx context.Context, key string, numbers []int) (string, error) {
	run, err := c.flow.ForTenant(tenant).WithKey(key).WithInput(numbers).Submit(ctx)

	return run.ID, err
}

func (c calculator) read(ctx context.Context, id string) (response, error) {
	run := relay.Get[int](c.node, tenant, id)
	status, err := run.Status(ctx)
	if err != nil {
		return response{}, err
	}

	body := response{
		ID: run.ID, State: status.State, Code: status.Code,
		Completed: status.ItemsCompleted, Total: status.ItemsTotal,
	}

	if status.State == relay.Succeeded {
		result, err := run.Wait(ctx)
		if err != nil {
			return response{}, err
		}

		body.Result = &result
	}

	return body, nil
}
