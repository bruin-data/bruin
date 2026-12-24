package bruincloud

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

func (c *APIClient) ListTasks(ctx context.Context, query map[string]any) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, "/tasks", query)
}

func (c *APIClient) GetTask(ctx context.Context, id int) (json.RawMessage, error) {
	return c.operationJSON(ctx, http.MethodGet, fmt.Sprintf("/tasks/%d", id), nil)
}

func (c *APIClient) CreateTask(ctx context.Context, fields map[string]json.RawMessage) (json.RawMessage, error) {
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodPost, "/tasks", fields, &result)
	return result, err
}

func (c *APIClient) UpdateTask(ctx context.Context, id int, fields map[string]json.RawMessage) (json.RawMessage, error) {
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodPatch, fmt.Sprintf("/tasks/%d", id), fields, &result)
	return result, err
}

// TriggerTask runs the task once now, without moving its schedule.
func (c *APIClient) TriggerTask(ctx context.Context, id int) (json.RawMessage, error) {
	var result json.RawMessage
	err := c.doRequest(ctx, http.MethodPost, fmt.Sprintf("/tasks/%d/trigger", id), nil, &result)
	return result, err
}

func (c *APIClient) DeleteTask(ctx context.Context, id int) error {
	return c.doRequest(ctx, http.MethodDelete, fmt.Sprintf("/tasks/%d", id), nil, nil)
}
