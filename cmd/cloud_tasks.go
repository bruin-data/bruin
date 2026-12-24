package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"os"

	"github.com/bruin-data/bruin/pkg/bruincloud"
	"github.com/urfave/cli/v3"
)

// Register tasks only on opted-in clients. Existing run-state and pipeline
// integrations still call scheduled-agents directly, even during the rollout.
func cloudSchedulingCommands() []*cli.Command {
	legacy := CloudScheduledAgents()
	if os.Getenv("BRUIN_SCHEDULED_TASKS_ENABLED") != "true" {
		return []*cli.Command{legacy}
	}
	legacy.Hidden = true
	return []*cli.Command{legacy, cloudTasks()}
}

func cloudTasks() *cli.Command {
	positive := func(value int) error {
		if value < 1 {
			return errors.New("expected a positive integer")
		}
		return nil
	}
	id := func() cli.Flag {
		return &cli.IntFlag{Name: "task-id", Required: true, Usage: "scheduled task ID", Validator: positive}
	}
	page := &cli.IntFlag{Name: "page", Usage: "page number", Validator: positive}
	data := func() cli.Flag {
		return &cli.StringFlag{Name: "data", Required: true, Usage: `JSON object of task fields, including rules for creation. SQL goes in verified_sqls: {"verified_sqls":[{"sql":"SELECT 1","description":"What it returns"}]}`}
	}
	return &cli.Command{
		Name: "tasks", Usage: "Manage one-time and recurring tasks in the current scope",
		Commands: []*cli.Command{
			cloudOperation("list", "List scheduled tasks", []cli.Flag{page}, map[string]string{"page": "page"}, false, (*bruincloud.APIClient).ListTasks),
			cloudOperation("get", "Show a scheduled task", []cli.Flag{id()}, map[string]string{"id": "task-id"}, false,
				func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
					return client.GetTask(ctx, input["id"].(int))
				}),
			cloudOperation("create", "Create a scheduled task", []cli.Flag{data()}, map[string]string{"data": "data"}, false,
				func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
					fields, err := taskFields(input)
					if err != nil {
						return nil, err
					}
					return client.CreateTask(ctx, fields)
				}),
			cloudOperation("update", "Patch a scheduled task, including its active or paused status", []cli.Flag{id(), data()}, map[string]string{"id": "task-id", "data": "data"}, false,
				func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
					fields, err := taskFields(input)
					if err != nil {
						return nil, err
					}
					return client.UpdateTask(ctx, input["id"].(int), fields)
				}),
			cloudOperation("trigger", "Run a scheduled task once now, without changing its schedule", []cli.Flag{id()}, map[string]string{"id": "task-id"}, false,
				func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
					return client.TriggerTask(ctx, input["id"].(int))
				}),
			cloudOperation("delete", "Delete a scheduled task", []cli.Flag{id()}, map[string]string{"id": "task-id"}, true,
				func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
					if err := client.DeleteTask(ctx, input["id"].(int)); err != nil {
						return nil, err
					}
					return json.RawMessage(`{"deleted":true}`), nil
				}),
		},
	}
}

func taskFields(input map[string]any) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(input["data"].(string)), &fields); err != nil || len(fields) == 0 {
		return nil, errors.New("--data must be a non-empty JSON object")
	}
	return fields, nil
}
