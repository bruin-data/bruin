package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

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
	createFlags, createFields := taskFlags(true, positive)
	updateFlags, updateFields := taskFlags(false, positive)
	updateFlags = append([]cli.Flag{id()}, updateFlags...)
	updateFields["id"] = "task-id"
	return &cli.Command{
		Name: "tasks", Usage: "Manage one-time and recurring tasks in the current scope",
		Commands: []*cli.Command{
			cloudOperation("list", "List scheduled tasks", []cli.Flag{page}, map[string]string{"page": "page"}, false, (*bruincloud.APIClient).ListTasks),
			cloudOperation("get", "Show a scheduled task", []cli.Flag{id()}, map[string]string{"id": "task-id"}, false,
				func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
					return client.GetTask(ctx, input["id"].(int))
				}),
			cloudOperation("create", "Create a scheduled task", createFlags, createFields, false,
				func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
					fields, err := taskFields(input)
					if err != nil {
						return nil, err
					}
					return client.CreateTask(ctx, fields)
				}),
			cloudOperation("update", "Change a scheduled task, including pausing or resuming it with --status. Only the flags you pass change", updateFlags, updateFields, false,
				func(client *bruincloud.APIClient, ctx context.Context, input map[string]any) (json.RawMessage, error) {
					fields, err := taskFields(input)
					if err != nil {
						return nil, err
					}
					if len(fields) == 0 {
						return nil, errors.New("pass at least one field to change")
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

// taskFlags returns the task field flags for create or update. Create requires
// what Cloud needs for a new task; update sends only the flags that are set.
func taskFlags(create bool, positive func(int) error) ([]cli.Flag, map[string]string) {
	flags := []cli.Flag{
		&cli.StringFlag{Name: "title", Required: create, Usage: "task title"},
		&cli.StringFlag{Name: "instructions", Required: create, Usage: "what the task should do, including the output format"},
		&cli.StringFlag{Name: "timezone", Required: create, Usage: "IANA time zone for --schedule, e.g. Europe/Istanbul"},
		&cli.GenericFlag{Name: "schedule", Value: &stringList{}, Required: create, Usage: `first run in the task time zone, then an optional RFC 5545 repeat rule: "2030-01-01T09:00" runs once, "2030-01-01T09:00 FREQ=WEEKLY;BYDAY=MO,FR" repeats. Repeat the flag for several rules; together they replace the whole schedule`},
		&cli.GenericFlag{Name: "sql", Value: &stringList{}, Usage: "SQL query the task runs; repeat for several queries"},
		&cli.GenericFlag{Name: "sql-description", Value: &stringList{}, Usage: "what the --sql query at the same position returns"},
		&cli.IntFlag{Name: "max-runs", Usage: "stop after this many scheduled runs", Validator: positive, HideDefault: true},
		&cli.StringFlag{Name: "ends-at", Usage: "stop scheduling at this time (RFC 3339), e.g. 2030-06-01T00:00:00Z"},
		&cli.StringFlag{Name: "status", Usage: "active or paused. On update, pass active with --schedule to restart an ended task"},
	}
	if create {
		flags = append(flags, &cli.StringFlag{Name: "channel", Usage: "post each run as a new message in this Slack channel, given as its name (sales) or ID (C0123ABCD). Without it, results reply to the conversation that creates the task. Channel posts work only from an agent's Slack conversation"})
	} else {
		flags = append(
			flags,
			&cli.BoolFlag{Name: "clear-sql", Usage: "remove every SQL query"},
			&cli.BoolFlag{Name: "no-end", Usage: "remove the run limit and end time"},
		)
	}
	fields := map[string]string{}
	for _, flag := range flags {
		fields[flag.Names()[0]] = flag.Names()[0]
	}
	return flags, fields
}

// taskFields turns task flags into the JSON fields Cloud expects.
func taskFields(input map[string]any) (map[string]any, error) {
	fields := map[string]any{}
	for _, name := range []string{"title", "instructions", "timezone"} {
		if value, ok := input[name]; ok {
			fields[name] = value
		}
	}
	if status, ok := input["status"].(string); ok {
		if status != "active" && status != "paused" {
			return nil, fmt.Errorf("--status %q must be active or paused", status)
		}
		fields["status"] = status
	}
	if channel, ok := input["channel"].(string); ok {
		switch {
		case slackChannelID.MatchString(channel):
			fields["channel_id"] = channel
		case slackChannelName.MatchString(channel):
			fields["channel_name"] = channel
		default:
			return nil, fmt.Errorf("--channel %q must be a Slack channel name like sales or an ID like C0123ABCD", channel)
		}
		fields["mode"], fields["platform"] = "new_thread", "slack"
	}

	if schedules, _ := input["schedule"].([]string); len(schedules) > 0 {
		rules := make([]map[string]any, len(schedules))
		for i, schedule := range schedules {
			rule, err := parseTaskSchedule(schedule)
			if err != nil {
				return nil, err
			}
			rules[i] = rule
		}
		// Sending rules replaces the whole schedule.
		fields["rules"] = rules
	}

	sqls, _ := input["sql"].([]string)
	descriptions, _ := input["sql-description"].([]string)
	if input["clear-sql"] == true {
		if len(sqls) > 0 || len(descriptions) > 0 {
			return nil, errors.New("pass either --sql or --clear-sql")
		}
		fields["verified_sqls"] = []any{}
	}
	if len(descriptions) > 0 && len(descriptions) != len(sqls) {
		return nil, errors.New("pass one --sql-description per --sql, in the same order")
	}
	if len(sqls) > 0 {
		queries := make([]map[string]string, len(sqls))
		for i, sql := range sqls {
			if strings.TrimSpace(sql) == "" {
				return nil, errors.New("--sql cannot be empty")
			}
			queries[i] = map[string]string{"sql": sql}
			if len(descriptions) > 0 {
				queries[i]["description"] = descriptions[i]
			}
		}
		// Sending verified_sqls replaces every query.
		fields["verified_sqls"] = queries
	}

	if input["no-end"] == true {
		if _, ok := input["max-runs"]; ok {
			return nil, errors.New("pass either --max-runs or --no-end")
		}
		if _, ok := input["ends-at"]; ok {
			return nil, errors.New("pass either --ends-at or --no-end")
		}
		fields["max_runs"] = nil
		fields["ends_at"] = nil
	}
	if maxRuns, ok := input["max-runs"]; ok {
		fields["max_runs"] = maxRuns
	}
	if endsAt, ok := input["ends-at"].(string); ok {
		at, err := time.Parse(time.RFC3339, endsAt)
		if err != nil || at.Nanosecond() != 0 {
			return nil, fmt.Errorf("--ends-at %q must be an RFC 3339 time in whole seconds, e.g. 2030-06-01T00:00:00Z", endsAt)
		}
		fields["ends_at"] = at.UTC().Format(cloudUTCTime)
	}
	return fields, nil
}

// The Slack channel IDs and names Cloud accepts. Cloud looks a name up, with or
// without its #.
var (
	slackChannelID   = regexp.MustCompile(`^[CG][A-Z0-9]+$`)
	slackChannelName = regexp.MustCompile(`^#?[a-z0-9_-]+$`)
)

// parseTaskSchedule turns "START [RRULE]" into one Cloud rule. A start without
// a repeat rule runs once.
func parseTaskSchedule(schedule string) (map[string]any, error) {
	start, rrule, _ := strings.Cut(strings.TrimSpace(schedule), " ")
	if !validTaskStart(start) {
		return nil, fmt.Errorf("--schedule %q must start with the first run, e.g. 2030-01-01T09:00", schedule)
	}
	rule := map[string]any{}
	if strings.TrimSpace(rrule) != "" {
		parsed, err := parseRRule(rrule)
		if err != nil {
			return nil, err
		}
		rule = parsed
	}
	return map[string]any{"dtstart": start, "rule": rule}, nil
}

// validTaskStart accepts the local wall-clock formats Cloud stores for dtstart.
func validTaskStart(start string) bool {
	for _, layout := range []string{"2006-01-02T15:04", "2006-01-02T15:04:05"} {
		if _, err := time.Parse(layout, start); err == nil {
			return true
		}
	}
	return false
}

var (
	rruleFrequencies = map[string]bool{"MINUTELY": true, "HOURLY": true, "DAILY": true, "WEEKLY": true, "MONTHLY": true, "YEARLY": true}
	rruleIntLists    = map[string]string{"BYMONTHDAY": "by_month_day", "BYMONTH": "by_month", "BYHOUR": "by_hour", "BYMINUTE": "by_minute", "BYSETPOS": "by_set_pos"}
)

// parseRRule converts an RFC 5545 rule such as FREQ=WEEKLY;BYDAY=MO,FR into the
// rule object Cloud stores. Cloud checks the values themselves.
func parseRRule(raw string) (map[string]any, error) {
	text := strings.TrimSpace(raw)
	if len(text) >= 6 && strings.EqualFold(text[:6], "RRULE:") {
		text = text[6:]
	}
	rule := map[string]any{}
	for _, part := range strings.Split(text, ";") {
		if part == "" {
			continue
		}
		key, value, ok := strings.Cut(part, "=")
		key = strings.ToUpper(strings.TrimSpace(key))
		value = strings.TrimSpace(value)
		if !ok || value == "" {
			return nil, fmt.Errorf("--schedule rule part %q must be KEY=VALUE", part)
		}
		field := rruleField(key)
		if field == "" {
			return nil, fmt.Errorf("--schedule rule does not support %s; use FREQ, INTERVAL, UNTIL, BYDAY, BYMONTHDAY, BYMONTH, BYHOUR, BYMINUTE or BYSETPOS", key)
		}
		if _, seen := rule[field]; seen {
			return nil, fmt.Errorf("--schedule rule sets %s twice", key)
		}
		switch key {
		case "FREQ":
			freq := strings.ToUpper(value)
			if !rruleFrequencies[freq] {
				return nil, fmt.Errorf("--schedule rule FREQ %q must be MINUTELY, HOURLY, DAILY, WEEKLY, MONTHLY or YEARLY", value)
			}
			rule[field] = freq
		case "INTERVAL":
			interval, err := strconv.Atoi(value)
			if err != nil || interval < 1 {
				return nil, fmt.Errorf("--schedule rule INTERVAL %q must be a positive integer", value)
			}
			rule[field] = interval
		case "UNTIL":
			until, err := parseRRuleUntil(value)
			if err != nil {
				return nil, err
			}
			rule[field] = until
		case "BYDAY":
			rule[field] = strings.Split(strings.ToUpper(value), ",")
		default:
			var numbers []int
			for _, item := range strings.Split(value, ",") {
				number, err := strconv.Atoi(strings.TrimSpace(item))
				if err != nil {
					return nil, fmt.Errorf("--schedule rule %s %q must be a comma-separated list of integers", key, value)
				}
				numbers = append(numbers, number)
			}
			rule[field] = numbers
		}
	}
	if _, ok := rule["freq"]; !ok {
		return nil, errors.New("--schedule rule needs FREQ, e.g. FREQ=DAILY")
	}
	return rule, nil
}

func rruleField(key string) string {
	switch key {
	case "FREQ", "INTERVAL", "UNTIL":
		return strings.ToLower(key)
	case "BYDAY":
		return "by_day"
	}
	return rruleIntLists[key]
}

// cloudUTCTime is the only UTC time format Cloud accepts. It has no fraction
// of a second, so the CLI refuses one rather than move the time earlier.
const cloudUTCTime = "2006-01-02T15:04:05Z"

// parseRRuleUntil accepts the RFC 5545 UTC form (20300101T000000Z) or RFC 3339.
func parseRRuleUntil(value string) (string, error) {
	for _, layout := range []string{"20060102T150405Z", time.RFC3339} {
		if at, err := time.Parse(layout, value); err == nil && at.Nanosecond() == 0 {
			return at.UTC().Format(cloudUTCTime), nil
		}
	}
	return "", fmt.Errorf("--schedule rule UNTIL %q must be a UTC time in whole seconds, e.g. 20301231T000000Z", value)
}

// stringList collects every use of a repeatable flag. Unlike StringSliceFlag it
// never splits values on commas, which SQL is full of.
type stringList []string

func (s *stringList) Set(value string) error {
	*s = append(*s, value)
	return nil
}

func (s *stringList) String() string { return "" }

func (s *stringList) Get() any { return []string(*s) }
