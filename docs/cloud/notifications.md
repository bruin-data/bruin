# Notifications

Notification rules are managed under **Team Settings → Notifications**. A rule defines which events to watch, optional filters, and where Bruin sends the notification.

Notification rules are separate from notification settings in pipeline files. If your team still manages notifications in `pipeline.yml`, see [Legacy notifications and migration](/cloud/legacy-notifications).

## How rules work

Each rule describes what you want to be notified about and who should receive the notification. For example, you can notify the data team in Slack when a production pipeline fails. Use filters to focus a rule on particular projects, pipelines, assets, or checks, and disable it whenever you want to pause notifications.

A rule is built from:

- **Trigger:** Selects the events to watch, such as a failed pipeline run or a successful column check. A rule can have several triggers and matches when any trigger matches.
- **Condition:** Filters events by one field, such as `Pipeline name equals daily-orders`.
- **Condition group:** Combines related conditions or other condition groups. Choose **all** when every item in the group must match, or **any** when at least one item must match.
- **Destination:** Defines who receives the notification, such as an email address or Slack channel.

## Create a rule

Go to **Team Settings → Notifications** and click **New rule**.

1. Enter a name that describes the notification, such as `Production failures`.
2. Select the events the rule should watch.
3. Add filters if the rule should apply only to specific projects, pipelines, assets, or checks.
4. Add one or more destinations.
5. Choose whether the rule should start enabled, then click **Save rule**.

### Triggers

A trigger can watch successful or failed events for:

| Event group | When it occurs |
| --- | --- |
| Pipeline runs | A pipeline run succeeds or fails. |
| Assets | An asset execution succeeds or fails. |
| Column checks | A column check succeeds or fails. |
| Custom checks | A custom check succeeds or fails. |

You can select several events in one trigger. You can also add another trigger when different groups of events need different filters. A rule matches when any of its triggers matches.

### Filters

Filters are optional. Without filters, a trigger matches every selected event for the team.

You can filter by:

- **Pipeline:** project ID or pipeline name.
- **Run:** run ID.
- **Asset:** name or type.
- **Check:** name or column.

Choose **all** to require every condition in a group, or **any** to require at least one condition. In the **Order Fails** rule below, **all** requires the pipeline name to equal `pipeline-2`, while the nested **any** group accepts either `a_asset` or `b_asset`.

<a href="notifications/notification-rule-conditions.png" target="_blank">
  <img class="docs-screenshot" src="/cloud/notifications/notification-rule-conditions.png" alt="A notification trigger with nested all and any condition groups">
</a>

### Destinations

A rule can send to multiple destinations and can include multiple recipients or channels for a destination.

| Destination | Setup | Value |
| --- | --- | --- |
| Email | No connection is required. | One or more email addresses. |
| Slack | [Connect Slack to Bruin](/cloud/integrations/slack). | A channel name or ID. |
| Microsoft Teams | [Add the Bruin bot to Teams](/cloud/integrations/teams). | The full channel ID, starting with `19:`. Connection names are not supported. |
| Discord | [Connect the Bruin bot to Discord](/cloud/integrations/discord). | A numeric channel ID the bot can access. Connection names are not supported. |
| Webhook | Add a destination under **Webhook destinations**. | Your endpoint URL; Bruin sends events as JSON. |
| Grafana IRM | Create a Webhook integration in Grafana Cloud IRM. | The integration's webhook URL. |
| Datadog | Create a Datadog API key. | API key and Datadog site; optionally an On-Call team handle. |
| PagerDuty | Add an **Events API v2** integration to your PagerDuty service. | Integration key and US/EU region; Bruin sets the endpoint URL. |

Enter multiple email addresses or channel values on separate lines or separate them with commas.

For Webhook, Grafana IRM, Datadog, and PagerDuty, click **Add destination** under **Webhook destinations**, choose the type, enter a name and its settings, then select the saved destination in your rule.

For Datadog, PagerDuty, and Grafana IRM, include matching success events so failure alerts can be resolved. Grafana IRM also requires grouping and auto-resolution templates configured to treat `status: "success"` as recovery. Group by the same resource across runs, excluding `run_id` and `run_url`. PagerDuty test events may page your on-call team and must be resolved in PagerDuty.

To find a Microsoft Teams channel ID, copy the channel link. The encoded value between `/channel/` and the next `/` is the channel ID. Replace `%3A` with `:` and `%40` with `@`. For example, `19%3Aabc%40thread.tacv2` becomes `19:abc@thread.tacv2`.

<a href="notifications/notification-rule-destinations.png" target="_blank">
  <img class="docs-screenshot" src="/cloud/notifications/notification-rule-destinations.png" alt="Email and Slack destinations in a notification rule">
</a>

## Notification payloads

These destinations receive JSON via HTTP POST. The examples below show a failed pipeline run with fictional values. Asset and check notifications include the relevant asset/check information.

::: details Webhook payload

```json
{
  "pipeline": "daily-orders",
  "project_name": "Production Analytics",
  "asset": null,
  "column": null,
  "check": null,
  "run_id": "run-123",
  "status": "failure",
  "run_url": "https://cloud.getbruin.com/acme/projects/project-123/pipelines/daily-orders/runs/run-123"
}
```

| Field | Meaning |
| --- | --- |
| `pipeline` | Pipeline name. |
| `project_name` | Project display name, or `null` if unavailable. |
| `asset` | Asset name, or `null` for pipeline run events. |
| `column` | Column name for column checks; otherwise `null`. |
| `check` | Check ID for check events; otherwise `null`. |
| `run_id` | Run identifier. |
| `status` | `success` or `failure`. |
| `run_url` | Direct link to the Bruin pipeline run. |
| `blocking` | Boolean, included only for a failed check when its blocking setting is known. |

:::

::: details Grafana IRM payload

Grafana receives the same payload as Webhook, including `run_url`. Use these fields in your Grafana integration's templates and routing rules.

```json
{
  "pipeline": "daily-orders",
  "project_name": "Production Analytics",
  "asset": null,
  "column": null,
  "check": null,
  "run_id": "run-123",
  "status": "failure",
  "run_url": "https://cloud.getbruin.com/acme/projects/project-123/pipelines/daily-orders/runs/run-123"
}
```

:::

::: details PagerDuty payload

Failure events use Events API v2 with `event_action: "trigger"`:

```json
{
  "routing_key": "<integration-key>",
  "event_action": "trigger",
  "dedup_key": "bruin:661f1c9cc3c56f813195602cf42c6a74a1ef4e0c85ed74b58c0f645c7edbf038",
  "payload": {
    "summary": "❌ Pipeline daily-orders: failure",
    "source": "Bruin Cloud",
    "severity": "error",
    "custom_details": {
      "message": "❌ Pipeline has finished with errors.\nPipeline: daily-orders\nRun ID: run-123\nView run details: https://cloud.getbruin.com/acme/projects/project-123/pipelines/daily-orders/runs/run-123"
    },
    "timestamp": "2026-12-03T10:00:00.000000Z"
  },
  "client": "Bruin Cloud",
  "links": [
    {
      "href": "https://cloud.getbruin.com/acme/projects/project-123/pipelines/daily-orders/runs/run-123",
      "text": "View Bruin run"
    }
  ]
}
```

`custom_details.message` contains the readable notification. `timestamp` is omitted if the event time cannot be parsed. `routing_key` is your secret integration key, sent to PagerDuty for authentication and routing; the value above is a placeholder. `client` and `source` identify Bruin Cloud, not your client ID.

A matching success sends only these fields:

```json
{
  "routing_key": "<integration-key>",
  "event_action": "resolve",
  "dedup_key": "bruin:661f1c9cc3c56f813195602cf42c6a74a1ef4e0c85ed74b58c0f645c7edbf038"
}
```

`dedup_key` stays the same for the same pipeline, asset, or check across runs, so recovery resolves the corresponding alert. Treat it as an opaque identifier. The rule must include the matching success event.

:::

::: details Datadog payload

```json
{
  "data": {
    "type": "event",
    "attributes": {
      "category": "alert",
      "integration_id": "custom-events",
      "aggregation_key": "bruin:661f1c9cc3c56f813195602cf42c6a74a1ef4e0c85ed74b58c0f645c7edbf038",
      "title": "❌ Pipeline daily-orders: failure",
      "message": "❌ Pipeline has finished with errors.\nPipeline: daily-orders\nRun ID: run-123\nView run details: https://cloud.getbruin.com/acme/projects/project-123/pipelines/daily-orders/runs/run-123",
      "tags": [
        "service:bruin"
      ],
      "attributes": {
        "status": "error",
        "links": [
          {
            "category": "resource",
            "title": "View Bruin run",
            "url": "https://cloud.getbruin.com/acme/projects/project-123/pipelines/daily-orders/runs/run-123"
          }
        ]
      }
    }
  }
}
```

`data.attributes.attributes.status` is `error` for failures and `ok` for successes. `aggregation_key` identifies the same pipeline, asset, or check across runs; treat it as opaque. Success events include an updated title and message.

Configured tags replace the default `service:bruin` tag. If configured, `priority` appears alongside `status`, and the message starts with `@oncall-<team-handle>`. Resource links are omitted when the URL exceeds 2,048 characters. The API key is sent in the `DD-API-KEY` header, not in this JSON body.

:::

## Manage rules

The notifications page shows each rule with its events, filters, destinations, and current status.

<a href="notifications/notification-rules-overview.png" target="_blank">
  <img class="docs-screenshot" src="/cloud/notifications/notification-rules-overview.png" alt="Notification rules with one rule expanded">
</a>

- Expand a rule to inspect the complete matching logic.
- Use the switch to enable or disable a rule without deleting it.
- Use **Edit** to change its triggers, filters, or destinations.
- Use **Delete** to remove it permanently.

Changes apply to events received after the rule is saved. Disabling or deleting a rule does not affect notifications that were already sent.

## Related

- [Legacy notifications and migration](/cloud/legacy-notifications)
- [Bruin Cloud integrations](/cloud/integrations/overview)
