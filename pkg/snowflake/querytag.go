package snowflake

import (
	"encoding/json"
	"unicode/utf8"
)

// maxQueryTagLength is Snowflake's limit on QUERY_TAG, in characters.
const maxQueryTagLength = 2000

// attributionKeys are the tag fields cost attribution reads: Bruin's own and the ones Bruin Cloud passes in.
var attributionKeys = []string{
	"asset", "asset_name", "pipeline", "type",
	"column_name", "column_check_type", "custom_check_name", "sensor_type",
	"project", "run_id", "try_number",
	"agent_id", "agent_thread_id", "agent_message_id", "source", "dashboard_id",
}

// FitQueryTag returns tag if it fits Snowflake's QUERY_TAG limit. A longer tag is cut down to its attribution
// fields, and "" is returned when even those don't fit, since an over-long tag can fail the query.
func FitQueryTag(tag string) string {
	if utf8.RuneCountInString(tag) <= maxQueryTagLength {
		return tag
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(tag), &fields); err != nil {
		return ""
	}
	kept := make(map[string]json.RawMessage, len(attributionKeys))
	for _, key := range attributionKeys {
		if value, ok := fields[key]; ok {
			kept[key] = value
		}
	}
	if len(kept) == 0 {
		return ""
	}
	short, err := json.Marshal(kept)
	if err != nil || utf8.RuneCountInString(string(short)) > maxQueryTagLength {
		return ""
	}
	return string(short)
}
