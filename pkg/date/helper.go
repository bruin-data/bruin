package date

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// StartOfYesterdayUTC returns midnight at the start of the previous UTC calendar day.
func StartOfYesterdayUTC(now time.Time) time.Time {
	yesterday := now.UTC().AddDate(0, 0, -1)
	return time.Date(yesterday.Year(), yesterday.Month(), yesterday.Day(), 0, 0, 0, 0, time.UTC)
}

func ParseTime(input string) (time.Time, error) {
	t, _, err := ParseTimeWithFormat(input)
	return t, err
}

func ParseTimeWithFormat(input string) (time.Time, string, error) {
	allowedFormats := []string{
		"2006-01-02 15:04:05.000000Z07:00",
		"2006-01-02T15:04:05.000000Z07:00",
		"2006-01-02 15:04:05.000000",
		"2006-01-02T15:04:05.000000",
		"2006-01-02 15:04:05.000Z07:00",
		"2006-01-02T15:04:05.000Z07:00",
		"2006-01-02 15:04:05.000",
		"2006-01-02T15:04:05.000",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02T15:04:05Z07:00",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04Z07:00",
		"2006-01-02T15:04Z07:00",
		"2006-01-02 15:04",
		"2006-01-02T15:04",
		"2006-01-02",
		"02 Jan 2006 15:04:05.000Z07:00",
		"02 Jan 2006 15:04:05Z07:00",
		"02 Jan 2006 15:04Z07:00",
		"02 Jan 2006",
	}

	for _, format := range allowedFormats {
		t, err := time.Parse(format, input)
		if err == nil {
			return t, format, nil
		}
	}

	return time.Time{}, "", errors.New("invalid datetime format")
}

// pythonDateFormatToGoLayout maps the directive following a '%' in a
// Python strftime format to the equivalent Go reference-time layout.
var pythonDateFormatToGoLayout = map[byte]string{
	'Y': "2006",
	'y': "06",
	'm': "01",
	'd': "02",
	'H': "15",
	'I': "03",
	'M': "04",
	'S': "05",
	'p': "PM",
	'f': "000000",
	'z': "-0700",
	'Z': "MST",
	'a': "Mon",
	'A': "Monday",
	'b': "Jan",
	'B': "January",
	'%': "%",
}

// FormatTimeWithPythonFormat formats t according to a Python strftime
// format string. Each directive is formatted on its own and every other
// character is copied verbatim, so literal text that happens to look like
// a Go reference-time element (for example the "01" in "%Y-%m-01") is
// never reinterpreted as a date field. Directives without a Go layout
// equivalent are computed directly.
func FormatTimeWithPythonFormat(t time.Time, pythonFormat string) string {
	var sb strings.Builder
	for i := 0; i < len(pythonFormat); i++ {
		if pythonFormat[i] != '%' || i+1 >= len(pythonFormat) {
			sb.WriteByte(pythonFormat[i])
			continue
		}
		directive := pythonFormat[i+1]
		i++
		switch directive {
		case 'f':
			// "000000" only means microseconds when it follows a decimal
			// point in a Go layout, so format it directly instead.
			fmt.Fprintf(&sb, "%06d", t.Nanosecond()/1000)
		case 'j':
			fmt.Fprintf(&sb, "%03d", t.YearDay())
		default:
			if layout, ok := pythonDateFormatToGoLayout[directive]; ok {
				sb.WriteString(t.Format(layout))
			} else {
				// Unknown directive: keep it as written.
				sb.WriteByte('%')
				sb.WriteByte(directive)
			}
		}
	}
	return sb.String()
}
