package helpers

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/pkg/errors"
	"github.com/spf13/afero"
)

func GetIngestrDestinationType(asset *pipeline.Asset) (pipeline.AssetType, error) {
	ingestrDestination, ok := asset.Parameters.GetString("destination")
	if !ok {
		return "", errors.New("`destination` parameter not found and could not be inferred from the asset connection")
	}

	value, ok := pipeline.IngestrTypeConnectionMapping[ingestrDestination]
	if !ok {
		return "", fmt.Errorf("unknown destination %s", ingestrDestination)
	}

	return value, nil
}

func GetIngestrCheckType(asset *pipeline.Asset) (pipeline.AssetType, error) {
	ingestrDestination, _ := asset.Parameters.GetString("destination")
	if value, ok := pipeline.IngestrCheckTypeMapping[ingestrDestination]; ok {
		return value, nil
	}

	return GetIngestrDestinationType(asset)
}

func PrefixGenerator() string {
	// Always return same when testing
	if flag.Lookup("test.v") != nil {
		return "abcefghi"
	}

	letters := []rune("abcdefghijklmnopqrstuvwxyz")
	b := make([]rune, 8)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))] //nolint:all
	}
	return string(b)
}

func CastResultToInteger(res [][]interface{}, tolerant bool) (int64, error) {
	if len(res) == 0 && tolerant {
		return 0, nil
	}
	if len(res) != 1 || len(res[0]) != 1 {
		return 0, errors.Errorf("multiple results are returned from query, please make sure your query just expects one value - value: %v", res)
	}

	switch v := res[0][0].(type) {
	case nil:
		if tolerant {
			return 0, nil
		}
		return 0, errors.Errorf("unexpected result from query, result is nil")
	case float64:
		return int64(v), nil
	case float32:
		return int64(v), nil
	case int8:
		return int64(v), nil
	case int16:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case uint8:
		return int64(v), nil
	case uint16:
		return int64(v), nil
	case uint32:
		return int64(v), nil
	case uint64:
		if v > math.MaxInt64 {
			return 0, errors.Errorf("uint64 value %d overflows int64", v)
		}
		return int64(v), nil
	case uint:
		if uint64(v) > math.MaxInt64 {
			return 0, errors.Errorf("uint value %d overflows int64", v)
		}
		// #nosec G115: overflow is checked above
		return int64(v), nil
	case bool:
		if v {
			return 1, nil
		}
		return 0, nil

	case string:
		atoi, err := strconv.Atoi(v)
		if err == nil {
			return int64(atoi), nil
		}

		floatValue, err := strconv.ParseFloat(v, 64)
		if err == nil {
			return int64(floatValue), nil
		}

		boolValue, err := strconv.ParseBool(v)
		if err == nil {
			if boolValue {
				return 1, nil
			}

			return 0, nil
		}

		return 0, errors.Errorf("unexpected result from query, cannot cast result string to integer: %v", res)
	}

	return 0, errors.Errorf("unexpected result from query during, cannot cast result to integer: %v", res)
}

// CompareCheckResult compares a single-value query result to a custom check value written as text.
// Integers compare as int64 so values above 2^53 stay exact; anything with decimals compares as float64.
func CompareCheckResult(res [][]interface{}, expected string) (actual string, equal bool, err error) {
	if want, parseErr := strconv.ParseInt(expected, 10, 64); parseErr == nil && !hasFraction(res) {
		got, err := CastResultToInteger(res, false)
		if err != nil {
			return "", false, err
		}
		return strconv.FormatInt(got, 10), got == want, nil
	}

	want, err := strconv.ParseFloat(expected, 64)
	if err != nil {
		return "", false, errors.Errorf("expected value '%s' is not a number", expected)
	}
	got, err := castResultToFloat(res)
	if err != nil {
		return "", false, err
	}
	return strconv.FormatFloat(got, 'f', -1, 64), got == want, nil
}

func hasFraction(res [][]interface{}) bool {
	if len(res) != 1 || len(res[0]) != 1 {
		return false
	}
	switch v := res[0][0].(type) {
	case float64, float32:
		return true
	case string:
		_, intErr := strconv.ParseInt(v, 10, 64)
		_, floatErr := strconv.ParseFloat(v, 64)
		return intErr != nil && floatErr == nil
	}
	return false
}

func castResultToFloat(res [][]interface{}) (float64, error) {
	if len(res) == 1 && len(res[0]) == 1 {
		switch v := res[0][0].(type) {
		case float64:
			return v, nil
		case float32:
			// Round-trip through text so 100.99 stays 100.99 instead of 100.98999786.
			return strconv.ParseFloat(strconv.FormatFloat(float64(v), 'g', -1, 32), 64)
		case string:
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				return f, nil
			}
		}
	}

	i, err := CastResultToInteger(res, false)
	return float64(i), err
}

func WriteJSONToFile(fs afero.Fs, data interface{}, filename string) error {
	file, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return err
	}
	if _, err := fs.Stat(filepath.Dir(filename)); os.IsNotExist(err) {
		err := fs.MkdirAll(filepath.Dir(filename), 0o755)
		if err != nil {
			return err
		}
	}
	err = afero.WriteFile(fs, filename, file, 0o600)
	if err != nil {
		return err
	}
	return nil
}

func ReadJSONToFile(fs afero.Fs, filename string, v interface{}) error {
	file, err := fs.Open(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	decoder := json.NewDecoder(file)
	err = decoder.Decode(v)
	if err != nil {
		return err
	}

	return nil
}

func GetAllFilesInDir(fs afero.Fs, dir string) ([]string, error) {
	filesInfo, err := afero.ReadDir(fs, dir)
	if err != nil {
		return nil, err
	}

	files := make([]string, 0, len(filesInfo)) // Pre-allocate the slice
	for _, fileInfo := range filesInfo {
		files = append(files, filepath.Join(dir, fileInfo.Name()))
	}
	return files, nil
}

func GetLatestFileInDir(fs afero.Fs, dir string) (string, error) {
	files, err := GetAllFilesInDir(fs, dir)
	if err != nil {
		return "", err
	}

	var latestFile string
	var latestModTime time.Time

	for _, file := range files {
		info, err := fs.Stat(file)
		if err != nil {
			return "", err
		}

		if info.ModTime().After(latestModTime) {
			latestModTime = info.ModTime()
			latestFile = file
		}
	}

	if latestFile == "" {
		return "", errors.New("no files found in directory")
	}
	return latestFile, nil
}

func ReadFile(path string) string {
	content, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	return string(content)
}

// UTF8BOM is the byte order mark that Excel and other tools write at the start of a CSV file.
const UTF8BOM = "\xef\xbb\xbf"

// SkipUTF8BOM returns a reader that leaves out a byte order mark at the start of r.
// Without this the mark becomes part of the first CSV column name.
func SkipUTF8BOM(r io.Reader) io.Reader {
	buffered := bufio.NewReader(r)
	if head, err := buffered.Peek(len(UTF8BOM)); err == nil && string(head) == UTF8BOM {
		_, _ = buffered.Discard(len(UTF8BOM))
	}
	return buffered
}

func GetExitCode(err error) int {
	if err == nil {
		return 0
	}
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return exitError.ExitCode()
	}
	return -1
}

func ParseJSONOutputs(actual, expected string) (interface{}, interface{}, error) {
	var actualData, expectedData interface{}

	if err := json.Unmarshal([]byte(actual), &actualData); err != nil {
		return nil, nil, fmt.Errorf("failed to parse actual output as JSON: %w", err)
	}

	if err := json.Unmarshal([]byte(expected), &expectedData); err != nil {
		return nil, nil, fmt.Errorf("failed to parse expected output as JSON: %w", err)
	}

	return actualData, expectedData, nil
}

func TrimToLength(s string, maxLength int) string {
	runes := []rune(s)
	if len(runes) > maxLength {
		return string(runes[:maxLength]) + "..."
	}
	return s
}

func GetPokeInterval(ctx context.Context, t *pipeline.Asset) int64 {
	pokeIntervalStr, ok := t.Parameters.GetString("poke_interval")
	var pokeInterval int64
	if ok {
		var err error
		pokeInterval, err = strconv.ParseInt(pokeIntervalStr, 10, 64)
		if err != nil {
			pokeInterval = 30
		}
	} else {
		pokeInterval = 30
	}
	return pokeInterval
}

const DefaultSensorTimeout = 24 * time.Hour

// SensorTimeoutError reports that a sensor's condition wasn't met before its timeout.
type SensorTimeoutError struct {
	Timeout time.Duration
}

func (e *SensorTimeoutError) Error() string {
	return fmt.Sprintf("Sensor timed out after %s", e.Timeout)
}

// ParseSensorDuration parses a single-unit duration string using the same
// suffix syntax as pipeline interval_modifiers (s, m, h, d, ms, ns).
// Combinators like "1h30m" are not supported; use "90m" instead.
// "M" (months) is rejected because a month is not a fixed time.Duration.
func ParseSensorDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("empty duration")
	}

	if len(s) >= 3 {
		twoCharSuffix := s[len(s)-2:]
		if twoCharSuffix == "ms" || twoCharSuffix == "ns" {
			n, err := strconv.Atoi(s[:len(s)-2])
			if err != nil {
				return 0, fmt.Errorf("invalid numeric portion in %q", raw)
			}
			if n <= 0 {
				return 0, fmt.Errorf("duration must be positive, got %d", n)
			}
			if twoCharSuffix == "ms" {
				return time.Duration(n) * time.Millisecond, nil
			}
			return time.Duration(n) * time.Nanosecond, nil
		}
	}

	if len(s) < 2 {
		return 0, fmt.Errorf("invalid duration %q; expected a number followed by s, m, h, d, ms, or ns", raw)
	}

	suffix := s[len(s)-1]
	n, err := strconv.Atoi(s[:len(s)-1])
	if err != nil {
		return 0, fmt.Errorf("invalid numeric portion in %q", raw)
	}
	if n <= 0 {
		return 0, fmt.Errorf("duration must be positive, got %d", n)
	}

	switch suffix {
	case 's':
		return time.Duration(n) * time.Second, nil
	case 'm':
		return time.Duration(n) * time.Minute, nil
	case 'h':
		return time.Duration(n) * time.Hour, nil
	case 'd':
		return time.Duration(n) * 24 * time.Hour, nil
	case 'M':
		return 0, errors.New("M (months) is not supported for timeout; use d, h, m, or s")
	default:
		return 0, fmt.Errorf("unknown unit %q in %q; use s, m, h, d, ms, or ns", string(suffix), raw)
	}
}

// GetSensorTimeout returns the configured sensor timeout for an asset, falling
// back to DefaultSensorTimeout when unset, invalid, or non-positive.
func GetSensorTimeout(t *pipeline.Asset) time.Duration {
	raw, ok := t.Parameters.GetString("timeout")
	if !ok || strings.TrimSpace(raw) == "" {
		return DefaultSensorTimeout
	}
	d, err := ParseSensorDuration(raw)
	if err != nil || d <= 0 {
		return DefaultSensorTimeout
	}
	return d
}
