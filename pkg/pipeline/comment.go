package pipeline

import (
	"bufio"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/bruin-data/bruin/pkg/path"
	"github.com/pkg/errors"
	"github.com/spf13/afero"
)

const (
	configMarkerString            = "@bruin"
	configMarkerForInlineComments = "@bruin."
)

var commentMarkers = map[string]string{
	".sql": "--",
	".py":  "#",
	".r":   "#",
}

var (
	possiblePrefixesForCommentBlocks = []string{
		"/*@bruin", "/* @bruin", "/*  @bruin", "/*   @bruin",
		`"""@bruin`, `""" @bruin`, `"""  @bruin`, `"""   @bruin`,
		`"@bruin`, `" @bruin`, `"  @bruin`, `"   @bruin`,
		`'@bruin`, `' @bruin`, `'  @bruin`, `'   @bruin`,
	}
	possibleSuffixesForCommentBlocks = []string{
		"@bruin*/", "@bruin */", "@bruin  */", "@bruin   */",
		`@bruin"""`, `@bruin """`, `@bruin  """`, `@bruin   """`,
		`@bruin"`, `@bruin "`, `@bruin  "`, `@bruin   "`,
		`@bruin'`, `@bruin '`, `@bruin  '`, `@bruin   '`,
	}
)

func CreateTaskFromFileComments(fs afero.Fs) TaskCreator {
	return func(filePath string) (*Asset, error) {
		extension := filepath.Ext(filePath)
		commentMarker, ok := commentMarkers[extension]
		if !ok {
			return nil, nil
		}

		file, err := fs.Open(filePath)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to open file %s", filePath)
		}
		defer file.Close()

		if !isEmbeddedYamlComment(file, possiblePrefixesForCommentBlocks) {
			scanner := bufio.NewScanner(file)
			return singleLineCommentsToTask(scanner, commentMarker, filePath)
		}

		return commentedYamlToTask(file, filePath)
	}
}

func isEmbeddedYamlComment(file afero.File, prefixes []string) bool {
	scanner := bufio.NewScanner(file)
	defer func() { _, _ = file.Seek(0, io.SeekStart) }()
	for scanner.Scan() {
		rowText := scanner.Text()
		if rowText == "" || strings.TrimSpace(rowText) == "" {
			continue
		}

		// find the first non-empty row, if it EXACTLY matches one of the prefixes, return true
		// This ensures we only match multiline blocks, not single-line comments like "# @bruin.name: value"
		trimmed := strings.TrimSpace(rowText)
		for _, prefix := range prefixes {
			if trimmed == prefix {
				return true
			}
		}

		// if the first non-empty row doesn't match, return false
		return false
	}

	return false
}

// isIndentationYAMLError reports whether a go-yaml error is typically caused by indentation.
func isIndentationYAMLError(msg string) bool {
	for _, s := range []string{
		"could not find expected ':'",
		"did not find expected key",
		"mapping values are not allowed in this context",
		"found character that cannot start any token",
	} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}

func commentedYamlToTask(file afero.File, filePath string) (*Asset, error) {
	rows, commentRowEnd := readUntilComments(file, possiblePrefixesForCommentBlocks, possibleSuffixesForCommentBlocks)
	if strings.TrimSpace(rows) == "" {
		return nil, &ParseError{"no embedded YAML found in the comments"}
	}

	task, err := ConvertYamlToTask([]byte(rows))
	if err != nil {
		yamlErr := new(path.YamlParseError)
		if errors.As(err, &yamlErr) && isIndentationYAMLError(err.Error()) {
			return nil, &ParseError{err.Error() + " (check indentation)"}
		}
		return nil, &ParseError{err.Error()}
	}

	absFilePath, err := filepath.Abs(filePath)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get absolute path for file %s", filePath)
	}

	scanner := bufio.NewScanner(file)
	var contentBuilder strings.Builder
	for range commentRowEnd {
		scanner.Scan()
	}

	for scanner.Scan() {
		contentBuilder.WriteString(scanner.Text())
		contentBuilder.WriteByte('\n')
	}

	task.ExecutableFile = trimmedFile(absFilePath, contentBuilder.String(), commentRowEnd, nil)

	return task, nil
}

func readUntilComments(file afero.File, prefixes, suffixes []string) (string, int) {
	scanner := bufio.NewScanner(file)
	defer func() { _, _ = file.Seek(0, io.SeekStart) }()
	var rowsBuilder strings.Builder
	rowCount := 0

	seenPrefix := false

OUTER:
	for scanner.Scan() {
		rowCount++

		rowText := scanner.Text()
		trimmed := strings.TrimSpace(rowText)

		// Check if this line matches a prefix (opening marker)
		for _, prefix := range prefixes {
			if trimmed == prefix {
				if !seenPrefix {
					// Blank the opening marker to keep YAML line numbers aligned with the file.
					seenPrefix = true
					rowsBuilder.WriteByte('\n')
					continue OUTER
				}
			}
		}

		// Check if this line matches a suffix (closing marker)
		for _, suffix := range suffixes {
			if trimmed == suffix {
				break OUTER
			}
		}

		// Add the content line
		rowsBuilder.WriteString(rowText)
		rowsBuilder.WriteByte('\n')
	}

	// Trim only trailing newlines; leading blanks keep line numbers aligned with the file.
	return strings.TrimRight(rowsBuilder.String(), "\n"), rowCount
}

func singleLineCommentsToTask(scanner *bufio.Scanner, commentMarker, filePath string) (*Asset, error) {
	var allRows []string
	var commentRows []string
	var removed []int
	for scanner.Scan() {
		rowText := scanner.Text()

		if !strings.HasPrefix(rowText, commentMarker) {
			allRows = append(allRows, rowText)
			continue
		}

		removed = append(removed, len(allRows)+len(removed)+1)
		commentValue := strings.TrimSpace(strings.TrimPrefix(rowText, commentMarker))
		if strings.HasPrefix(commentValue, configMarkerForInlineComments) {
			commentRows = append(commentRows, strings.TrimPrefix(commentValue, configMarkerForInlineComments))
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, errors.Wrapf(err, "failed to read file %s", filePath)
	}

	if len(commentRows) == 0 {
		return nil, nil
	}

	absFilePath, err := filepath.Abs(filePath)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get absolute path for file %s", filePath)
	}

	task, err := commentRowsToTask(commentRows)
	if err != nil {
		return nil, &ParseError{"failed to parse comment formatted task in file " + filePath}
	}

	task.ExecutableFile = trimmedFile(absFilePath, strings.Join(allRows, "\n"), 0, removed)

	return task, nil
}

type contentOrigin struct {
	lines, indent int
	removed       []int
}

func trimmedFile(path, raw string, header int, removed []int) ExecutableFile {
	f := ExecutableFile{Name: filepath.Base(path), Path: path, Content: strings.TrimSpace(raw)}
	if filepath.Ext(path) == ".sql" {
		prefix := raw[:len(raw)-len(strings.TrimLeftFunc(raw, unicode.IsSpace))]
		f.origin = &contentOrigin{header + strings.Count(prefix, "\n"), utf8.RuneCountInString(prefix[strings.LastIndexByte(prefix, '\n')+1:]), removed}
	}
	return f
}

// FilePosition restores the header, inline comments and indentation removed from Content.
func (f ExecutableFile) FilePosition(line, col int) (int, int) {
	if f.origin == nil {
		return line, col
	}
	if line == 1 {
		col += f.origin.indent
	}
	line += f.origin.lines
	for _, skipped := range f.origin.removed {
		if skipped > line {
			break
		}
		line++
	}
	return line, col
}

func commentRowsToTask(commentRows []string) (*Asset, error) {
	task := Asset{
		Parameters:   make(ParameterMap),
		Columns:      make([]Column, 0),
		CustomChecks: make([]CustomCheck, 0),
		Secrets:      make([]SecretMapping, 0),
		upstream:     make([]*Asset, 0),
		Upstreams:    make([]Upstream, 0),
	}

	for _, row := range commentRows {
		key, value, found := strings.Cut(row, ":")
		if !found {
			continue
		}

		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)

		switch key {
		case "name":
			task.Name = value

			continue
		case "description":
			task.Description = value

			continue
		case "type":
			task.Type = AssetType(value)

			continue
		case "enabled":
			enabled, err := ParseTemplatedBool(value)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to parse enabled value '%s'", value)
			}
			task.Enabled = enabled

			continue
		case "connection":
			task.Connection = value

			continue
		case "depends":
			if value == "" || value == "[]" {
				task.explicitEmptyDepends = true
				continue
			}
			values := strings.Split(value, ",")
			for _, v := range values {
				task.Upstreams = append(task.Upstreams, Upstream{Type: "asset", Value: strings.TrimSpace(v), Columns: make([]DependsColumn, 0), Mode: UpstreamModeFull})
			}

			continue
		case "image":
			task.Image = value

			continue
		case "instance":
			task.Instance = value

			continue
		case "start_date":
			task.StartDate = value

			continue
		case "rerun_cooldown":
			rerunCooldown, err := strconv.Atoi(value)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to parse rerun_cooldown value '%s'", value)
			}
			task.RerunCooldown = &rerunCooldown

			continue
		case "retries":
			retries, err := strconv.Atoi(value)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to parse retries value '%s'", value)
			}
			task.Retries = &retries

			continue
		case "smart_retries.enabled":
			enabled, err := strconv.ParseBool(value)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to parse smart_retries.enabled value '%s'", value)
			}
			task.SmartRetries = &SmartRetriesConfig{Enabled: &enabled}

			continue
		case "timeout":
			timeout, err := time.ParseDuration(value)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to parse timeout value '%s'", value)
			}
			task.Timeout = DurationSeconds(timeout)

			continue
		case "start_delay":
			startDelay, err := time.ParseDuration(value)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to parse start_delay value '%s'", value)
			}
			task.StartDelay = DurationSeconds(startDelay)

			continue
		case "refresh_restricted", "full_refresh_restricted":
			refreshRestricted, err := strconv.ParseBool(value)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to parse %s value '%s'", key, value)
			}
			task.RefreshRestricted = &refreshRestricted

			continue
		case "secrets":
			values := strings.Split(value, ",")
			for _, v := range values {
				secretKey := strings.TrimSpace(v)
				pieces := strings.Split(secretKey, ":")
				injectedKey := secretKey
				if len(pieces) > 1 {
					secretKey = strings.TrimSpace(pieces[0])
					injectedKey = strings.TrimSpace(pieces[1])
				}

				task.Secrets = append(task.Secrets, SecretMapping{
					SecretKey:   secretKey,
					InjectedKey: injectedKey,
				})
			}

			continue
		}

		if strings.HasPrefix(key, "parameters.") {
			parameters := strings.Split(key, ".")
			if len(parameters) != 2 {
				continue
			}

			task.Parameters[parameters[1]] = value
			continue
		}

		if strings.HasPrefix(key, "columns.") {
			// columns.colname.checks: not_null
			columns := strings.Split(key, ".")
			if len(columns) != 3 {
				continue
			}

			err := handleColumnEntry(columns, &task, value)
			if err != nil {
				return nil, err
			}
			continue
		}

		if strings.HasPrefix(key, "materialization.") {
			materializationKeys := strings.Split(key, ".")
			if len(materializationKeys) != 2 {
				continue
			}

			materializationConfigKey := strings.ToLower(materializationKeys[1])
			switch materializationConfigKey {
			case "type":
				task.Materialization.Type = MaterializationType(strings.ToLower(value))
				continue
			case "strategy":
				task.Materialization.Strategy = MaterializationStrategy(strings.ToLower(value))
				continue
			case "partition_by":
				task.Materialization.PartitionBy = value
				continue
			case "incremental_key":
				task.Materialization.IncrementalKey = value
				continue
			case "incremental_predicate":
				task.Materialization.IncrementalPredicate = value
				continue
			case "table_format":
				task.Materialization.TableFormat = MaterializationTableFormat(strings.ToLower(value))
				continue
			case "cluster_by":
				values := strings.Split(value, ",")
				for _, v := range values {
					task.Materialization.ClusterBy = append(task.Materialization.ClusterBy, strings.TrimSpace(v))
				}
				continue
			}
		}

		if strings.HasPrefix(key, "routing.") {
			routingKeys := strings.Split(key, ".")
			if len(routingKeys) != 2 {
				continue
			}

			if strings.EqualFold(routingKeys[1], "egress_gateway") {
				if task.Routing == nil {
					task.Routing = &RoutingConfig{}
				}
				task.Routing.EgressGateway = value
				continue
			}
		}
	}

	task.ID = hash(task.Name)

	return &task, nil
}

func handleColumnEntry(columnFields []string, task *Asset, value string) error {
	columnName := columnFields[1]

	columnIndex := -1
	for index, column := range task.Columns {
		if column.Name == columnName {
			columnIndex = index
			break
		}
	}

	if columnIndex == -1 {
		task.Columns = append(task.Columns, Column{
			Name:   columnName,
			Checks: make([]ColumnCheck, 0),
		})
		columnIndex = len(task.Columns) - 1
	}

	trueValue := true

	switch columnFields[2] {
	case "checks":
		checks := strings.Split(value, ",")
		for _, check := range checks {
			task.Columns[columnIndex].Checks = append(task.Columns[columnIndex].Checks, NewColumnCheck(
				task.Name, columnName, strings.TrimSpace(check), ColumnCheckValue{}, &trueValue, "",
			))
		}
	case "type":
		task.Columns[columnIndex].Type = strings.ToLower(strings.TrimSpace(value))
	case "mask":
		task.Columns[columnIndex].Mask = strings.TrimSpace(value)
	case "primary_key":
		boolValue, err := strconv.ParseBool(value)
		if err != nil {
			return errors.Wrapf(err, "failed parsing primary_key for column %s", columnName)
		}
		task.Columns[columnIndex].PrimaryKey = boolValue
	case "default":
		task.Columns[columnIndex].Default = strings.TrimSpace(value)
	case "collation":
		task.Columns[columnIndex].Collation = strings.TrimSpace(value)
	case "precision":
		intValue, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return errors.Wrapf(err, "failed parsing precision for column %s", columnName)
		}
		task.Columns[columnIndex].Precision = &intValue
	case "scale":
		intValue, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return errors.Wrapf(err, "failed parsing scale for column %s", columnName)
		}
		task.Columns[columnIndex].Scale = &intValue
	case "length":
		intValue, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return errors.Wrapf(err, "failed parsing length for column %s", columnName)
		}
		task.Columns[columnIndex].Length = &intValue
	}

	return nil
}

// ValidateAssetYAML extracts the YAML from an asset file and strict-decodes it,
// returning an error if unknown fields are found.
// Returns nil for single-line comment assets that are not YAML-parseable.
func ValidateAssetYAML(fs afero.Fs, filePath string, defType TaskDefinitionType) error {
	var data []byte

	if defType == YamlTask {
		var err error
		data, err = afero.ReadFile(fs, filePath)
		if err != nil {
			return errors.Wrapf(err, "failed to read file %s", filePath)
		}
	} else {
		file, err := fs.Open(filePath)
		if err != nil {
			return errors.Wrapf(err, "failed to open file %s", filePath)
		}
		defer file.Close()

		if !isEmbeddedYamlComment(file, possiblePrefixesForCommentBlocks) {
			return nil
		}

		rows, _ := readUntilComments(file, possiblePrefixesForCommentBlocks, possibleSuffixesForCommentBlocks)
		if strings.TrimSpace(rows) == "" {
			return nil
		}
		data = []byte(rows)
	}

	var td taskDefinition
	return path.ConvertYamlToObjectStrict(data, &td)
}
