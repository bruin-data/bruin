package query

import (
	"context"
	"regexp"
	"strings"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/pkg/errors"
	"github.com/spf13/afero"
)

type Query struct {
	VariableDefinitions []string
	Query               string
	Args                []any
	Annotations         map[string]string `json:"-"`
	// AnnotationJSON is the same annotations as the JSON object in the SQL comment, for native tags that take JSON.
	AnnotationJSON string `json:"-"`
}

type QueryResult struct {
	Columns     []string
	Rows        [][]interface{}
	ColumnTypes []string
	Execution   *QueryExecutionSummary
}

type QueryExtractor interface {
	ExtractQueriesFromString(filepath string) ([]*Query, error)
	CloneForAsset(ctx context.Context, pipeline *pipeline.Pipeline, asset *pipeline.Asset) (QueryExtractor, error)
	ReextractQueriesFromSlice(content []string) ([]string, error)
}

func (q Query) ToExplainQuery() string {
	// take only the first 10 characters since the actual queries may be pretty large
	lowerQuery := strings.ToLower(q.Query[:min(10, len(q.Query))])
	if strings.HasPrefix(lowerQuery, "explain ") {
		return ensureSemicolon(q.Query)
	}

	if strings.HasPrefix(lowerQuery, "use ") {
		return ensureSemicolon(q.Query)
	}

	eq := ""
	if len(q.VariableDefinitions) > 0 {
		eq += strings.Join(q.VariableDefinitions, ";\n") + ";\n"
	}

	eq += "EXPLAIN " + q.Query
	eq = ensureSemicolon(eq)

	return eq
}

func ensureSemicolon(query string) string {
	if !strings.HasSuffix(query, ";") {
		return query + ";"
	}

	return query
}

func (q Query) ToDryRunQuery() string {
	eq := ""
	if len(q.VariableDefinitions) > 0 {
		eq += strings.Join(q.VariableDefinitions, ";\n") + ";\n"
	}

	eq += q.Query
	if !strings.HasSuffix(eq, ";") {
		eq += ";"
	}

	return eq
}

func (q Query) String() string {
	return q.Query
}

var (
	oraclePLSQLDDLStartRegex = regexp.MustCompile(`(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:NON)?EDITIONABLE\s+)?(?:PROCEDURE|FUNCTION|PACKAGE(?:\s+BODY)?|TRIGGER|TYPE\s+BODY)\b`)
	oraclePLSQLDDLBodyRegex  = regexp.MustCompile(`(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:NON)?EDITIONABLE\s+)?(?:PACKAGE(?:\s+BODY)?|TYPE\s+BODY)\b`)
	oraclePLSQLDDLNameRegex  = regexp.MustCompile(`(?is)^CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:NON)?EDITIONABLE\s+)?(?:PACKAGE(?:\s+BODY)?|TYPE\s+BODY)\s+([A-Z0-9_$#".]+)\b`)
	oraclePLSQLBeginRegex    = regexp.MustCompile(`\bBEGIN\b`)
	oraclePLSQLEndRegex      = regexp.MustCompile(`\bEND(?:\s+([A-Z0-9_$#".]+))?\b`)
	oraclePLSQLBlockEndRegex = regexp.MustCompile(`(?s)\bEND(?:\s+([A-Z0-9_$#".]+))?\s*$`)
)

// stripSQLComments replaces every SQL comment in content with a newline.
//
// It scans rather than pattern-matches so that string literals, quoted
// identifiers and Oracle q-quotes are skipped whole: `--` and `/*` inside
// 'run -- 1' are data, not comments, and a regular expression cannot tell the
// difference. As with a line comment in SQL, `--` only opens one at the start of
// the text or after whitespace, so `x--1` is left intact.
//
// Jinja comments are skipped whole for the same reason, because this runs before
// rendering and their contents would otherwise be scanned as SQL.
//
// backslashEscapes selects how a backslash inside a string literal is read:
// Spark, Sail, Snowflake and Redshift let it escape the following quote, while
// Trino, Dremio, Oracle and Postgres with standard_conforming_strings treat it as
// data. A Postgres `E'…'` literal always escapes, whatever the flag says. Getting
// this wrong leaves the run mispaired, so a comment that follows can be read as
// string data and survive — and a `;` inside a surviving comment then splits one
// statement into two.
//
// An unterminated delimiter is emitted as a single ordinary character and
// scanning continues, so quoting the scanner does not model costs a re-sync at
// the next delimiter rather than leaving every remaining comment unstripped.
// `#`-to-end-of-line comments are the remaining known gap; no platform wired to
// this extractor uses them, and they cannot be recognised because `#` is a valid
// operator or identifier character elsewhere.
func stripSQLComments(content string, backslashEscapes bool) string {
	out := make([]byte, 0, len(content))
	afterSpace := true
	// Once a delimiter has no terminator in the remainder it has none from any
	// later index either, so a failed search is remembered instead of being
	// repeated for every later occurrence. Without this, input such as a long run
	// of `'\` is quadratic.
	noBlockEnd, noJinjaEnd := false, false
	// Quote failures are tracked per escaping mode, since the two modes search for
	// different terminators and a failure in one says nothing about the other.
	var noQuoteEnd [2][256]bool
	var noQQuoteEnd [256]bool

	// code emits the byte at index as ordinary SQL and advances one position.
	code := func(index int) int {
		out = append(out, content[index])
		afterSpace = false
		return index + 1
	}
	// comment replaces the run just scanned with a newline, dropping the
	// horizontal whitespace before it the way the regexp this replaced did.
	comment := func(end int) int {
		out = append(trimTrailingBlanks(out), '\n')
		afterSpace = true
		return end
	}

	for i := 0; i < len(content); {
		var next byte
		if i+1 < len(content) {
			next = content[i+1]
		}

		switch ch := content[i]; {
		case ch == '\'' || ch == '"' || ch == '`':
			// A Postgres E'…' literal escapes with backslashes even in a dialect
			// where an ordinary literal does not.
			escapes := backslashEscapes || isEscapeStringStart(content, i)
			slot := 0
			if escapes {
				slot = 1
			}
			if noQuoteEnd[slot][ch] {
				i = code(i)
				continue
			}
			end, terminated := endOfQuotedRun(content, i, escapes)
			if !terminated {
				noQuoteEnd[slot][ch] = true
				i = code(i)
				continue
			}
			out = append(out, content[i:end]...)
			afterSpace = false
			i = end
		case isOracleQQuoteStart(content, i):
			closer := oracleQQuoteEndDelimiterAt(content, i)
			if noQQuoteEnd[closer] {
				i = code(i)
				continue
			}
			end, terminated := endOfQQuotedRun(content, i)
			if !terminated {
				noQQuoteEnd[closer] = true
				i = code(i)
				continue
			}
			out = append(out, content[i:end]...)
			afterSpace = false
			i = end
		case ch == '-' && next == '-' && afterSpace:
			i = comment(endOfLineComment(content, i))
		case ch == '/' && next == '*':
			if noBlockEnd {
				i = code(i)
				continue
			}
			end, terminated := endOfDelimitedRun(content, i, "*/")
			if !terminated {
				noBlockEnd = true
				i = code(i)
				continue
			}
			i = comment(end)
		case ch == '{' && next == '#':
			if noJinjaEnd {
				i = code(i)
				continue
			}
			end, terminated := endOfDelimitedRun(content, i, "#}")
			if !terminated {
				noJinjaEnd = true
				i = code(i)
				continue
			}
			// Skipped whole rather than replaced: the renderer deletes it, and it
			// honours the `{#-`/`-#}` whitespace controls that a substituted
			// newline would break for a comment inside a token.
			out = append(out, content[i:end]...)
			afterSpace = false
			i = end
		default:
			out = append(out, ch)
			afterSpace = ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\f'
			i++
		}
	}

	return string(out)
}

// isOracleQQuoteStart reports whether a q-quoted literal opens at index. The `q`
// has to start a token, so that an identifier ending in q followed by an
// ordinary literal — `max_q'abc'` — is not mistaken for one.
func isOracleQQuoteStart(content string, index int) bool {
	return oracleQQuoteEndDelimiterAt(content, index) != 0 && startsToken(content, index)
}

// isEscapeStringStart reports whether the quote at index opens a Postgres
// escape-string literal, `E'…'`, in which a backslash always escapes the next
// character regardless of standard_conforming_strings.
func isEscapeStringStart(content string, index int) bool {
	if content[index] != '\'' || index == 0 {
		return false
	}
	if previous := content[index-1]; previous != 'E' && previous != 'e' {
		return false
	}
	return startsToken(content, index-1)
}

// startsToken reports whether index begins a new SQL token, i.e. it is not
// preceded by an identifier character.
func startsToken(content string, index int) bool {
	if index == 0 {
		return true
	}
	return !isIdentifierByte(content[index-1])
}

func isIdentifierByte(b byte) bool {
	switch {
	case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9':
		return true
	case b == '_', b == '$', b == '#':
		return true
	default:
		return false
	}
}

// endOfQuotedRun returns the index just past the quoted run that starts at
// index. A doubled quote character is always an escaped one; a backslashed one is
// too when the dialect says so and the run is a string literal, since
// backtick-quoted identifiers only ever use doubling.
func endOfQuotedRun(content string, index int, backslashEscapes bool) (int, bool) {
	quote := content[index]
	escapeWithBackslash := backslashEscapes && quote != '`'
	for i := index + 1; i < len(content); i++ {
		switch content[i] {
		case '\\':
			if escapeWithBackslash {
				i++
			}
		case quote:
			if i+1 < len(content) && content[i+1] == quote {
				i++
				continue
			}
			return i + 1, true
		}
	}
	return len(content), false
}

// endOfQQuotedRun returns the index just past the Oracle q-quote that starts at
// index, e.g. q'[it's fine]'.
func endOfQQuotedRun(content string, index int) (int, bool) {
	closer := oracleQQuoteEndDelimiterAt(content, index)
	for i := index + 3; i < len(content)-1; i++ {
		if content[i] == closer && content[i+1] == '\'' {
			return i + 2, true
		}
	}
	return len(content), false
}

// endOfLineComment returns the index just past the line comment that starts at
// index, including its terminating newline.
func endOfLineComment(content string, index int) int {
	for i := index; i < len(content); i++ {
		if content[i] == '\n' {
			return i + 1
		}
		if content[i] == '\r' {
			if i+1 < len(content) && content[i+1] == '\n' {
				return i + 2
			}
			return i + 1
		}
	}
	return len(content)
}

// endOfDelimitedRun returns the index just past the two-character-delimited run
// that starts at index, such as a block comment closed by `*/`.
func endOfDelimitedRun(content string, index int, closer string) (int, bool) {
	if end := strings.Index(content[index+2:], closer); end >= 0 {
		return index + 2 + end + len(closer), true
	}
	return len(content), false
}

func trimTrailingBlanks(out []byte) []byte {
	for len(out) > 0 && (out[len(out)-1] == ' ' || out[len(out)-1] == '\t') {
		out = out[:len(out)-1]
	}
	return out
}

// FileQuerySplitterExtractor is a regular file extractor, but it splits the queries in the given file into multiple
// instances. For usecases that require EXPLAIN statements, such as validating Snowflake queries, it is not possible
// to use a single query with multiple statements, so we need to split them into multiple queries.
type FileQuerySplitterExtractor struct {
	Fs                        afero.Fs
	Renderer                  jinja.RendererInterface
	PreserveSessionStatements bool
	// BackslashEscapes marks a dialect in which a backslash escapes the next
	// character inside a string literal, so that comment stripping pairs quotes
	// the way the engine will. See stripSQLComments.
	BackslashEscapes bool
}

// RenderScript applies the same comment handling and templating before
// execution and dependency analysis, retaining the complete SQL script.
func (f FileQuerySplitterExtractor) RenderScript(content string) (string, error) {
	return f.Renderer.Render(stripSQLComments(content, f.BackslashEscapes))
}

func (f FileQuerySplitterExtractor) ExtractQueriesFromString(content string) ([]*Query, error) {
	cleanedUpQueries, err := f.RenderScript(content)
	if err != nil {
		return nil, errors.Wrap(err, "could not render file while extracting the queries with the split query extractor")
	}

	return splitQueries(cleanedUpQueries, f.PreserveSessionStatements), nil
}

func splitQueries(fileContent string, preserveSessionStatements bool) []*Query {
	queries := make([]*Query, 0)
	var sqlVariablesSeenSoFar []string

	for _, query := range strings.Split(fileContent, ";") {
		query = strings.TrimSpace(query)
		if len(query) == 0 {
			continue
		}

		queryLines := strings.Split(query, "\n")
		cleanQueryRows := make([]string, 0, len(queryLines))
		for _, line := range queryLines {
			emptyLine := strings.TrimSpace(line)
			if len(emptyLine) == 0 {
				continue
			}

			cleanQueryRows = append(cleanQueryRows, line)
		}

		cleanQuery := strings.TrimSpace(strings.Join(cleanQueryRows, "\n"))
		lowerCaseVersion := strings.ToLower(cleanQuery)
		if isVariableStatement(lowerCaseVersion) {
			if preserveSessionStatements {
				queries = append(queries, &Query{Query: cleanQuery})
				continue
			}
			sqlVariablesSeenSoFar = append(sqlVariablesSeenSoFar, cleanQuery)
			continue
		}

		if isUseStatement(lowerCaseVersion) {
			if preserveSessionStatements {
				queries = append(queries, &Query{Query: cleanQuery})
			}
			continue
		}

		queries = append(queries, &Query{
			VariableDefinitions: sqlVariablesSeenSoFar,
			Query:               strings.TrimSpace(cleanQuery),
		})
	}

	return queries
}

func isVariableStatement(lower string) bool {
	return strings.HasPrefix(lower, "set") || strings.HasPrefix(lower, "declare")
}

func isUseStatement(lower string) bool { return strings.HasPrefix(lower, "use") }

// MainQuery is the one query that isn't a session statement (SET, DECLARE, USE, RESET); ok is false when
// there is none or more than one (a script).
func MainQuery(queries []*Query) (main *Query, ok bool) {
	for _, q := range queries {
		lower := strings.ToLower(strings.TrimSpace(q.Query))
		if isVariableStatement(lower) || isUseStatement(lower) || strings.HasPrefix(lower, "reset") {
			continue
		}
		if main != nil {
			return nil, false
		}
		main = q
	}
	return main, main != nil
}

// MainQueryWithUse is MainQuery after the USE statements that run before it, for the by-name check to read the
// query's tables where the session reads them.
func MainQueryWithUse(queries []*Query) (string, bool) {
	main, ok := MainQuery(queries)
	if !ok {
		return "", false
	}
	var statements []string
	for _, q := range queries {
		if q == main {
			break
		}
		if isUseStatement(strings.ToLower(strings.TrimSpace(q.Query))) {
			statements = append(statements, strings.TrimSuffix(strings.TrimSpace(q.Query), ";"))
		}
	}
	return strings.Join(append(statements, main.String()), ";\n"), true
}

// SplitQueriesPreservingSessionStatements splits an already-rendered SQL
// script while retaining statements that configure the current SQL session. It is
// only used by Spark, which escapes with backslashes.
func SplitQueriesPreservingSessionStatements(content string) []*Query {
	cleanedUpQueries := stripSQLComments(content, true)
	return splitQueries(cleanedUpQueries, true)
}

func (f FileQuerySplitterExtractor) CloneForAsset(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) (QueryExtractor, error) {
	renderer, err := f.Renderer.CloneForAsset(ctx, p, t)
	if err != nil {
		return nil, err
	}

	return &FileQuerySplitterExtractor{
		Renderer:                  renderer,
		Fs:                        f.Fs,
		PreserveSessionStatements: f.PreserveSessionStatements,
		BackslashEscapes:          f.BackslashEscapes,
	}, nil
}

func (f FileQuerySplitterExtractor) ReextractQueriesFromSlice(content []string) ([]string, error) {
	return nil, errors.New("not implemented")
}

// OracleScriptExtractor splits Oracle SQL scripts into executable statements.
// Oracle drivers execute one SQL or PL/SQL unit per call, unlike SQL*Plus-style
// clients that understand semicolon-delimited scripts and standalone slash
// block terminators.
type OracleScriptExtractor struct {
	Fs       afero.Fs
	Renderer jinja.RendererInterface
}

func (f OracleScriptExtractor) ExtractQueriesFromString(content string) ([]*Query, error) {
	rendered, err := f.Renderer.Render(strings.TrimSpace(content))
	if err != nil {
		return nil, errors.Wrap(err, "could not render file while extracting Oracle script queries")
	}

	return splitOracleQueries(rendered), nil
}

func (f OracleScriptExtractor) CloneForAsset(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) (QueryExtractor, error) {
	renderer, err := f.Renderer.CloneForAsset(ctx, p, t)
	if err != nil {
		return nil, err
	}

	return &OracleScriptExtractor{
		Renderer: renderer,
		Fs:       f.Fs,
	}, nil
}

func (f OracleScriptExtractor) ReextractQueriesFromSlice(content []string) ([]string, error) {
	allQueries := make([]string, 0, len(content))
	for _, query := range content {
		rendered, err := f.Renderer.Render(strings.TrimSpace(query))
		if err != nil {
			return nil, errors.Wrap(err, "could not render file while re-extracting Oracle script queries")
		}
		for _, extracted := range splitOracleQueries(rendered) {
			allQueries = append(allQueries, extracted.Query)
		}
	}

	return allQueries, nil
}

func splitOracleQueries(fileContent string) []*Query {
	statements := splitOracleStatements(fileContent)
	queries := make([]*Query, 0, len(statements))
	for _, statement := range statements {
		statement = strings.TrimSpace(removeStandaloneOracleSlash(statement))
		if statement == "" || strings.TrimSpace(stripSQLComments(statement, false /* Oracle treats a backslash as data */)) == "" {
			continue
		}
		queries = append(queries, &Query{Query: statement})
	}

	return queries
}

func splitOracleStatements(fileContent string) []string {
	statements := make([]string, 0)
	var current strings.Builder
	inSingleQuote := false
	inDoubleQuote := false
	inQQuote := false
	var qQuoteEnd byte
	inLineComment := false
	inBlockComment := false

	for i := 0; i < len(fileContent); i++ {
		ch := fileContent[i]
		var next byte
		if i+1 < len(fileContent) {
			next = fileContent[i+1]
		}
		qQuoteEndAtIndex := oracleQQuoteEndDelimiterAt(fileContent, i)

		switch {
		case inLineComment:
			current.WriteByte(ch)
			if ch == '\n' || ch == '\r' {
				inLineComment = false
			}
			continue
		case inBlockComment:
			current.WriteByte(ch)
			if ch == '*' && next == '/' {
				current.WriteByte(next)
				i++
				inBlockComment = false
			}
			continue
		case inSingleQuote:
			current.WriteByte(ch)
			if ch == '\'' {
				if next == '\'' {
					current.WriteByte(next)
					i++
					continue
				}
				inSingleQuote = false
			}
			continue
		case inDoubleQuote:
			current.WriteByte(ch)
			if ch == '"' {
				if next == '"' {
					current.WriteByte(next)
					i++
					continue
				}
				inDoubleQuote = false
			}
			continue
		case inQQuote:
			current.WriteByte(ch)
			if ch == qQuoteEnd && next == '\'' {
				current.WriteByte(next)
				i++
				inQQuote = false
			}
			continue
		}

		switch {
		case ch == '-' && next == '-':
			current.WriteByte(ch)
			current.WriteByte(next)
			i++
			inLineComment = true
			continue
		case ch == '/' && next == '*':
			current.WriteByte(ch)
			current.WriteByte(next)
			i++
			inBlockComment = true
			continue
		case qQuoteEndAtIndex != 0:
			current.WriteByte(ch)
			current.WriteByte(next)
			current.WriteByte(fileContent[i+2])
			qQuoteEnd = qQuoteEndAtIndex
			i += 2
			inQQuote = true
			continue
		case ch == '\'':
			current.WriteByte(ch)
			inSingleQuote = true
			continue
		case ch == '"':
			current.WriteByte(ch)
			inDoubleQuote = true
			continue
		case ch == ';':
			statementBeforeTerminator := strings.TrimSpace(current.String())
			if oracleStatementStartsPLSQLBlock(statementBeforeTerminator) && !oraclePLSQLBlockComplete(statementBeforeTerminator) {
				current.WriteByte(ch)
				continue
			}
			current.WriteByte(ch)
			statements = append(statements, current.String())
			current.Reset()
			continue
		}

		current.WriteByte(ch)
	}

	if strings.TrimSpace(current.String()) != "" {
		statements = append(statements, current.String())
	}

	return statements
}

func oracleStatementStartsPLSQLBlock(statement string) bool {
	normalized := oraclePLSQLComparableText(statement)
	return oracleHasAnonymousPLSQLPrefix(normalized, "BEGIN") || oracleHasAnonymousPLSQLPrefix(normalized, "DECLARE") || oraclePLSQLDDLStartRegex.MatchString(normalized)
}

func oraclePLSQLBlockComplete(statement string) bool {
	normalized := oraclePLSQLComparableText(statement)
	normalized = strings.TrimSuffix(normalized, ";")
	matches := oraclePLSQLBlockEndRegex.FindStringSubmatch(normalized)
	if len(matches) == 0 {
		return false
	}
	if len(matches) > 1 && oracleEndLabelIsControlKeyword(matches[1]) {
		return false
	}
	ddlBodyName := oraclePLSQLDDLBodyName(normalized)

	depth := 0
	if ddlBodyName != "" || oraclePLSQLDDLBodyRegex.MatchString(normalized) {
		depth++
	}
	depth += len(oraclePLSQLBeginRegex.FindAllString(normalized, -1))
	for _, match := range oraclePLSQLEndRegex.FindAllStringSubmatch(normalized, -1) {
		if len(match) > 1 && oracleEndLabelIsControlKeyword(match[1]) {
			continue
		}
		depth--
	}

	if depth <= 0 {
		return true
	}
	if depth == 1 && ddlBodyName != "" && len(matches) > 1 {
		return oracleEndLabelMatchesObjectName(matches[1], ddlBodyName)
	}
	return false
}

func oraclePLSQLComparableText(statement string) string {
	withoutComments := stripSQLComments(statement, false /* Oracle treats a backslash as data */)
	withoutQuotedText := oracleMaskOracleQuotedText(withoutComments)
	return strings.ToUpper(strings.TrimSpace(withoutQuotedText))
}

func oracleHasAnonymousPLSQLPrefix(statement, prefix string) bool {
	if !strings.HasPrefix(statement, prefix) {
		return false
	}
	if len(statement) == len(prefix) {
		return true
	}
	switch statement[len(prefix)] {
	case ' ', '\n', '\r', '\t':
		return true
	default:
		return false
	}
}

func oracleMaskOracleQuotedText(statement string) string {
	var masked strings.Builder
	masked.Grow(len(statement))

	var quote byte
	var qQuoteEnd byte
	for i := 0; i < len(statement); i++ {
		ch := statement[i]
		switch {
		case qQuoteEnd != 0:
			if ch == qQuoteEnd && i+1 < len(statement) && statement[i+1] == '\'' {
				masked.WriteString("  ")
				i++
				qQuoteEnd = 0
				continue
			}
			if ch == '\n' || ch == '\r' {
				masked.WriteByte(ch)
			} else {
				masked.WriteByte(' ')
			}
			continue
		case quote == 0:
			if endDelimiter := oracleQQuoteEndDelimiterAt(statement, i); endDelimiter != 0 {
				masked.WriteString("   ")
				qQuoteEnd = endDelimiter
				i += 2
				continue
			}
			if ch == '\'' || ch == '"' {
				quote = ch
				masked.WriteByte(' ')
				continue
			}
			masked.WriteByte(ch)
			continue
		}

		switch {
		case ch == quote && i+1 < len(statement) && statement[i+1] == quote:
			masked.WriteString("  ")
			i++
		case ch == quote:
			quote = 0
			masked.WriteByte(' ')
		case ch == '\n' || ch == '\r':
			masked.WriteByte(ch)
		default:
			masked.WriteByte(' ')
		}
	}

	return masked.String()
}

func oracleQQuoteEndDelimiterAt(statement string, index int) byte {
	if index+2 >= len(statement) {
		return 0
	}
	ch := statement[index]
	if ch != 'q' && ch != 'Q' {
		return 0
	}
	if statement[index+1] != '\'' {
		return 0
	}
	switch opener := statement[index+2]; opener {
	case '[':
		return ']'
	case '{':
		return '}'
	case '(':
		return ')'
	case '<':
		return '>'
	case '\'', ' ', '\t', '\n', '\r':
		return 0
	default:
		return opener
	}
}

func oraclePLSQLDDLBodyName(statement string) string {
	match := oraclePLSQLDDLNameRegex.FindStringSubmatch(statement)
	if len(match) < 2 {
		return ""
	}
	return match[1]
}

func oracleEndLabelMatchesObjectName(label, objectName string) bool {
	label = strings.Trim(label, `"`)
	if label == "" {
		return false
	}
	nameParts := strings.Split(objectName, ".")
	objectName = strings.Trim(nameParts[len(nameParts)-1], `"`)
	return label == objectName
}

func oracleEndLabelIsControlKeyword(label string) bool {
	switch label {
	case "IF", "LOOP", "CASE":
		return true
	default:
		return false
	}
}

func removeStandaloneOracleSlash(statement string) string {
	lines := strings.Split(strings.TrimSpace(statement), "\n")
	filtered := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.TrimSpace(line) == "/" {
			continue
		}
		filtered = append(filtered, line)
	}
	return strings.Join(filtered, "\n")
}

// WholeFileExtractor is a regular file extractor that returns the whole file content as the query string. It is useful
// for cases where the whole file content can be treated as a single query, such as validating GoogleCloudPlatform queries via dry-run.
type WholeFileExtractor struct {
	Fs       afero.Fs
	Renderer jinja.RendererInterface
}

func (f *WholeFileExtractor) ExtractQueriesFromString(content string) ([]*Query, error) {
	render, err := f.Renderer.Render(strings.TrimSpace(content))
	if err != nil {
		return nil, errors.Wrap(err, "could not render file while extracting the queries from the whole file")
	}

	return []*Query{
		{
			Query: render,
		},
	}, nil
}

func (f *WholeFileExtractor) ReextractQueriesFromSlice(content []string) ([]string, error) {
	allQueries := make([]string, 0, len(content))
	for _, query := range content {
		q, err := f.Renderer.Render(strings.TrimSpace(query))
		if err != nil {
			return nil, errors.Wrap(err, "could not render file while re-extracting the queries from the whole file")
		}
		allQueries = append(allQueries, q)
	}

	return allQueries, nil
}

func (f *WholeFileExtractor) CloneForAsset(ctx context.Context, p *pipeline.Pipeline, t *pipeline.Asset) (QueryExtractor, error) {
	renderer, err := f.Renderer.CloneForAsset(ctx, p, t)
	if err != nil {
		return nil, err
	}

	return &WholeFileExtractor{
		Renderer: renderer,
		Fs:       f.Fs,
	}, nil
}

// AssetCloner is the part of a QueryExtractor that renders one asset.
type AssetCloner interface {
	CloneForAsset(ctx context.Context, pipeline *pipeline.Pipeline, asset *pipeline.Asset) (QueryExtractor, error)
}

// AssetRenderer returns an asset's query rendered the way its run renders it.
func AssetRenderer(extractor AssetCloner, p *pipeline.Pipeline) func(ctx context.Context, a *pipeline.Asset) (string, error) {
	return func(ctx context.Context, a *pipeline.Asset) (string, error) {
		ex, err := extractor.CloneForAsset(ctx, p, a)
		if err != nil {
			return "", err
		}
		queries, err := ex.ExtractQueriesFromString(a.ExecutableFile.Content)
		if err != nil {
			return "", err
		}
		if len(queries) == 1 {
			return queries[0].Query, nil
		}
		q, ok := MainQuery(queries)
		if !ok {
			return "", errors.Errorf("asset '%s' has %d queries", a.Name, len(queries))
		}
		return q.Query, nil
	}
}
