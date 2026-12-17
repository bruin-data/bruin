package lint

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
)

func sqlLocation(file pipeline.ExecutableFile, source *jinja.SourceMap, err error) string {
	var parse *sqlengine.ParseError
	if errors.As(err, &parse) && len(parse.Errors) > 0 && source.Rendered != "" {
		var messages []string
		for _, d := range parse.Errors {
			start := 0
			for i := 0; i < d.Start && start < len(source.Rendered); i++ {
				_, size := utf8.DecodeRuneInString(source.Rendered[start:])
				start += size
			}
			end := start + len(d.Highlight)
			if end > len(source.Rendered) {
				return ansiEscape.ReplaceAllString(err.Error(), "")
			}
			location := "rendered " + sqlRange(pipeline.ExecutableFile{Content: source.Rendered}, start, end)
			if a, b, ok := source.SourceRange(start, end); ok && b <= len(file.Content) {
				location = fmt.Sprintf("%s:%s (%s)", file.Name, sqlRange(file, a, b), location)
			}
			messages = append(messages, fmt.Sprintf("%s: %s [%s]", location, d.Description, d.Highlight))
		}
		return ansiEscape.ReplaceAllString(strings.Join(messages, "\n"), "")
	}
	return ansiEscape.ReplaceAllString(err.Error(), "")
}

func sqlRange(file pipeline.ExecutableFile, start, end int) string {
	position := func(offset int) string {
		prefix := file.Content[:offset]
		line, col := file.FilePosition(1+strings.Count(prefix, "\n"), 1+utf8.RuneCountInString(prefix[strings.LastIndexByte(prefix, '\n')+1:]))
		return fmt.Sprintf("%d:%d", line, col)
	}
	return position(start) + "-" + position(end)
}
