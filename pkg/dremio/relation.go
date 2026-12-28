package dremio

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/pkg/errors"
)

// Dremio's messages for a path that does not resolve, for example
// "Object 'events' not found within 'analytics'", "Object 'analytics' not found"
// and "Table 'analytics.events' not found".
var (
	objectNotFoundRegex = regexp.MustCompile(`Object '([^']*)' not found(?: within '([^']*)')?`)
	tableNotFoundRegex  = regexp.MustCompile(`Table '([^']*)' not found`)
)

// RelationExists reports whether a table, view or any other dataset exists at
// tableName, so an incremental asset can create its table on the first run.
//
// The materializer writes to the asset name quoted part by part, and Bruin sets
// no session context, so the path resolves from the root of the catalog. The
// check selects from that same path: if Dremio resolves it, something exists.
// It only reports false when Dremio says the path or one of its parents is not
// found and information_schema has no dataset there either; any other error is
// returned.
func (c *Client) RelationExists(ctx context.Context, tableName string) (bool, error) {
	parts, err := relationPath(tableName)
	if err != nil {
		return false, err
	}

	probe := "SELECT 1 FROM " + quoteIdentifier(tableName) + " LIMIT 0"
	probeErr := c.runProbe(ctx, probe)
	if probeErr == nil {
		return true, nil
	}
	if !isPathNotFound(probeErr.Error(), parts) {
		return false, errors.Wrapf(probeErr, "failed to check whether table '%s' exists", tableName)
	}

	listed, err := c.listedInInformationSchema(ctx, parts)
	if err != nil {
		return false, errors.Wrapf(err, "failed to check whether table '%s' exists", tableName)
	}

	return listed, nil
}

// CanCheckRelation reports whether RelationExists can resolve the asset name.
func CanCheckRelation(tableName string) bool {
	_, err := relationPath(tableName)
	return err == nil
}

// relationPath splits tableName into the path the materializer writes to. A bare
// table name has no folder, and Dremio places it relative to a context Bruin does
// not control, so it cannot be checked.
func relationPath(tableName string) ([]string, error) {
	parts := strings.Split(tableName, ".")
	if len(parts) < 2 {
		return nil, fmt.Errorf("cannot check whether table '%s' exists: the name must be in the format folder.table", tableName)
	}
	for _, part := range parts {
		if part == "" {
			return nil, fmt.Errorf("cannot check whether table '%s' exists: the name has an empty component", tableName)
		}
		if strings.Contains(part, `"`) {
			return nil, fmt.Errorf("cannot check whether table '%s' exists: quoted names are not supported", tableName)
		}
	}

	return parts, nil
}

func (c *Client) runProbe(ctx context.Context, probe string) error {
	rows, err := c.connection.QueryContext(ctx, probe)
	if err != nil {
		return err
	}
	defer rows.Close()

	// The probe returns no rows; reading the stream surfaces errors that Dremio
	// reports after planning.
	rows.Next()

	return rows.Err()
}

// isPathNotFound reports whether message is Dremio saying that parts, or one of
// its parents, does not exist. Errors that name other objects, for example a
// table a view at the path reads from, do not count.
func isPathNotFound(message string, parts []string) bool {
	for _, match := range objectNotFoundRegex.FindAllStringSubmatch(message, -1) {
		object, parent := match[1], match[2]
		for i, part := range parts {
			if !strings.EqualFold(object, part) {
				continue
			}
			if parent == "" || strings.EqualFold(parent, strings.Join(parts[:i], ".")) {
				return true
			}
		}
	}

	for _, match := range tableNotFoundRegex.FindAllStringSubmatch(message, -1) {
		for i := range parts {
			if strings.EqualFold(match[1], strings.Join(parts[i:], ".")) {
				return true
			}
		}
	}

	return false
}

// listedInInformationSchema reports whether information_schema lists a table or
// view at parts. Dremio resolves paths case-insensitively, so the names are
// compared that way too.
func (c *Client) listedInInformationSchema(ctx context.Context, parts []string) (bool, error) {
	schema := strings.Join(parts[:len(parts)-1], ".")
	table := parts[len(parts)-1]
	q := fmt.Sprintf(
		`SELECT 1 FROM information_schema."tables" WHERE LOWER(table_schema) = LOWER(%s) AND LOWER(table_name) = LOWER(%s) LIMIT 1`,
		quoteLiteral(schema), quoteLiteral(table),
	)

	rows, err := c.connection.QueryContext(ctx, q)
	if err != nil {
		return false, err
	}
	defer rows.Close()

	listed := rows.Next()
	if err := rows.Err(); err != nil {
		return false, err
	}

	return listed, nil
}

func quoteLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}
