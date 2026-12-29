package byname

import (
	"context"
	"fmt"

	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// ReadColumns reads a table's columns (names, or names with types) with read alone when the table is there. Only when
// that read fails or finds none does exists decide: a missing table is a first run (none), an existing one returns
// the read's error.
func ReadColumns[T any](
	ctx context.Context,
	tableName string,
	read func(context.Context, string) ([]T, error),
	exists func(context.Context, string) (bool, error),
) ([]T, error) {
	names, readErr := read(ctx, tableName)
	if readErr == nil && len(names) > 0 {
		return names, nil
	}
	found, err := exists(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if !found {
		return []T{}, nil
	}
	if readErr != nil {
		return nil, readErr
	}
	return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
}

// ReadSchema reads a table's columns with what schema evolution needs in one catalog query (catalog). When that
// finds none or fails, the insert's own read (names) decides: a missing table is a first run (none), one the
// catalog doesn't list (a synonym) is read by name without NOT NULL, and a catalog error on a table is returned.
func ReadSchema(
	ctx context.Context,
	tableName string,
	catalog func(context.Context, string) ([]sqlparser.Column, error),
	names func(context.Context, string) ([]string, error),
) ([]sqlparser.Column, error) {
	cols, catalogErr := catalog(ctx, tableName)
	if catalogErr == nil && len(cols) > 0 {
		return cols, nil
	}
	read, err := names(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if len(read) > 0 && catalogErr != nil {
		return nil, catalogErr
	}
	cols = make([]sqlparser.Column, len(read))
	for i, n := range read {
		cols[i] = sqlparser.Column{Name: n}
	}
	return cols, nil
}
