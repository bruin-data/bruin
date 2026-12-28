package byname

import (
	"context"
	"fmt"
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
