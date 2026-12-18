package byname

import (
	"context"
	"fmt"
)

// ReadColumns reads a table's column names with read alone when the table is there. Only when that read fails or
// finds none does exists decide: a missing table is a first run (no names), an existing one returns the read's error.
func ReadColumns(
	ctx context.Context,
	tableName string,
	read func(context.Context, string) ([]string, error),
	exists func(context.Context, string) (bool, error),
) ([]string, error) {
	names, readErr := read(ctx, tableName)
	if readErr == nil && len(names) > 0 {
		return names, nil
	}
	found, err := exists(ctx, tableName)
	if err != nil {
		return nil, err
	}
	if !found {
		return []string{}, nil
	}
	if readErr != nil {
		return nil, readErr
	}
	return nil, fmt.Errorf("table '%s' exists but its columns could not be read", tableName)
}
