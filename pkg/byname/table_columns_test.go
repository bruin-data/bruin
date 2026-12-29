package byname

import (
	"context"
	"errors"
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadColumns(t *testing.T) {
	t.Parallel()
	readErr := errors.New("failed to read the columns of table 't': permission denied")
	tests := []struct {
		name       string
		names      []string
		readErr    error
		exists     bool
		existsErr  error
		want       []string
		wantErr    string
		wantExists bool
	}{
		{name: "the read works: its names, no existence check", names: []string{"id", "City"}, want: []string{"id", "City"}},
		{name: "the read fails and the table is missing: first run", readErr: readErr, want: []string{}, wantExists: true},
		{name: "the read fails on an existing table: the read's error", readErr: readErr, exists: true, wantErr: "permission denied", wantExists: true},
		{name: "the read finds nothing on an existing table: an error", exists: true, wantErr: "exists but its columns could not be read", wantExists: true},
		{name: "the existence check fails too: its error", readErr: readErr, existsErr: errors.New("quoted names are not supported"), wantErr: "quoted names", wantExists: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			asked := false
			got, err := ReadColumns(context.Background(), "t",
				func(context.Context, string) ([]string, error) { return tt.names, tt.readErr },
				func(context.Context, string) (bool, error) { asked = true; return tt.exists, tt.existsErr })
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
			assert.Equal(t, tt.wantExists, asked)
		})
	}
}

func TestReadSchema(t *testing.T) {
	t.Parallel()
	catalogErr := errors.New("SHOW CREATE TABLE failed")
	full := []sqlparser.Column{{Name: "id", Type: "int", Required: true}, {Name: "note", Type: "text"}}
	tests := []struct {
		name       string
		catalog    []sqlparser.Column
		catalogErr error
		names      []string
		namesErr   error
		want       []sqlparser.Column
		wantErr    string
		wantNames  bool
	}{
		{name: "the catalog lists the table: its columns, no names read", catalog: full, want: full},
		{name: "the catalog finds nothing, the table is missing: first run", names: []string{}, want: []sqlparser.Column{}, wantNames: true},
		{name: "the catalog fails, the table is missing: first run", catalogErr: catalogErr, names: []string{}, want: []sqlparser.Column{}, wantNames: true},
		{name: "the catalog doesn't list it (a synonym): names, without NOT NULL", names: []string{"id"}, want: []sqlparser.Column{{Name: "id"}}, wantNames: true},
		{name: "the catalog fails on a table that is there: the catalog's error", catalogErr: catalogErr, names: []string{"id"}, wantErr: "SHOW CREATE TABLE failed", wantNames: true},
		{name: "the names read fails: its error", namesErr: errors.New("permission denied"), wantErr: "permission denied", wantNames: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			namesRead := false
			got, err := ReadSchema(t.Context(), "t",
				func(context.Context, string) ([]sqlparser.Column, error) { return tt.catalog, tt.catalogErr },
				func(context.Context, string) ([]string, error) { namesRead = true; return tt.names, tt.namesErr })
			assert.Equal(t, tt.wantNames, namesRead)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
