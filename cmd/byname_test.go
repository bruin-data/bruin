package cmd

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeNamer struct{ asked []string }

func (f *fakeNamer) TableColumnNames(_ context.Context, table string) ([]string, error) {
	f.asked = append(f.asked, table)
	if table == "analytics.broken" {
		return nil, errors.New("boom")
	}
	return []string{"id", "city"}, nil
}

type fakeConnections map[string]any

func (f fakeConnections) GetConnection(name string) any { return f[name] }

func TestTableColumnsFetcher(t *testing.T) {
	t.Parallel()
	namer := &fakeNamer{}
	fetch := tableColumnsFetcher(fakeConnections{"duck": namer, "other": struct{}{}})
	ctx := context.Background()

	got, err := fetch(ctx, "duck", "db.analytics.cities")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "city"}, got)
	_, err = fetch(ctx, "duck", "analytics.broken")
	require.Error(t, err)
	_, err = fetch(ctx, "other", "analytics.cities")
	require.Error(t, err, "a connection without TableColumnNames can't be read: an error, not a first run")

	assert.Equal(t, []string{"db.analytics.cities", "analytics.broken"}, namer.asked, "the name is passed as written, database part included")
}
