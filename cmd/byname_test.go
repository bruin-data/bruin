package cmd

import (
	"context"
	"errors"
	"testing"

	"github.com/bruin-data/bruin/pkg/ansisql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeColumnGetter struct{ asked [][2]string }

func (f *fakeColumnGetter) GetColumns(_ context.Context, databaseName, tableName string) ([]*ansisql.DBColumn, error) {
	f.asked = append(f.asked, [2]string{databaseName, tableName})
	if tableName == "broken" {
		return nil, errors.New("boom")
	}
	return []*ansisql.DBColumn{{Name: "id"}, {Name: "city"}}, nil
}

type fakeConnections map[string]any

func (f fakeConnections) GetConnection(name string) any { return f[name] }

func TestTableColumnsFetcher(t *testing.T) {
	t.Parallel()
	getter := &fakeColumnGetter{}
	fetch := tableColumnsFetcher(fakeConnections{"duck": getter, "other": struct{}{}})
	ctx := context.Background()

	got, err := fetch(ctx, "duck", "analytics.cities")
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "city"}, got, "names in the order GetColumns returns them")

	_, err = fetch(ctx, "duck", "db.analytics.cities")
	require.NoError(t, err)
	got, err = fetch(ctx, "duck", "cities")
	require.NoError(t, err)
	assert.Nil(t, got, "no schema: nothing to ask")
	_, err = fetch(ctx, "duck", "analytics.broken")
	require.Error(t, err)
	_, err = fetch(ctx, "other", "analytics.cities")
	require.Error(t, err)

	assert.Equal(t, [][2]string{{"analytics", "cities"}, {"analytics", "cities"}, {"analytics", "broken"}}, getter.asked)
}
