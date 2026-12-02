package config

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUpdateConnectionReplacesSettingsAndKeepsTheLink(t *testing.T) {
	t.Parallel()

	cfg, saveAndReload := loadForEditing(t)
	require.NoError(t, cfg.UpdateConnection("default", "my_pg", "analytics_pg", map[string]interface{}{"host": "db.internal", "database": "analytics"}))

	reloaded := saveAndReload()
	assert.Equal(t, map[string]string{
		"default/analytics_pg": "op://Private/bruin-my-pg",
		"prod/prod_pg":         "op://Private/bruin-prod-pg",
	}, vaultReferences(reloaded))

	pg, ok := reloaded.Environments["default"].Connections.GetConnection("analytics_pg").(*PostgresConnection)
	require.True(t, ok)
	assert.Equal(t, "db.internal", pg.Host)
	assert.Equal(t, "analytics", pg.Database)
	assert.Zero(t, pg.Port, "settings left out of --credentials are removed")
	assert.False(t, reloaded.Environments["default"].Connections.Exists("my_pg"))
}

func TestUpdateConnectionChangesOrRemovesTheLink(t *testing.T) {
	t.Parallel()

	cfg, _ := loadForEditing(t)
	require.NoError(t, cfg.UpdateConnection("default", "my_pg", "", map[string]interface{}{"bruin_external_vault": "op://Shared/analytics"}))
	require.NoError(t, cfg.SelectEnvironment("default"))
	assert.Equal(t, map[string]string{"default/my_pg": "op://Shared/analytics", "prod/prod_pg": "op://Private/bruin-prod-pg"}, vaultReferences(cfg))

	require.NoError(t, cfg.UpdateConnection("default", "my_pg", "", map[string]interface{}{"password": "typed", "bruin_external_vault": ""}))
	require.NoError(t, cfg.SelectEnvironment("default"))
	assert.False(t, cfg.UsesExternalVault("my_pg"))
}

func TestUpdateConnectionRefusesWithoutChangingAnything(t *testing.T) {
	t.Parallel()

	for name, update := range map[string]struct {
		env, conn, newName string
		creds              map[string]interface{}
		err                string
	}{
		"unknown environment": {"staging", "my_pg", "", map[string]interface{}{}, "environment 'staging' does not exist"},
		"unknown connection":  {"default", "nope", "", map[string]interface{}{}, "connection 'nope' does not exist"},
		"name taken":          {"default", "my_pg", "plain_pg", map[string]interface{}{}, "a connection named 'plain_pg' already exists"},
		"bad link":            {"default", "plain_pg", "", map[string]interface{}{"bruin_external_vault": "Private/pg"}, "not a vault reference"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, _ := loadForEditing(t)
			err := cfg.UpdateConnection(update.env, update.conn, update.newName, update.creds)
			require.ErrorContains(t, err, update.err)
			assert.True(t, cfg.Environments["default"].Connections.Exists("my_pg"))
			assert.True(t, cfg.Environments["default"].Connections.Exists("plain_pg"))
		})
	}
}

func TestEveryConnectionTypeCanBeAddedUpdatedAndDeleted(t *testing.T) {
	t.Parallel()

	connectionsType := reflect.TypeOf(Connections{})
	for i := range connectionsType.NumField() {
		field := connectionsType.Field(i)
		if !field.IsExported() || field.Type.Kind() != reflect.Slice {
			continue
		}
		connType, _ := yamlTagName(field)
		t.Run(connType, func(t *testing.T) {
			t.Parallel()

			cfg := &Config{Environments: map[string]Environment{"default": {Connections: &Connections{}}}}
			require.NoError(t, cfg.AddConnection("default", "first", connType, map[string]interface{}{}))
			require.NoError(t, cfg.UpdateConnection("default", "first", "second", map[string]interface{}{}))
			require.NoError(t, cfg.DeleteConnection("default", "second"))
			assert.Empty(t, cfg.Environments["default"].Connections.ConnectionsSummaryList())
		})
	}
}

func TestAFailedUpdateKeepsTheOriginal(t *testing.T) {
	t.Parallel()

	cfg, _ := loadForEditing(t)
	creds := map[string]interface{}{"max_concurrent_assets": 0}
	require.Error(t, cfg.UpdateConnection("default", "my_pg", "", creds))
	assert.True(t, cfg.Environments["default"].Connections.Exists("my_pg"))
	assert.Equal(t, map[string]interface{}{"max_concurrent_assets": 0}, creds, "the caller's map is not changed")

	require.NoError(t, cfg.UpdateConnection("default", "plain_pg", "", nil), "nil settings mean an empty connection")
}

func TestUpdateConnectionRefusesANameUsedTwice(t *testing.T) {
	t.Parallel()

	cfg := &Config{Environments: map[string]Environment{"default": {Connections: &Connections{
		Postgres: []PostgresConnection{
			{ConnectionMetadata: ConnectionMetadata{Name: "db"}, Host: "first"},
			{ConnectionMetadata: ConnectionMetadata{Name: "db"}, Host: "second"},
		},
	}}}}
	err := cfg.UpdateConnection("default", "db", "", map[string]interface{}{"bruin_external_vault": "op://Private/db"})
	require.ErrorContains(t, err, "connection 'db' is defined more than once in environment 'default'")
	assert.Len(t, cfg.Environments["default"].Connections.Postgres, 2)
}
