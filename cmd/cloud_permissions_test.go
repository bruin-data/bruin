package cmd

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const tokenPermissionsResponse = `{"abilities":["pipeline:list","dashboard:update"],"can_all":false,` +
	`"acting_user":{"id":3,"email":"sam@example.com","name":"Sam"},"team":{"id":1,"name":"Acme","company_prefix":"acme"},` +
	`"role":{"key":"operator","name":"Operator"},"group_roles":[{"role":"viewer","role_name":"Catalog User","group":"Finance"}],` +
	`"role_permissions":["pipeline:list","dashboard:update","pipeline:run:trigger"]}`

const permissionCatalogResponse = `{"permissions":[{"key":"pipeline:list","label":"View pipelines","hint":null},` +
	`{"key":"dashboard:update","label":"Edit dashboards","hint":"Only dashboards they own or can edit."}]}`

func runPermissions(t *testing.T, args ...string) (string, error) {
	t.Helper()
	return runCloudCLI(t, append(append([]string{"permissions"}, args...), "--api-key", "user-key")...)
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudPermissionsShowsTheTokensAbilitiesWithLabels(t *testing.T) {
	fakeDataAppAPI(t, map[string]string{
		"GET /permissions":         tokenPermissionsResponse,
		"GET /permissions/catalog": permissionCatalogResponse,
	})

	out, err := runPermissions(t)
	require.NoError(t, err)
	assert.Contains(t, out, "Team: Acme (acme)")
	assert.Contains(t, out, "Role: Operator")
	assert.Contains(t, out, "Group role: Catalog User (Finance)")
	assert.Contains(t, out, "Edit dashboards")
	assert.NotContains(t, out, "pipeline:run:trigger")

	out, err = runPermissions(t, "--output", "json")
	require.NoError(t, err)
	var perms map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &perms))
	assert.Equal(t, []any{"pipeline:list", "dashboard:update"}, perms["abilities"])
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudPermissionsStillWorksWithoutTheCatalog(t *testing.T) {
	fakeDataAppAPI(t, map[string]string{"GET /permissions": tokenPermissionsResponse})

	out, err := runPermissions(t)
	require.NoError(t, err)
	assert.Contains(t, out, "dashboard:update")
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudPermissionsSaysWhenTheTokenCanDoEverything(t *testing.T) {
	fakeDataAppAPI(t, map[string]string{"GET /permissions": `{"abilities":["*"],"can_all":true,"acting_user":null,"team":{"id":1,"name":"Acme","company_prefix":"acme"},"role":null,"group_roles":[],"role_permissions":null}`})

	out, err := runPermissions(t)
	require.NoError(t, err)
	assert.Contains(t, out, "can do everything")
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudPermissionsCatalogListsEveryPermission(t *testing.T) {
	fakeDataAppAPI(t, map[string]string{"GET /permissions/catalog": permissionCatalogResponse})

	out, err := runPermissions(t, "catalog")
	require.NoError(t, err)
	assert.Contains(t, out, "View pipelines")
	assert.Contains(t, out, "dashboard:update")

	out, err = runPermissions(t, "catalog", "--output", "json")
	require.NoError(t, err)
	var catalog []map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &catalog))
	require.Len(t, catalog, 2)
	assert.Equal(t, "Only dashboards they own or can edit.", catalog[1]["hint"])
}
