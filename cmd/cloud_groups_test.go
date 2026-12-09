package cmd

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const teamGroupResponse = `{"group":{"id":4,"name":"Finance","role":"operator","role_name":"Operator","members":[{"id":7,"name":"Alex","email":"alex@example.com"}]}}`

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsGroupsListPrintsRolesAndMembers(t *testing.T) {
	fakeDataAppAPI(t, map[string]string{"GET /team/groups": `{"groups":[{"id":4,"name":"Finance","role":"operator","role_name":"Operator","members":[{"id":7,"name":"Alex","email":"alex@example.com"}]},{"id":5,"name":"Readers","role":null,"role_name":null,"members":[]}]}`})

	out, err := runTeams(t, "groups", "list")
	require.NoError(t, err)
	assert.Contains(t, out, "Finance")
	assert.Contains(t, out, "Operator")
	assert.Contains(t, out, "alex@example.com")
	assert.Contains(t, out, "Readers")
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsGroupsCreateSendsNameMembersAndRole(t *testing.T) {
	seen := fakeDataAppAPI(t, map[string]string{"POST /team/groups": "201|" + teamGroupResponse})

	out, err := runTeams(t, "groups", "create", "--name", "Finance", "--member", "alex@example.com", "--role", "operator", "--output", "json")
	require.NoError(t, err)
	require.Len(t, *seen, 1)
	assert.Equal(t, map[string]any{"name": "Finance", "members": []any{"alex@example.com"}, "role": "operator"}, (*seen)[0].Body)

	var group map[string]any
	require.NoError(t, json.Unmarshal([]byte(out), &group))
	assert.Equal(t, "Operator", group["role_name"])
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsGroupsCreateWithoutMembersSendsAnEmptyList(t *testing.T) {
	seen := fakeDataAppAPI(t, map[string]string{"POST /team/groups": "201|" + teamGroupResponse})

	_, err := runTeams(t, "groups", "create", "--name", "Finance")
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"name": "Finance", "members": []any{}}, (*seen)[0].Body)
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsGroupsUpdateSendsOnlyWhatChanges(t *testing.T) {
	seen := fakeDataAppAPI(t, map[string]string{"PUT /team/groups/4": teamGroupResponse})

	_, err := runTeams(t, "groups", "update", "--group-id", "4", "--no-role")
	require.NoError(t, err)
	_, err = runTeams(t, "groups", "update", "--group-id", "4", "--clear-members", "--name", "Finance team")
	require.NoError(t, err)

	_, err = runTeams(t, "groups", "update", "--group-id", "4", "--member", "alex@example.com", "--role", "ai-admin")
	require.NoError(t, err)

	require.Len(t, *seen, 3)
	assert.Equal(t, map[string]any{"role": nil}, (*seen)[0].Body)
	assert.Equal(t, map[string]any{"name": "Finance team", "members": []any{}}, (*seen)[1].Body)
	assert.Equal(t, map[string]any{"members": []any{"alex@example.com"}, "role": "ai-admin"}, (*seen)[2].Body)
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsGroupsUpdateRefusesConflictingOrMissingFlags(t *testing.T) {
	seen := fakeDataAppAPI(t, map[string]string{"PUT /team/groups/4": teamGroupResponse})

	for _, args := range [][]string{
		{"--role", "operator", "--no-role"},
		{"--member", "alex@example.com", "--clear-members"},
		{"--role", ""},
		{"--name", ""},
		{},
	} {
		_, err := runTeams(t, append([]string{"groups", "update", "--group-id", "4"}, args...)...)
		require.Error(t, err)
	}
	assert.Empty(t, *seen)
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsGroupsDeleteAndRefusals(t *testing.T) {
	seen := fakeDataAppAPI(t, map[string]string{
		"DELETE /team/groups/4": `{"deleted":true}`,
		"POST /team/groups":     `422|{"message":"Groups can't have this role.","errors":{"role":["Groups can't have this role."]}}`,
	})

	_, err := runTeams(t, "groups", "delete", "--group-id", "4")
	require.NoError(t, err)
	_, err = runTeams(t, "groups", "create", "--name", "Admins", "--role", "admin")
	require.Error(t, err)
	assert.Equal(t, "DELETE", (*seen)[0].Method)
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsMembersShowsRolesFromGroups(t *testing.T) {
	fakeDataAppAPI(t, map[string]string{"GET /team/members": `{"members":[{"id":7,"name":"Alex","email":"alex@example.com","role":"viewer","role_name":"Catalog User","owner":false,"bruin_employee":false,"expires_at":null,` +
		`"group_roles":[{"role":"operator","role_name":"Operator","group":"Finance"}]}]}`})

	out, err := runTeams(t, "members")
	require.NoError(t, err)
	assert.Contains(t, out, "Operator (Finance)")
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsGroupsUpdateAddsAndRemovesSingleMembers(t *testing.T) {
	seen := fakeDataAppAPI(t, map[string]string{"PUT /team/groups/4": teamGroupResponse})

	_, err := runTeams(t, "groups", "update", "--group-id", "4", "--add-member", "sam@example.com", "--remove-member", "alex@example.com")
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"add_members": []any{"sam@example.com"}, "remove_members": []any{"alex@example.com"}}, (*seen)[0].Body)

	_, err = runTeams(t, "groups", "update", "--group-id", "4", "--member", "alex@example.com", "--add-member", "sam@example.com")
	require.Error(t, err)
	assert.Len(t, *seen, 1)
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsMembersAddSendsTheFormInput(t *testing.T) {
	seen := fakeDataAppAPI(t, map[string]string{"POST /team/members": `{"added":["sam@example.com"],"failed":[]}`})

	out, err := runTeams(t, "members", "add", "--email", "sam@example.com", "--role", "viewer", "--group-id", "4", "--group-id", "5", "--expires-in-days", "30")
	require.NoError(t, err)
	assert.Contains(t, out, "sam@example.com")
	assert.Equal(t, map[string]any{"emails": []any{"sam@example.com"}, "role": "viewer", "groups": []any{float64(4), float64(5)}, "expires_in_days": float64(30)}, (*seen)[0].Body)
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsMembersAddFailsWhenSomeoneIsLeftOut(t *testing.T) {
	fakeDataAppAPI(t, map[string]string{"POST /team/members": `{"added":["sam@example.com"],"failed":[{"email":"kim@example.com","message":"This user already belongs to the team."}]}`})

	out, err := runTeams(t, "members", "add", "--email", "sam@example.com", "--email", "kim@example.com", "--role", "viewer")
	require.Error(t, err)
	assert.Contains(t, out, "kim@example.com")
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsMembersRefusesFlagsBeforeAddAndUnknownCommands(t *testing.T) {
	seen := fakeDataAppAPI(t, map[string]string{"POST /team/members": `{"added":["sam@example.com"],"failed":[]}`, "GET /team/members": `{"members":[]}`})

	_, err := runTeams(t, "members", "--team", "acme", "add", "--email", "sam@example.com", "--role", "viewer")
	require.Error(t, err)
	_, err = runTeams(t, "members", "ad")
	require.Error(t, err)
	assert.Empty(t, *seen)
}

//nolint:paralleltest // CLI runs share process-wide stdout and environment.
func TestCloudTeamsMembersAddWorksWithTheTeamAndKeyFromTheEnvironment(t *testing.T) {
	seen := fakeDataAppAPI(t, map[string]string{"POST /team/members": `{"added":["sam@example.com"],"failed":[]}`})
	t.Setenv("BRUIN_CLOUD_TEAM", "acme")
	t.Setenv("BRUIN_CLOUD_API_KEY", "user-key")

	_, err := runCloudCLI(t, "teams", "members", "add", "--email", "sam@example.com", "--role", "viewer")
	require.NoError(t, err)
	require.Len(t, *seen, 1)
}
