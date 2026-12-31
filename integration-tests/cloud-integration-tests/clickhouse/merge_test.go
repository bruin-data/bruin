package clickhouse_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/bruin-data/bruin/pkg/clickhouse"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/stretchr/testify/require"
)

// TestMergeUpsertsByPrimaryKey exercises the clickhouse.sql `merge`
// materialization strategy end to end: existing rows are replaced by primary
// key, new rows are inserted, and untouched rows remain. The rerun asserts
// idempotency, which requires the materializer to disable ClickHouse block
// deduplication for the insert (see issue #2396).
func TestMergeUpsertsByPrimaryKey(t *testing.T) {
	host, port := startClickHouse(t)
	configPath := writeClickHouseConfig(t, host, port)
	binary := bruinBinary(t)

	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_target (row_id String, amount Int32) ENGINE = MergeTree ORDER BY row_id",
	)
	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_seed (row_id String, amount Int32) ENGINE = MergeTree ORDER BY row_id",
	)
	runBruinQuery(t, binary, configPath,
		"INSERT INTO merge_target (row_id, amount) VALUES ('row_1', 10), ('row_2', 20), ('row_3', 30)",
	)
	runBruinQuery(t, binary, configPath,
		"INSERT INTO merge_seed (row_id, amount) VALUES ('row_2', 200), ('row_4', 400)",
	)

	assetPath := writeMergePipeline(t, "clickhouse-merge-test", `/* @bruin
name: merge_target
type: clickhouse.sql
materialization:
  type: table
  strategy: merge
columns:
  - name: row_id
    type: String
    primary_key: true
  - name: amount
    type: Int32
@bruin */

SELECT row_id, amount
FROM merge_seed
`)

	for range 2 {
		runBruin(t, binary, configPath, "run", assetPath)
	}

	client := newClient(t, host, port)
	rows, err := client.Select(t.Context(), &query.Query{
		Query: "SELECT row_id, amount FROM merge_target ORDER BY row_id",
	})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{
		{"row_1", int32(10)},
		{"row_2", int32(200)},
		{"row_3", int32(30)},
		{"row_4", int32(400)},
	}, rows)

	require.NoError(t, client.RunQueryWithoutResult(t.Context(), &query.Query{Query: "SYSTEM FLUSH LOGS"}))
	rows, err = client.Select(t.Context(), &query.Query{
		Query: `SELECT count()
FROM system.query_log
WHERE type = 'QueryFinish'
  AND position(query, 'INSERT INTO merge_target SETTINGS insert_deduplicate = 0') > 0`,
	})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{uint64(2)}}, rows)

	// The temp staging table must be dropped after each run.
	rows, err = client.Select(t.Context(), &query.Query{
		Query: "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '%__bruin_tmp%'",
	})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{uint64(0)}}, rows)
}

// TestMergeCompositePrimaryKey verifies that merge matches rows on the full
// primary key tuple: a row sharing one key column but not the other is left
// untouched.
func TestMergeCompositePrimaryKey(t *testing.T) {
	host, port := startClickHouse(t)
	configPath := writeClickHouseConfig(t, host, port)
	binary := bruinBinary(t)

	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_composite_target (row_id String, event_date Date, amount Int32) ENGINE = MergeTree ORDER BY (row_id, event_date)",
	)
	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_composite_seed (row_id String, event_date Date, amount Int32) ENGINE = MergeTree ORDER BY (row_id, event_date)",
	)
	runBruinQuery(t, binary, configPath,
		`INSERT INTO merge_composite_target (row_id, event_date, amount) VALUES
			('row_1', toDate('2026-07-16'), 10),
			('row_2', toDate('2026-07-16'), 20),
			('row_2', toDate('2026-07-17'), 21),
			('row_3', toDate('2026-07-16'), 30)`,
	)
	runBruinQuery(t, binary, configPath,
		`INSERT INTO merge_composite_seed (row_id, event_date, amount) VALUES
			('row_2', toDate('2026-07-16'), 200),
			('row_4', toDate('2026-07-16'), 400)`,
	)

	assetPath := writeMergePipeline(t, "clickhouse-merge-composite-test", `/* @bruin
name: merge_composite_target
type: clickhouse.sql
materialization:
  type: table
  strategy: merge
columns:
  - name: row_id
    type: String
    primary_key: true
  - name: event_date
    type: Date
    primary_key: true
  - name: amount
    type: Int32
@bruin */

SELECT row_id, event_date, amount
FROM merge_composite_seed
`)

	for range 2 {
		runBruin(t, binary, configPath, "run", assetPath)
	}

	client := newClient(t, host, port)
	rows, err := client.Select(t.Context(), &query.Query{
		Query: "SELECT row_id, toString(event_date), amount FROM merge_composite_target ORDER BY row_id, event_date",
	})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{
		{"row_1", "2026-07-16", int32(10)},
		{"row_2", "2026-07-16", int32(200)},
		{"row_2", "2026-07-17", int32(21)},
		{"row_3", "2026-07-16", int32(30)},
		{"row_4", "2026-07-16", int32(400)},
	}, rows)
}

// TestMergeMatchesNullKeys verifies that rows with NULL in a primary key column
// are replaced on every run instead of failing the run or being inserted again.
func TestMergeMatchesNullKeys(t *testing.T) {
	host, port := startClickHouse(t)
	configPath := writeClickHouseConfig(t, host, port)
	binary := bruinBinary(t)
	client := newClient(t, host, port)

	const (
		nullableKeys = "id Nullable(Int64), region Nullable(Int64), amount Int64"
		notNullID    = "id Int64, region Nullable(Int64), amount Int64"
		notNullKeys  = "id Int64, region Int64, amount Int64"
	)
	tests := []struct {
		name          string
		targetColumns string
		seedColumns   string
		idOptions     string
		targetRows    string
		seedRows      string
		want          [][]interface{}
	}{
		{
			name:          "composite",
			targetColumns: nullableKeys,
			seedColumns:   nullableKeys,
			seedRows:      "(1, NULL, 100), (1, 2, 90)",
			want:          [][]interface{}{{"1", "2", int64(90)}, {"1", "NULL", int64(100)}},
		},
		{
			name:          "not_null_id",
			targetColumns: notNullID,
			seedColumns:   notNullID,
			idOptions:     "\n    nullable: false",
			seedRows:      "(1, NULL, 100), (1, 2, 90)",
			want:          [][]interface{}{{"1", "2", int64(90)}, {"1", "NULL", int64(100)}},
		},
		{
			// Only the fully NULL key is replaced, not 0 or a partly NULL key.
			name:          "fully_null",
			targetColumns: nullableKeys,
			seedColumns:   nullableKeys,
			targetRows:    "(NULL, NULL, 1), (0, 0, 2), (0, NULL, 3), (NULL, 0, 4)",
			seedRows:      "(NULL, NULL, 50)",
			want: [][]interface{}{
				{"0", "0", int64(2)},
				{"0", "NULL", int64(3)},
				{"NULL", "0", int64(4)},
				{"NULL", "NULL", int64(50)},
			},
		},
		{
			// The staged keys are not Nullable, so ClickHouse cannot convert the
			// target's NULLs to their type.
			name:          "nulls_only_in_target",
			targetColumns: nullableKeys,
			seedColumns:   notNullKeys,
			targetRows:    "(NULL, NULL, 1), (1, NULL, 2), (NULL, 2, 3), (1, 2, 4)",
			seedRows:      "(1, 2, 90)",
			want: [][]interface{}{
				{"1", "2", int64(90)},
				{"1", "NULL", int64(2)},
				{"NULL", "2", int64(3)},
				{"NULL", "NULL", int64(1)},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := "merge_null_" + tt.name
			seed := target + "_seed"
			const engine = ") ENGINE = MergeTree ORDER BY (id, region) SETTINGS allow_nullable_key = 1"
			runBruinQuery(t, binary, configPath, "CREATE TABLE "+target+" ("+tt.targetColumns+engine)
			runBruinQuery(t, binary, configPath, "CREATE TABLE "+seed+" ("+tt.seedColumns+engine)
			if tt.targetRows != "" {
				runBruinQuery(t, binary, configPath, "INSERT INTO "+target+" VALUES "+tt.targetRows)
			}
			runBruinQuery(t, binary, configPath, "INSERT INTO "+seed+" VALUES "+tt.seedRows)

			assetPath := writeMergePipeline(t, "clickhouse-merge-null-"+tt.name, nullKeyMergeAsset(target, seed, tt.idOptions))

			for range 4 {
				runBruin(t, binary, configPath, "run", assetPath)
			}

			require.Equal(t, tt.want, selectNullKeyRows(t, client, target))
		})
	}

	requireNoMergeStagingTables(t, client)
}

// TestMergeRejectsNullKeysItCannotStore verifies that a NULL key fails the merge
// before anything is deleted when the target cannot hold it. ClickHouse would
// store 0 instead, and the row would be inserted again on every run. NULLs in
// other columns still become the column's default.
func TestMergeRejectsNullKeysItCannotStore(t *testing.T) {
	host, port := startClickHouse(t)
	configPath := writeClickHouseConfig(t, host, port)
	binary := bruinBinary(t)
	client := newClient(t, host, port)

	tests := []struct {
		name       string
		targetKeys string
		idOptions  string
		targetRows string
		seedRows   string
		wantError  string
		want       [][]interface{}
	}{
		{
			name:       "null_key",
			targetKeys: "id Int64, region Nullable(Int64)",
			targetRows: "(0, 1, 10), (1, 1, 20)",
			seedRows:   "(NULL, 1, 100), (1, 1, 200)",
			wantError:  "merge key id is NULL in the query result, but the column is not Nullable in merge_reject_null_key",
			want:       [][]interface{}{{"0", "1", int64(10)}, {"1", "1", int64(20)}},
		},
		{
			name:       "null_key_empty_target",
			targetKeys: "id Int64, region Nullable(Int64)",
			seedRows:   "(NULL, 1, 100)",
			wantError:  "merge key id is NULL in the query result",
			want:       [][]interface{}{},
		},
		{
			name:       "null_in_key_declared_not_null",
			targetKeys: "id Nullable(Int64), region Nullable(Int64)",
			idOptions:  "\n    nullable: false",
			targetRows: "(1, 1, 20)",
			seedRows:   "(NULL, 1, 100), (1, 1, 200)",
			wantError:  "merge key id is NULL in the query result, but it is declared nullable: false",
			want:       [][]interface{}{{"1", "1", int64(20)}},
		},
		{
			name:       "null_in_other_column",
			targetKeys: "id Int64, region Int64",
			targetRows: "(1, 1, 20)",
			seedRows:   "(1, 1, NULL), (2, 1, 5)",
			want:       [][]interface{}{{"1", "1", int64(0)}, {"2", "1", int64(5)}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := "merge_reject_" + tt.name
			seed := target + "_seed"
			const engine = ") ENGINE = MergeTree ORDER BY (id, region) SETTINGS allow_nullable_key = 1"
			runBruinQuery(t, binary, configPath, "CREATE TABLE "+target+" ("+tt.targetKeys+", amount Int64"+engine)
			runBruinQuery(t, binary, configPath, "CREATE TABLE "+seed+" (id Nullable(Int64), region Nullable(Int64), amount Nullable(Int64)"+engine)
			if tt.targetRows != "" {
				runBruinQuery(t, binary, configPath, "INSERT INTO "+target+" VALUES "+tt.targetRows)
			}
			runBruinQuery(t, binary, configPath, "INSERT INTO "+seed+" VALUES "+tt.seedRows)

			assetPath := writeMergePipeline(t, "clickhouse-merge-reject-"+tt.name, nullKeyMergeAsset(target, seed, tt.idOptions))
			for range 2 {
				if tt.wantError == "" {
					runBruin(t, binary, configPath, "run", assetPath)
					continue
				}
				require.Contains(t, runBruinExpectFailure(t, binary, configPath, "run", assetPath), tt.wantError)
			}

			require.Equal(t, tt.want, selectNullKeyRows(t, client, target))
			requireNoMergeStagingTables(t, client)
		})
	}
}

func nullKeyMergeAsset(target, seed, idOptions string) string {
	return fmt.Sprintf(`/* @bruin
name: %s
type: clickhouse.sql
materialization:
  type: table
  strategy: merge
columns:
  - name: id
    type: Int64
    primary_key: true%s
  - name: region
    type: Int64
    primary_key: true
  - name: amount
    type: Int64
@bruin */

SELECT id, region, amount
FROM %s
`, target, idOptions, seed)
}

func selectNullKeyRows(t *testing.T, client *clickhouse.Client, table string) [][]interface{} {
	t.Helper()

	rows, err := client.Select(t.Context(), &query.Query{
		Query: "SELECT ifNull(toString(id), 'NULL') AS i, ifNull(toString(region), 'NULL') AS r, amount FROM " + table + " ORDER BY i, r",
	})
	require.NoError(t, err)
	return rows
}

// TestMergeFullRefreshReplacesTable verifies that a full refresh of a merge
// asset falls back to create+replace, so the table ends up holding exactly the
// asset query result regardless of its previous contents.
func TestMergeFullRefreshReplacesTable(t *testing.T) {
	host, port := startClickHouse(t)
	configPath := writeClickHouseConfig(t, host, port)
	binary := bruinBinary(t)

	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_fr_target (row_id String, amount Int32) ENGINE = MergeTree ORDER BY row_id",
	)
	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_fr_seed (row_id String, amount Int32) ENGINE = MergeTree ORDER BY row_id",
	)
	runBruinQuery(t, binary, configPath,
		"INSERT INTO merge_fr_target (row_id, amount) VALUES ('stale_row', 999)",
	)
	runBruinQuery(t, binary, configPath,
		"INSERT INTO merge_fr_seed (row_id, amount) VALUES ('row_2', 200), ('row_4', 400)",
	)

	assetPath := writeMergePipeline(t, "clickhouse-merge-full-refresh-test", `/* @bruin
name: merge_fr_target
type: clickhouse.sql
materialization:
  type: table
  strategy: merge
columns:
  - name: row_id
    type: String
    primary_key: true
  - name: amount
    type: Int32
@bruin */

SELECT row_id, amount
FROM merge_fr_seed
`)

	runBruin(t, binary, configPath, "run", "--full-refresh", assetPath)

	client := newClient(t, host, port)
	rows, err := client.Select(t.Context(), &query.Query{
		Query: "SELECT row_id, amount FROM merge_fr_target ORDER BY row_id",
	})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{
		{"row_2", int32(200)},
		{"row_4", int32(400)},
	}, rows)
}

// TestMergeInsertFailurePreservesTargetAndCleansUpStaging protects the
// failure path of merge materialization. A staged query whose shape does not
// match the target must fail before matching target rows are deleted, and the
// staging table must be removed even though the run failed.
func TestMergeInsertFailurePreservesTargetAndCleansUpStaging(t *testing.T) {
	host, port := startClickHouse(t)
	configPath := writeClickHouseConfig(t, host, port)
	binary := bruinBinary(t)

	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_failure_target (row_id String, amount Int32) ENGINE = MergeTree ORDER BY row_id",
	)
	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_failure_seed (row_id String, amount Int32, unexpected String) ENGINE = MergeTree ORDER BY row_id",
	)
	runBruinQuery(t, binary, configPath,
		"INSERT INTO merge_failure_target VALUES ('row_1', 10), ('row_2', 20)",
	)
	runBruinQuery(t, binary, configPath,
		"INSERT INTO merge_failure_seed VALUES ('row_1', 100, 'extra')",
	)

	assetPath := writeMergePipeline(t, "clickhouse-merge-failure-test", `/* @bruin
name: merge_failure_target
type: clickhouse.sql
materialization:
  type: table
  strategy: merge
columns:
  - name: row_id
    type: String
    primary_key: true
  - name: amount
    type: Int32
@bruin */

SELECT row_id, amount, unexpected
FROM merge_failure_seed
`)

	output := runBruinExpectFailure(t, binary, configPath, "run", assetPath)
	require.Contains(t, output, "Number of columns doesn't match")

	client := newClient(t, host, port)
	rows, err := client.Select(t.Context(), &query.Query{
		Query: "SELECT row_id, amount FROM merge_failure_target ORDER BY row_id",
	})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{
		{"row_1", int32(10)},
		{"row_2", int32(20)},
	}, rows)

	requireNoMergeStagingTables(t, client)
}

// TestMergeDeleteFailureCleansUpStaging verifies that a failure after staging
// creation still removes the per-run staging table. ClickHouse DELETE does not
// expose the target alias used by other merge implementations, so a qualified
// incremental predicate deliberately exercises this path.
func TestMergeDeleteFailureCleansUpStaging(t *testing.T) {
	host, port := startClickHouse(t)
	configPath := writeClickHouseConfig(t, host, port)
	binary := bruinBinary(t)

	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_predicate_target (row_id String, event_date Date, amount Int32) ENGINE = MergeTree ORDER BY row_id",
	)
	runBruinQuery(t, binary, configPath,
		"CREATE TABLE merge_predicate_seed (row_id String, event_date Date, amount Int32) ENGINE = MergeTree ORDER BY row_id",
	)
	runBruinQuery(t, binary, configPath,
		"INSERT INTO merge_predicate_target VALUES ('row_1', toDate('2026-07-20'), 10)",
	)
	runBruinQuery(t, binary, configPath,
		"INSERT INTO merge_predicate_seed VALUES ('row_1', toDate('2026-07-20'), 100)",
	)

	assetPath := writeMergePipeline(t, "clickhouse-merge-predicate-failure-test", `/* @bruin
name: merge_predicate_target
type: clickhouse.sql
materialization:
  type: table
  strategy: merge
  incremental_predicate: target.event_date >= toDate('2026-07-01')
columns:
  - name: row_id
    type: String
    primary_key: true
  - name: event_date
    type: Date
  - name: amount
    type: Int32
@bruin */

SELECT row_id, event_date, amount
FROM merge_predicate_seed
`)

	output := runBruinExpectFailure(t, binary, configPath, "run", assetPath)
	require.Contains(t, output, "target.event_date")

	client := newClient(t, host, port)
	requireNoMergeStagingTables(t, client)
}

func requireNoMergeStagingTables(t *testing.T, client *clickhouse.Client) {
	t.Helper()

	rows, err := client.Select(t.Context(), &query.Query{
		Query: "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '__bruin_tmp_%'",
	})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{uint64(0)}}, rows)
}

func runBruinExpectFailure(t *testing.T, binary, configPath string, args ...string) string {
	t.Helper()

	commandArgs := []string{args[0], "--config-file", configPath}
	commandArgs = append(commandArgs, args[1:]...)
	cmd := exec.CommandContext(t.Context(), binary, commandArgs...)
	cmd.Env = append(os.Environ(), "DISABLE_TELEMETRY=true", "INGESTR_DISABLE_TELEMETRY=true")
	output, err := cmd.CombinedOutput()
	require.Error(t, err, "bruin %s unexpectedly succeeded:\n%s", commandArgs[0], output)
	return string(output)
}

func newClient(t *testing.T, host string, port int) *clickhouse.Client {
	t.Helper()

	client, err := clickhouse.NewClient(&clickhouse.Config{
		Username: clickHouseUser,
		Password: clickHousePassword,
		Host:     host,
		Port:     port,
		Database: clickHouseDatabase,
	})
	require.NoError(t, err)
	return client
}

func writeMergePipeline(t *testing.T, pipelineName, assetSQL string) string {
	t.Helper()

	pipelineDir, err := os.MkdirTemp(".", "merge-pipeline-")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, os.RemoveAll(pipelineDir))
	})
	pipelineDir, err = filepath.Abs(pipelineDir)
	require.NoError(t, err)
	assetsDir := filepath.Join(pipelineDir, "assets")
	require.NoError(t, os.MkdirAll(assetsDir, 0o755))

	pipelineYAML := fmt.Sprintf(`name: %s
default_connections:
  clickhouse: clickhouse-default
`, pipelineName)
	require.NoError(t, os.WriteFile(filepath.Join(pipelineDir, "pipeline.yml"), []byte(pipelineYAML), 0o600))

	assetPath := filepath.Join(assetsDir, "merge_asset.sql")
	require.NoError(t, os.WriteFile(assetPath, []byte(assetSQL), 0o600))
	return assetPath
}
