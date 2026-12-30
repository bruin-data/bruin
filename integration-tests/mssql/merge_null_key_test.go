package mssql_test

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestMergeMatchesNullKeys runs merge assets repeatedly on rows whose key is partly or fully NULL: SQL Server must
// match them instead of inserting them again.
//
//nolint:paralleltest
func TestMergeMatchesNullKeys(t *testing.T) {
	host, port := startSQLServer(t)
	execSQL(t, openSQLServer(t, host, port, "master"), "CREATE DATABASE [Gold_WH]")
	gold := openSQLServer(t, host, port, "Gold_WH")
	execSQL(t, gold, "CREATE SCHEMA gold")
	execSQL(t, gold, "CREATE TABLE gold.bump (n int NOT NULL)")
	binary := bruinBinary(t)

	const updateAmount = "\n    update_on_merge: true"
	for _, tt := range []struct {
		name string
		// rows are the merged (id, region, amount) values; each run adds gold.bump to every amount.
		rows, idOptions, amountOptions string
		// target creates the table with its own column types. Without it, the first run creates the table.
		target string
		// want is "rows, sum" after four merges, and wantBumped after a fifth with every amount raised by 1.
		want, wantBumped string
	}{
		{
			name: "one NULL key column", rows: "(1, NULL, 100), (1, 2, 90)",
			amountOptions: updateAmount, want: "2, 190", wantBumped: "2, 192",
		},
		{
			name: "one key declared not nullable", rows: "(1, NULL, 100), (1, 2, 90)", idOptions: "\n    nullable: false",
			amountOptions: updateAmount, want: "2, 190", wantBumped: "2, 192",
		},
		{
			name: "fully NULL key", rows: "(NULL, NULL, 100), (1, NULL, 50), (NULL, 2, 30), (1, 2, 10)",
			amountOptions: updateAmount, want: "4, 190", wantBumped: "4, 194",
		},
		{
			name: "no update columns", rows: "(1, NULL, 100), (NULL, NULL, 90)",
			want: "2, 190", wantBumped: "2, 190",
		},
		{
			name: "target and source types differ", rows: "(1, NULL, 100), (1, N'eu', 90)",
			target:        "CREATE TABLE gold.reader (id bigint NULL, region varchar(20) NULL, amount int NULL)",
			amountOptions: updateAmount, want: "2, 190", wantBumped: "2, 192",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			execSQL(t, gold, "DROP TABLE IF EXISTS gold.reader")
			execSQL(t, gold, "TRUNCATE TABLE gold.bump")
			execSQL(t, gold, "INSERT INTO gold.bump VALUES (0)")
			if tt.target != "" {
				execSQL(t, gold, tt.target)
			}

			configPath, assetPath := writePipeline(t, host, port, "", "")
			asset := `/* @bruin
name: gold.reader
type: ms.sql
materialization:
  type: table
  strategy: merge
columns:
  - name: id
    primary_key: true` + tt.idOptions + `
  - name: region
    primary_key: true
  - name: amount` + tt.amountOptions + `
@bruin */

SELECT v.id, v.region, v.amount + b.n AS amount
FROM (VALUES ` + tt.rows + `) AS v(id, region, amount)
CROSS JOIN gold.bump AS b
`
			require.NoError(t, os.WriteFile(assetPath, []byte(asset), 0o600))

			const result = "SELECT CONCAT(COUNT(*), ', ', SUM(amount)) FROM gold.reader"
			for range 4 {
				runMerge(t, binary, configPath, assetPath)
			}
			require.Equal(t, tt.want, queryString(t, gold, result))

			execSQL(t, gold, "UPDATE gold.bump SET n = 1")
			runMerge(t, binary, configPath, assetPath)
			require.Equal(t, tt.wantBumped, queryString(t, gold, result))
		})
	}
}

// runMerge runs the asset without --full-refresh, which would replace the table instead of merging into it.
func runMerge(t *testing.T, binary, configPath, assetPath string) {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), binary, "run", "--config-file", configPath, "--env", "dev", "--workers", "1", "--no-log-file", "--no-color", assetPath)
	cmd.Env = append(os.Environ(), "DISABLE_TELEMETRY=true", "INGESTR_DISABLE_TELEMETRY=true")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "Bruin run failed:\n%s", output)
}
