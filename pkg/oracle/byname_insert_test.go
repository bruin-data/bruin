package oracle

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildersInsertByName(t *testing.T) {
	t.Parallel()
	asset := func(strategy pipeline.MaterializationStrategy, enabled bool) *pipeline.Asset {
		return &pipeline.Asset{
			Name: "ds.t",
			Type: pipeline.AssetTypeOracleQuery,
			Materialization: pipeline.Materialization{
				Type: pipeline.MaterializationTypeTable, Strategy: strategy, IncrementalKey: "id",
				TimeGranularity: pipeline.MaterializationTimeGranularityDate,
			},
			SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &enabled},
		}
	}
	const source = `SELECT 'b' AS city, 2 AS id, 3 AS "MyId" FROM dual`
	// the names arrive in their stored form: unquoted ones in upper case, quoted ones as written
	names := []string{"CITY", "ID", "MyId"}
	// the query names its columns in order: inserted as it is, so a sequence's NEXTVAL stays allowed
	const byName = `INSERT INTO ds.t ("CITY", "ID", "MyId")` + "\n" + source
	// a * is selected by name from a subquery; Oracle rejects AS before a table alias
	const star = `SELECT * FROM raw.src`
	const byNameStar = `INSERT INTO ds.t ("CITY", "ID", "MyId") SELECT "CITY", "ID", "MyId" FROM (` + "\n" + star + "\n) q"
	strategies := []pipeline.MaterializationStrategy{
		pipeline.MaterializationStrategyAppend,
		pipeline.MaterializationStrategyTruncateInsert,
		pipeline.MaterializationStrategyTimeInterval,
		pipeline.MaterializationStrategyDeleteInsert,
	}
	m := NewMaterializer(false)
	for _, strategy := range strategies {
		t.Run(string(strategy), func(t *testing.T) {
			t.Parallel()
			positional, err := m.Render(asset(strategy, true), source)
			require.NoError(t, err)
			assert.Contains(t, positional, "INSERT INTO ds.t "+source, "no names: positional")

			off, err := m.Render(asset(strategy, false).WithInsertColumns(names), source)
			require.NoError(t, err)
			assert.Contains(t, off, "INSERT INTO ds.t "+source, "setting off: positional even with names")

			got, err := m.Render(asset(strategy, true).WithInsertColumns(names), source)
			require.NoError(t, err)
			assert.Contains(t, got, byName)

			got, err = m.Render(asset(strategy, true).WithInsertColumns(names), star)
			require.NoError(t, err)
			assert.Contains(t, got, byNameStar)
			assert.NotContains(t, got, ") AS q")
		})
	}
}

func TestInsertByNameKeepsSequenceOutsideSubquery(t *testing.T) {
	t.Parallel()
	enabled := true
	a := (&pipeline.Asset{
		Name:            "ds.t",
		Type:            pipeline.AssetTypeOracleQuery,
		Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		SchemaEvolution: &pipeline.SchemaEvolution{Enabled: &enabled},
	}).WithInsertColumns([]string{"ID", "CITY"})
	got, err := NewMaterializer(false).Render(a, "SELECT my_seq.NEXTVAL AS id, city FROM raw.cities")
	require.NoError(t, err)
	assert.Equal(t, "INSERT INTO ds.t (\"ID\", \"CITY\")\nSELECT my_seq.NEXTVAL AS id, city FROM raw.cities\n", got)
}
