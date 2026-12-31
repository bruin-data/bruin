package mysql

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func nullKeyMergeAsset(columns ...pipeline.Column) *pipeline.Asset {
	return &pipeline.Asset{
		Name: "sales",
		Materialization: pipeline.Materialization{
			Type:     pipeline.MaterializationTypeTable,
			Strategy: pipeline.MaterializationStrategyMerge,
		},
		Columns: columns,
	}
}

func TestMergeKeyConditions(t *testing.T) {
	t.Parallel()

	yes, no := true, false
	key := func(name string, nullable *bool) pipeline.Column {
		return pipeline.Column{Name: name, PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: nullable}}
	}

	tests := []struct {
		name      string
		keys      []pipeline.Column
		predicate string
		want      string
	}{
		{
			name: "keys are nullable by default",
			keys: []pipeline.Column{key("id", nil), key("region", nil)},
			want: "target.id <=> source.id AND target.region <=> source.region",
		},
		{
			name: "explicitly nullable keys",
			keys: []pipeline.Column{key("id", &yes), key("region", &yes)},
			want: "target.id <=> source.id AND target.region <=> source.region",
		},
		{
			name: "one key is not nullable",
			keys: []pipeline.Column{key("id", &no), key("region", nil)},
			want: "target.id = source.id AND target.region <=> source.region",
		},
		{
			name: "no key is nullable",
			keys: []pipeline.Column{key("id", &no), key("region", &no)},
			want: "target.id = source.id AND target.region = source.region",
		},
		{
			name:      "incremental predicate is kept",
			keys:      []pipeline.Column{key("id", &no), key("region", nil)},
			predicate: "target.dt >= '2026-01-01' OR target.dt IS NULL",
			want:      "target.id = source.id AND target.region <=> source.region AND (target.dt >= '2026-01-01' OR target.dt IS NULL)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := nullKeyMergeAsset(append(tt.keys, pipeline.Column{Name: "amount", UpdateOnMerge: true})...)
			asset.Materialization.IncrementalPredicate = tt.predicate
			got, err := buildMergeQuery(asset, "SELECT id, region, amount FROM src")
			require.NoError(t, err)

			var update, del string
			for _, stmt := range strings.Split(got, ";\n") {
				switch {
				case strings.HasPrefix(stmt, "UPDATE "):
					update = stmt
				case strings.HasPrefix(stmt, "DELETE "):
					del = stmt
				}
			}
			assert.Contains(t, update, " ON "+tt.want+" SET source.amount = source.amount")
			assert.True(t, strings.HasSuffix(del, " ON "+tt.want), del)
		})
	}
}

type dsnConfig string

func (d dsnConfig) GetIngestrURI() string     { return "" }
func (d dsnConfig) ToDBConnectionURI() string { return string(d) }

// TestMergeMatchesNullKeys runs the generated merge four times on a real MySQL: rows with NULL keys must be matched,
// not inserted again. It needs the DSN of a scratch database with multi-statements on, for example
// BRUIN_TEST_MYSQL_DSN='root@tcp(127.0.0.1:3306)/scratch?multiStatements=true'.
func TestMergeMatchesNullKeys(t *testing.T) { //nolint:paralleltest // the subtests share one table
	dsn := os.Getenv("BRUIN_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("BRUIN_TEST_MYSQL_DSN is not set")
	}

	no := false
	id := pipeline.Column{Name: "id", PrimaryKey: true}
	idNotNull := pipeline.Column{Name: "id", PrimaryKey: true, Nullable: pipeline.DefaultTrueBool{Value: &no}}
	region := pipeline.Column{Name: "region", PrimaryKey: true}
	amount := pipeline.Column{Name: "amount", UpdateOnMerge: true}

	const nullRegion = "SELECT 1 AS id, NULL AS region, 100 AS amount UNION ALL SELECT 1, 2, 90"
	const nullKey = "SELECT CAST(NULL AS SIGNED) AS id, CAST(NULL AS SIGNED) AS region, 7 AS amount"

	tests := []struct {
		name      string
		columns   []pipeline.Column
		predicate string
		query     string
		want      [][]any
	}{
		{name: "all keys nullable", columns: []pipeline.Column{id, region, amount}, query: nullRegion, want: [][]any{{int64(2), "190"}}},
		{name: "one key not nullable", columns: []pipeline.Column{idNotNull, region, amount}, query: nullRegion, want: [][]any{{int64(2), "190"}}},
		{name: "every key is NULL", columns: []pipeline.Column{id, region, amount}, query: nullKey, want: [][]any{{int64(1), "7"}}},
		{name: "no update columns", columns: []pipeline.Column{id, region, {Name: "amount"}}, query: nullRegion, want: [][]any{{int64(2), "190"}}},
		{
			name:    "merge_sql sees the matched NULL-key row",
			columns: []pipeline.Column{id, region, {Name: "amount", MergeSQL: "target.amount + source.amount"}},
			query:   nullRegion,
			want:    [][]any{{int64(2), "760"}},
		},
		{
			name:      "incremental predicate still limits the match",
			columns:   []pipeline.Column{id, region, amount},
			predicate: "target.region IS NULL",
			query:     nullRegion,
			want:      [][]any{{int64(5), "460"}},
		},
	}

	for _, tt := range tests { //nolint:paralleltest // the subtests share one table
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			db, err := sqlx.ConnectContext(ctx, "mysql", dsn)
			require.NoError(t, err)
			defer db.Close()
			client, err := NewClient(dsnConfig(dsn))
			require.NoError(t, err)

			_, err = db.ExecContext(ctx, "DROP TABLE IF EXISTS bruin_merge_null_key_test; CREATE TABLE bruin_merge_null_key_test (id INT NULL, region INT NULL, amount INT NULL)")
			require.NoError(t, err)
			defer func() { _, _ = db.ExecContext(ctx, "DROP TABLE bruin_merge_null_key_test") }()

			asset := nullKeyMergeAsset(tt.columns...)
			asset.Name = "bruin_merge_null_key_test"
			asset.Materialization.IncrementalPredicate = tt.predicate
			for range 4 {
				merge, err := buildMergeQuery(asset, tt.query)
				require.NoError(t, err)
				require.NoError(t, client.RunQueryWithoutResult(ctx, &query.Query{Query: merge}))
			}

			got, err := client.Select(ctx, &query.Query{Query: "SELECT COUNT(*), SUM(amount) FROM bruin_merge_null_key_test"})
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
