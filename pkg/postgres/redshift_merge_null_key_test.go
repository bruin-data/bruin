package postgres

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedshiftMergeMatchesNullKeys(t *testing.T) {
	t.Parallel()

	no := false
	notNull := pipeline.DefaultTrueBool{Value: &no}
	enabled := true
	value := pipeline.Column{Name: "v", Type: "INTEGER", UpdateOnMerge: true}

	tests := []struct {
		name          string
		columns       []pipeline.Column
		insertColumns []string
		want          string
	}{
		{
			name: "all keys nullable",
			columns: []pipeline.Column{
				{Name: "id", Type: "INTEGER", PrimaryKey: true},
				{Name: "region", Type: "VARCHAR(10)", PrimaryKey: true},
				value,
			},
			want: `BEGIN TRANSACTION;
CREATE TEMP TABLE __bruin_tmp_abcefghi AS
SELECT id, region, v FROM src
;
MERGE INTO "my"."asset"
USING (SELECT * FROM __bruin_tmp_abcefghi WHERE "id" IS NOT NULL AND "region" IS NOT NULL) source ON "my"."asset"."id" = source."id" AND "my"."asset"."region" = source."region"
WHEN MATCHED THEN UPDATE SET "v" = source."v"
WHEN NOT MATCHED THEN INSERT("id", "region", "v") VALUES(source."id", source."region", source."v");
CREATE TEMP TABLE __bruin_tmp_nulls_abcefghi AS
SELECT source.*, typed."id" AS "__bruin_key_1", typed."region" AS "__bruin_key_2"
FROM __bruin_tmp_abcefghi source CROSS JOIN (SELECT "id", "region" FROM "my"."asset" WHERE 1 = 0) typed;
INSERT INTO __bruin_tmp_nulls_abcefghi SELECT *, "id", "region" FROM __bruin_tmp_abcefghi WHERE "id" IS NULL OR "region" IS NULL;
SET LOCAL error_on_nondeterministic_update TO true;
UPDATE "my"."asset" SET "v" = source."v"
FROM __bruin_tmp_nulls_abcefghi source
WHERE ("my"."asset"."id" IS NULL OR "my"."asset"."region" IS NULL) AND COALESCE(FNV_HASH("my"."asset"."id"), 0) = COALESCE(FNV_HASH(source."__bruin_key_1"), 0) AND ("my"."asset"."id" = source."__bruin_key_1" OR ("my"."asset"."id" IS NULL AND source."__bruin_key_1" IS NULL)) AND COALESCE(FNV_HASH(RTRIM("my"."asset"."region")), 0) = COALESCE(FNV_HASH(RTRIM(source."__bruin_key_2")), 0) AND ("my"."asset"."region" = source."__bruin_key_2" OR ("my"."asset"."region" IS NULL AND source."__bruin_key_2" IS NULL));
INSERT INTO "my"."asset" ("id", "region", "v")
SELECT source."id", source."region", source."v"
FROM __bruin_tmp_nulls_abcefghi source
LEFT JOIN (SELECT "id", "region", 1 AS "__bruin_matched" FROM "my"."asset" WHERE "id" IS NULL OR "region" IS NULL) existing ON COALESCE(FNV_HASH(existing."id"), 0) = COALESCE(FNV_HASH(source."__bruin_key_1"), 0) AND (existing."id" = source."__bruin_key_1" OR (existing."id" IS NULL AND source."__bruin_key_1" IS NULL)) AND COALESCE(FNV_HASH(RTRIM(existing."region")), 0) = COALESCE(FNV_HASH(RTRIM(source."__bruin_key_2")), 0) AND (existing."region" = source."__bruin_key_2" OR (existing."region" IS NULL AND source."__bruin_key_2" IS NULL))
WHERE existing."__bruin_matched" IS NULL;
DROP TABLE IF EXISTS __bruin_tmp_nulls_abcefghi;
DROP TABLE IF EXISTS __bruin_tmp_abcefghi;
COMMIT;`,
		},
		{
			name: "one key declared nullable: false, custom merge expression",
			columns: []pipeline.Column{
				{Name: "id", Type: "INTEGER", PrimaryKey: true, Nullable: notNull},
				{Name: "region", Type: "INTEGER", PrimaryKey: true},
				{Name: "v", Type: "INTEGER", MergeSQL: `"my"."asset"."v" + source.delta`},
			},
			want: `BEGIN TRANSACTION;
CREATE TEMP TABLE __bruin_tmp_abcefghi AS
SELECT id, region, v FROM src
;
MERGE INTO "my"."asset"
USING (SELECT * FROM __bruin_tmp_abcefghi WHERE "region" IS NOT NULL) source ON "my"."asset"."id" = source."id" AND "my"."asset"."region" = source."region"
WHEN MATCHED THEN UPDATE SET "v" = "my"."asset"."v" + source.delta
WHEN NOT MATCHED THEN INSERT("id", "region", "v") VALUES(source."id", source."region", source."v");
CREATE TEMP TABLE __bruin_tmp_nulls_abcefghi AS
SELECT source.*, typed."region" AS "__bruin_key_1"
FROM __bruin_tmp_abcefghi source CROSS JOIN (SELECT "region" FROM "my"."asset" WHERE 1 = 0) typed;
INSERT INTO __bruin_tmp_nulls_abcefghi SELECT *, "region" FROM __bruin_tmp_abcefghi WHERE "region" IS NULL;
SET LOCAL error_on_nondeterministic_update TO true;
UPDATE "my"."asset" SET "v" = "my"."asset"."v" + source.delta
FROM __bruin_tmp_nulls_abcefghi source
WHERE ("my"."asset"."region" IS NULL) AND "my"."asset"."id" = source."id" AND COALESCE(FNV_HASH("my"."asset"."region"), 0) = COALESCE(FNV_HASH(source."__bruin_key_1"), 0) AND ("my"."asset"."region" = source."__bruin_key_1" OR ("my"."asset"."region" IS NULL AND source."__bruin_key_1" IS NULL));
INSERT INTO "my"."asset" ("id", "region", "v")
SELECT source."id", source."region", source."v"
FROM __bruin_tmp_nulls_abcefghi source
LEFT JOIN (SELECT "id", "region", 1 AS "__bruin_matched" FROM "my"."asset" WHERE "region" IS NULL) existing ON existing."id" = source."id" AND COALESCE(FNV_HASH(existing."region"), 0) = COALESCE(FNV_HASH(source."__bruin_key_1"), 0) AND (existing."region" = source."__bruin_key_1" OR (existing."region" IS NULL AND source."__bruin_key_1" IS NULL))
WHERE existing."__bruin_matched" IS NULL;
DROP TABLE IF EXISTS __bruin_tmp_nulls_abcefghi;
DROP TABLE IF EXISTS __bruin_tmp_abcefghi;
COMMIT;`,
		},
		{
			name: "all keys declared nullable: false keep the native MERGE",
			columns: []pipeline.Column{
				{Name: "id", Type: "INTEGER", PrimaryKey: true, Nullable: notNull},
				{Name: "region", Type: "INTEGER", PrimaryKey: true, Nullable: notNull},
				value,
			},
			want: `MERGE INTO "my"."asset"
USING (SELECT id, region, v FROM src) source ON "my"."asset"."id" = source."id" AND "my"."asset"."region" = source."region"
WHEN MATCHED THEN UPDATE SET "v" = source."v"
WHEN NOT MATCHED THEN INSERT("id", "region", "v") VALUES(source."id", source."region", source."v");`,
		},
		{
			name: "no columns to update only inserts",
			columns: []pipeline.Column{
				{Name: "id", Type: "INTEGER", PrimaryKey: true},
				{Name: "v", Type: "INTEGER"},
			},
			want: `BEGIN TRANSACTION;
CREATE TEMP TABLE __bruin_tmp_abcefghi AS
SELECT id, region, v FROM src
;
INSERT INTO "my"."asset" ("id", "v")
SELECT source."id", source."v"
FROM __bruin_tmp_abcefghi source
LEFT JOIN (SELECT "id", 1 AS "__bruin_matched" FROM "my"."asset") existing ON existing."id" = source."id"
WHERE source."id" IS NOT NULL AND existing."__bruin_matched" IS NULL;
CREATE TEMP TABLE __bruin_tmp_nulls_abcefghi AS
SELECT source.*, typed."id" AS "__bruin_key_1"
FROM __bruin_tmp_abcefghi source CROSS JOIN (SELECT "id" FROM "my"."asset" WHERE 1 = 0) typed;
INSERT INTO __bruin_tmp_nulls_abcefghi SELECT *, "id" FROM __bruin_tmp_abcefghi WHERE "id" IS NULL;
INSERT INTO "my"."asset" ("id", "v")
SELECT source."id", source."v"
FROM __bruin_tmp_nulls_abcefghi source
LEFT JOIN (SELECT "id", 1 AS "__bruin_matched" FROM "my"."asset" WHERE "id" IS NULL) existing ON COALESCE(FNV_HASH(existing."id"), 0) = COALESCE(FNV_HASH(source."__bruin_key_1"), 0) AND (existing."id" = source."__bruin_key_1" OR (existing."id" IS NULL AND source."__bruin_key_1" IS NULL))
WHERE existing."__bruin_matched" IS NULL;
DROP TABLE IF EXISTS __bruin_tmp_nulls_abcefghi;
DROP TABLE IF EXISTS __bruin_tmp_abcefghi;
COMMIT;`,
		},
		{
			name:          "schema evolution writes the query's columns",
			columns:       []pipeline.Column{{Name: "id", Type: "INTEGER", PrimaryKey: true}, value},
			insertColumns: []string{"id", "v", "extra"},
			want: `BEGIN TRANSACTION;
CREATE TEMP TABLE __bruin_tmp_abcefghi AS
SELECT id, region, v FROM src
;
MERGE INTO "my"."asset"
USING (SELECT * FROM __bruin_tmp_abcefghi WHERE "id" IS NOT NULL) source ON "my"."asset"."id" = source."id"
WHEN MATCHED THEN UPDATE SET "v" = source."v"
WHEN NOT MATCHED THEN INSERT("id", "v", "extra") VALUES(source."id", source."v", source."extra");
CREATE TEMP TABLE __bruin_tmp_nulls_abcefghi AS
SELECT source.*, typed."id" AS "__bruin_key_1"
FROM __bruin_tmp_abcefghi source CROSS JOIN (SELECT "id" FROM "my"."asset" WHERE 1 = 0) typed;
INSERT INTO __bruin_tmp_nulls_abcefghi SELECT *, "id" FROM __bruin_tmp_abcefghi WHERE "id" IS NULL;
SET LOCAL error_on_nondeterministic_update TO true;
UPDATE "my"."asset" SET "v" = source."v"
FROM __bruin_tmp_nulls_abcefghi source
WHERE ("my"."asset"."id" IS NULL) AND COALESCE(FNV_HASH("my"."asset"."id"), 0) = COALESCE(FNV_HASH(source."__bruin_key_1"), 0) AND ("my"."asset"."id" = source."__bruin_key_1" OR ("my"."asset"."id" IS NULL AND source."__bruin_key_1" IS NULL));
INSERT INTO "my"."asset" ("id", "v", "extra")
SELECT source."id", source."v", source."extra"
FROM __bruin_tmp_nulls_abcefghi source
LEFT JOIN (SELECT "id", 1 AS "__bruin_matched" FROM "my"."asset" WHERE "id" IS NULL) existing ON COALESCE(FNV_HASH(existing."id"), 0) = COALESCE(FNV_HASH(source."__bruin_key_1"), 0) AND (existing."id" = source."__bruin_key_1" OR (existing."id" IS NULL AND source."__bruin_key_1" IS NULL))
WHERE existing."__bruin_matched" IS NULL;
DROP TABLE IF EXISTS __bruin_tmp_nulls_abcefghi;
DROP TABLE IF EXISTS __bruin_tmp_abcefghi;
COMMIT;`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{
				Name:    "my.asset",
				Type:    pipeline.AssetTypeRedshiftQuery,
				Columns: tt.columns,
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
			}
			if tt.insertColumns != nil {
				asset.Materialization.SchemaEvolution = &pipeline.SchemaEvolution{Enabled: &enabled}
				asset = asset.WithInsertColumns(tt.insertColumns)
			}

			got, err := NewMaterializer(false).Render(asset, "SELECT id, region, v FROM src;")
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
