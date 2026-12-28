package starrocks

import (
	"testing"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaterializer_Render(t *testing.T) {
	t.Parallel()

	falsePtr := func() *bool {
		v := false
		return &v
	}()

	tests := []struct {
		name        string
		asset       *pipeline.Asset
		query       string
		fullRefresh bool
		wantErr     string
		want        string
	}{
		{
			name: "returns raw query when materialization disabled",
			asset: &pipeline.Asset{
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeNone},
			},
			query: "SELECT 1",
			want:  "SELECT 1",
		},
		{
			name: "renders view with drop and create",
			asset: &pipeline.Asset{
				Name:            "analytics.daily_orders",
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeView},
			},
			query: "SELECT 1",
			want:  "DROP VIEW IF EXISTS `analytics`.`daily_orders`;\nCREATE VIEW `analytics`.`daily_orders` AS\nSELECT 1;",
		},
		{
			name: "table defaults to create replace with single replica",
			asset: &pipeline.Asset{
				Name:            "analytics.orders",
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
			},
			query: "SELECT * FROM source",
			want: "DROP TABLE IF EXISTS `analytics`.`orders`;\n" +
				"CREATE TABLE `analytics`.`orders`\n" +
				"PROPERTIES (\"replication_num\" = \"1\")\n" +
				"AS\n" +
				"SELECT * FROM source;",
		},
		{
			name: "append emits insert",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
			},
			query: "SELECT * FROM staging",
			want:  "INSERT INTO `analytics`.`orders` SELECT * FROM staging;",
		},
		{
			name: "truncate insert overwrites the table",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyTruncateInsert,
				},
			},
			query: "SELECT * FROM staging",
			want:  "INSERT OVERWRITE `analytics`.`orders` SELECT * FROM staging;",
		},
		{
			name: "incremental requires key",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDeleteInsert,
				},
			},
			query:   "SELECT id FROM source",
			wantErr: "requires the `incremental_key` field to be set",
		},
		{
			name: "incremental builds delete insert with swap",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "id",
				},
			},
			query: "SELECT id, value FROM source",
			want: "DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_new`;\n" +
				"CREATE TABLE `analytics`.`__bruin_tmp_orders_abcefghi_new`\n" +
				"PROPERTIES (\"replication_num\" = \"1\")\n" +
				"AS\n" +
				"SELECT id, value FROM source;\n" +
				"DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_replacement`;\n" +
				"CREATE TABLE IF NOT EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_replacement` LIKE `analytics`.`orders`;\n" +
				"INSERT INTO `analytics`.`__bruin_tmp_orders_abcefghi_replacement`\n" +
				"SELECT `target`.*\n" +
				"FROM `analytics`.`orders` AS `target`\n" +
				"LEFT ANTI JOIN `analytics`.`__bruin_tmp_orders_abcefghi_new` AS `new_rows`\n" +
				"  ON `target`.`id` <=> `new_rows`.`id`\n" +
				"UNION ALL\n" +
				"SELECT * FROM `analytics`.`__bruin_tmp_orders_abcefghi_new`;\n" +
				"ALTER TABLE `analytics`.`orders` SWAP WITH `__bruin_tmp_orders_abcefghi_replacement`;\n" +
				"DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_replacement`;\n" +
				"DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_new`;",
		},
		{
			name: "truncate insert names declared columns, which can differ from the key-first table order",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyTruncateInsert,
				},
				Columns: []pipeline.Column{
					{Name: "amount", Type: "INT"},
					{Name: "id", Type: "INT"},
				},
				StarRocks: pipeline.StarRocksConfig{Keys: []string{"id"}},
			},
			query: "SELECT amount, id FROM staging",
			want:  "INSERT OVERWRITE `analytics`.`orders` (`amount`, `id`) SELECT amount, id FROM staging;",
		},
		{
			name: "incremental names declared columns, which can differ from the key-first table order, and reads staged rows by position",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "id",
				},
				Columns: []pipeline.Column{
					{Name: "amount", Type: "INT"},
					{Name: "id", Type: "INT"},
				},
				StarRocks: pipeline.StarRocksConfig{Keys: []string{"id"}},
			},
			// The staged rows take the query's names, so `total` rather than
			// `amount`; they are read by position.
			query: "SELECT total, id FROM source",
			want: "DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_new`;\n" +
				"CREATE TABLE `analytics`.`__bruin_tmp_orders_abcefghi_new`\n" +
				"PROPERTIES (\"replication_num\" = \"1\")\n" +
				"AS\n" +
				"SELECT total, id FROM source;\n" +
				"DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_replacement`;\n" +
				"CREATE TABLE IF NOT EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_replacement` LIKE `analytics`.`orders`;\n" +
				"INSERT INTO `analytics`.`__bruin_tmp_orders_abcefghi_replacement` (`amount`, `id`)\n" +
				"SELECT `target`.`amount`, `target`.`id`\n" +
				"FROM `analytics`.`orders` AS `target`\n" +
				"LEFT ANTI JOIN `analytics`.`__bruin_tmp_orders_abcefghi_new` AS `new_rows`\n" +
				"  ON `target`.`id` <=> `new_rows`.`id`\n" +
				"UNION ALL\n" +
				"SELECT * FROM `analytics`.`__bruin_tmp_orders_abcefghi_new`;\n" +
				"ALTER TABLE `analytics`.`orders` SWAP WITH `__bruin_tmp_orders_abcefghi_replacement`;\n" +
				"DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_replacement`;\n" +
				"DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_new`;",
		},
		{
			name: "truncate insert does not name columns of a table created from the query",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyTruncateInsert,
				},
				Columns: []pipeline.Column{{Name: "id"}},
			},
			query: "SELECT id, amount, status FROM staging",
			want:  "INSERT OVERWRITE `analytics`.`orders` SELECT id, amount, status FROM staging;",
		},
		{
			name: "incremental does not name columns of a table created from the query",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:           pipeline.MaterializationTypeTable,
					Strategy:       pipeline.MaterializationStrategyDeleteInsert,
					IncrementalKey: "id",
				},
				Columns: []pipeline.Column{{Name: "id"}},
			},
			query: "SELECT id, amount, status FROM source",
			want: "DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_new`;\n" +
				"CREATE TABLE `analytics`.`__bruin_tmp_orders_abcefghi_new`\n" +
				"PROPERTIES (\"replication_num\" = \"1\")\n" +
				"AS\n" +
				"SELECT id, amount, status FROM source;\n" +
				"DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_replacement`;\n" +
				"CREATE TABLE IF NOT EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_replacement` LIKE `analytics`.`orders`;\n" +
				"INSERT INTO `analytics`.`__bruin_tmp_orders_abcefghi_replacement`\n" +
				"SELECT `target`.*\n" +
				"FROM `analytics`.`orders` AS `target`\n" +
				"LEFT ANTI JOIN `analytics`.`__bruin_tmp_orders_abcefghi_new` AS `new_rows`\n" +
				"  ON `target`.`id` <=> `new_rows`.`id`\n" +
				"UNION ALL\n" +
				"SELECT * FROM `analytics`.`__bruin_tmp_orders_abcefghi_new`;\n" +
				"ALTER TABLE `analytics`.`orders` SWAP WITH `__bruin_tmp_orders_abcefghi_replacement`;\n" +
				"DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_replacement`;\n" +
				"DROP TABLE IF EXISTS `analytics`.`__bruin_tmp_orders_abcefghi_new`;",
		},
		{
			name: "time interval",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					IncrementalKey:  "event_time",
					TimeGranularity: pipeline.MaterializationTimeGranularityTimestamp,
				},
			},
			query: "SELECT * FROM staging",
			want: "DELETE FROM `analytics`.`orders` WHERE `event_time` >= '{{start_timestamp}}' AND `event_time` <= '{{end_timestamp}}';\n" +
				"INSERT INTO `analytics`.`orders` SELECT * FROM staging;",
		},
		{
			name: "append names declared columns, which can differ from the key-first table order",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
				Columns: []pipeline.Column{
					{Name: "amount", Type: "INT"},
					{Name: "id", Type: "INT"},
				},
				StarRocks: pipeline.StarRocksConfig{Keys: []string{"id"}},
			},
			query: "SELECT amount, id FROM staging",
			want:  "INSERT INTO `analytics`.`orders` (`amount`, `id`) SELECT amount, id FROM staging;",
		},
		{
			name: "append does not name columns of a table created from the query",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyAppend,
				},
				Columns: []pipeline.Column{{Name: "id", Type: "INT"}},
			},
			query: "SELECT id, amount FROM staging",
			want:  "INSERT INTO `analytics`.`orders` SELECT id, amount FROM staging;",
		},
		{
			name: "time interval names declared columns, which can differ from the key-first table order",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					IncrementalKey:  "event_date",
					TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				},
				Columns: []pipeline.Column{
					{Name: "event_date", Type: "DATE"},
					{Name: "amount", Type: "INT"},
					{Name: "id", Type: "INT"},
				},
				StarRocks: pipeline.StarRocksConfig{Keys: []string{"id"}},
			},
			query: "SELECT event_date, amount, id FROM staging",
			want: "DELETE FROM `analytics`.`orders` WHERE `event_date` >= '{{start_date}}' AND `event_date` <= '{{end_date}}';\n" +
				"INSERT INTO `analytics`.`orders` (`event_date`, `amount`, `id`) SELECT event_date, amount, id FROM staging;",
		},
		{
			name: "time interval does not name columns of a table created from the query",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:            pipeline.MaterializationTypeTable,
					Strategy:        pipeline.MaterializationStrategyTimeInterval,
					IncrementalKey:  "event_date",
					TimeGranularity: pipeline.MaterializationTimeGranularityDate,
				},
				Columns: []pipeline.Column{{Name: "event_date", Type: "DATE"}},
			},
			query: "SELECT event_date, amount FROM staging",
			want: "DELETE FROM `analytics`.`orders` WHERE `event_date` >= '{{start_date}}' AND `event_date` <= '{{end_date}}';\n" +
				"INSERT INTO `analytics`.`orders` SELECT event_date, amount FROM staging;",
		},
		{
			name: "ddl builds duplicate key table",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", Nullable: pipeline.DefaultTrueBool{Value: falsePtr}},
					{Name: "description", Type: "VARCHAR(255)", Description: "product info"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS `analytics`.`orders` (\n" +
				"`id` INT NOT NULL,\n" +
				"`description` VARCHAR(255) COMMENT 'product info'\n" +
				")\n" +
				"DUPLICATE KEY(`id`)\n" +
				"DISTRIBUTED BY HASH(`id`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\");",
		},
		{
			name: "ddl emits partition by clause",
			asset: &pipeline.Asset{
				Name: "analytics.events",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyDDL,
					ClusterBy:   []string{"id"},
					PartitionBy: "event_date",
				},
				StarRocks: pipeline.StarRocksConfig{
					Buckets: 4,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT"},
					{Name: "event_date", Type: "DATE"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS `analytics`.`events` (\n" +
				"`id` INT,\n" +
				"`event_date` DATE\n" +
				")\n" +
				"DUPLICATE KEY(`id`)\n" +
				"PARTITION BY (event_date)\n" +
				"DISTRIBUTED BY HASH(`id`) BUCKETS 4\n" +
				"PROPERTIES (\"replication_num\" = \"1\");",
		},
		{
			name: "ddl emits expression partition by clause",
			asset: &pipeline.Asset{
				Name: "analytics.events",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyDDL,
					PartitionBy: "date_trunc('day', event_ts)",
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT"},
					{Name: "event_ts", Type: "DATETIME"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS `analytics`.`events` (\n" +
				"`id` INT,\n" +
				"`event_ts` DATETIME\n" +
				")\n" +
				"DUPLICATE KEY(`id`)\n" +
				"PARTITION BY date_trunc('day', event_ts)\n" +
				"DISTRIBUTED BY HASH(`id`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\");",
		},
		{
			name: "merge creates primary key table and upserts",
			asset: &pipeline.Asset{
				Name: "analytics.accounts",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "status", Type: "VARCHAR(20)", UpdateOnMerge: true},
					{Name: "amount", Type: "INT"},
				},
			},
			query: "SELECT id, status, amount FROM staging",
			want: "CREATE TABLE IF NOT EXISTS `analytics`.`accounts` (\n" +
				"`id` INT NOT NULL,\n" +
				"`status` VARCHAR(20),\n" +
				"`amount` INT\n" +
				")\n" +
				"PRIMARY KEY(`id`)\n" +
				"DISTRIBUTED BY HASH(`id`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\");\n" +
				"INSERT INTO `analytics`.`accounts` (`id`, `status`, `amount`)\n" +
				"SELECT id, status, amount FROM staging;",
		},
		{
			name: "merge rejects per-column merge expressions",
			asset: &pipeline.Asset{
				Name: "analytics.accounts",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "balance", Type: "INT", MergeSQL: "target.`balance` + source.`balance`"},
				},
			},
			query:   "SELECT id, balance FROM staging",
			wantErr: "does not support per-column merge expressions",
		},
		{
			name: "merge requires primary key",
			asset: &pipeline.Asset{
				Name: "analytics.accounts",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT"},
				},
			},
			query:   "SELECT id FROM staging",
			wantErr: "requires the `primary_key` field to be set",
		},
		{
			name: "merge rejects non primary key table model",
			asset: &pipeline.Asset{
				Name: "analytics.accounts",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				StarRocks: pipeline.StarRocksConfig{TableModel: "duplicate_key"},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
				},
			},
			query:   "SELECT id FROM staging",
			wantErr: "requires StarRocks table_model \"primary_key\"",
		},
		{
			name: "full refresh merge creates primary key table before insert",
			asset: &pipeline.Asset{
				Name: "analytics.accounts",
				Materialization: pipeline.Materialization{
					Type:      pipeline.MaterializationTypeTable,
					Strategy:  pipeline.MaterializationStrategyMerge,
					ClusterBy: []string{"account_id"},
				},
				StarRocks: pipeline.StarRocksConfig{
					Buckets:    2,
					Properties: map[string]string{"compression": "zstd"},
				},
				Columns: []pipeline.Column{
					{Name: "status", Type: "VARCHAR(20)", UpdateOnMerge: true},
					{Name: "account_id", Type: "STRING", PrimaryKey: true},
					{Name: "balance", Type: "INT"},
				},
			},
			query:       "SELECT status, account_id, balance FROM staging",
			fullRefresh: true,
			want: "DROP TABLE IF EXISTS `analytics`.`accounts`;\n" +
				"CREATE TABLE `analytics`.`accounts` (\n" +
				"`account_id` VARCHAR(65533) NOT NULL,\n" +
				"`status` VARCHAR(20),\n" +
				"`balance` INT\n" +
				")\n" +
				"PRIMARY KEY(`account_id`)\n" +
				"DISTRIBUTED BY HASH(`account_id`) BUCKETS 2\n" +
				"PROPERTIES (\"compression\" = \"zstd\", \"replication_num\" = \"1\");\n" +
				"INSERT INTO `analytics`.`accounts` (`status`, `account_id`, `balance`)\n" +
				"SELECT status, account_id, balance FROM staging;",
		},
		{
			name: "create replace emits the layout on a table built from the query",
			asset: &pipeline.Asset{
				Name: "analytics.product_names",
				Materialization: pipeline.Materialization{
					Type:      pipeline.MaterializationTypeTable,
					Strategy:  pipeline.MaterializationStrategyCreateReplace,
					ClusterBy: []string{"product_code"},
				},
				StarRocks: pipeline.StarRocksConfig{
					TableModel: "duplicate",
					Keys:       []string{"product_code"},
					Buckets:    8,
					Properties: map[string]string{
						"compression":      "LZ4",
						"datacache.enable": "true",
						"storage_volume":   "shared_volume",
					},
				},
			},
			query: "SELECT product_code, name FROM source",
			want: "DROP TABLE IF EXISTS `analytics`.`product_names`;\n" +
				"CREATE TABLE `analytics`.`product_names`\n" +
				"DUPLICATE KEY(`product_code`)\n" +
				"DISTRIBUTED BY HASH(`product_code`) BUCKETS 8\n" +
				"PROPERTIES (\"compression\" = \"LZ4\", \"datacache.enable\" = \"true\", \"replication_num\" = \"1\", \"storage_volume\" = \"shared_volume\")\n" +
				"AS\n" +
				"SELECT product_code, name FROM source;",
		},
		{
			name: "truncate insert first run creates the table with its layout",
			asset: (&pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyTruncateInsert,
					PartitionBy: "order_date",
				},
				StarRocks: pipeline.StarRocksConfig{Keys: []string{"order_id"}},
			}).FirstRun(),
			query: "SELECT order_id, order_date FROM staging",
			want: "DROP TABLE IF EXISTS `analytics`.`orders`;\n" +
				"CREATE TABLE `analytics`.`orders`\n" +
				"DUPLICATE KEY(`order_id`)\n" +
				"PARTITION BY (order_date)\n" +
				"DISTRIBUTED BY HASH(`order_id`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\")\n" +
				"AS\n" +
				"SELECT order_id, order_date FROM staging;",
		},
		{
			name: "create replace distributes randomly when only buckets are set",
			asset: &pipeline.Asset{
				Name:            "analytics.orders",
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks:       pipeline.StarRocksConfig{Buckets: 4},
			},
			query: "SELECT * FROM source",
			want: "DROP TABLE IF EXISTS `analytics`.`orders`;\n" +
				"CREATE TABLE `analytics`.`orders`\n" +
				"DISTRIBUTED BY RANDOM BUCKETS 4\n" +
				"PROPERTIES (\"replication_num\" = \"1\")\n" +
				"AS\n" +
				"SELECT * FROM source;",
		},
		{
			name: "create replace builds a primary key table from the query",
			asset: &pipeline.Asset{
				Name:            "analytics.orders",
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks:       pipeline.StarRocksConfig{TableModel: "primary_key", Keys: []string{"id"}},
			},
			query: "SELECT id, status FROM source",
			want: "DROP TABLE IF EXISTS `analytics`.`orders`;\n" +
				"CREATE TABLE `analytics`.`orders`\n" +
				"PRIMARY KEY(`id`)\n" +
				"DISTRIBUTED BY HASH(`id`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\")\n" +
				"AS\n" +
				"SELECT id, status FROM source;",
		},
		{
			name: "create replace from the query needs the primary key columns",
			asset: &pipeline.Asset{
				Name:            "analytics.orders",
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks:       pipeline.StarRocksConfig{TableModel: "primary_key"},
			},
			query:   "SELECT id FROM source",
			wantErr: "requires `starrocks.keys` or at least one column with `primary_key: true`",
		},
		{
			name: "create replace from the query rejects unique key tables",
			asset: &pipeline.Asset{
				Name:            "analytics.orders",
				Materialization: pipeline.Materialization{Type: pipeline.MaterializationTypeTable},
				StarRocks:       pipeline.StarRocksConfig{TableModel: "unique_key", Keys: []string{"id"}},
			},
			query:   "SELECT id FROM source",
			wantErr: "cannot create unique key tables from a query",
		},
		{
			name: "ddl puts explicit keys first in key order",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				StarRocks: pipeline.StarRocksConfig{Keys: []string{"region", "id"}},
				Columns: []pipeline.Column{
					{Name: "amount", Type: "INT"},
					{Name: "id", Type: "INT"},
					{Name: "region", Type: "VARCHAR(16)"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS `analytics`.`orders` (\n" +
				"`region` VARCHAR(16),\n" +
				"`id` INT,\n" +
				"`amount` INT\n" +
				")\n" +
				"DUPLICATE KEY(`region`, `id`)\n" +
				"DISTRIBUTED BY HASH(`region`, `id`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\");",
		},
		{
			name: "ddl emits the sort key separately from the primary key",
			asset: &pipeline.Asset{
				Name: "analytics.sessions",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				StarRocks: pipeline.StarRocksConfig{
					TableModel: "primary_key",
					OrderBy:    []string{"start_time", "id"},
				},
				Columns: []pipeline.Column{
					{Name: "id", Type: "BIGINT", PrimaryKey: true},
					{Name: "start_time", Type: "DATETIME"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS `analytics`.`sessions` (\n" +
				"`id` BIGINT NOT NULL,\n" +
				"`start_time` DATETIME\n" +
				")\n" +
				"PRIMARY KEY(`id`)\n" +
				"DISTRIBUTED BY HASH(`id`)\n" +
				"ORDER BY(`start_time`, `id`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\");",
		},
		{
			name: "create replace emits the sort key on a table built from the query",
			asset: &pipeline.Asset{
				Name: "analytics.sessions",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyCreateReplace,
				},
				StarRocks: pipeline.StarRocksConfig{
					TableModel: "primary_key",
					Keys:       []string{"id"},
					Buckets:    4,
					OrderBy:    []string{"start_time"},
				},
			},
			query: "SELECT id, start_time FROM staging",
			want: "DROP TABLE IF EXISTS `analytics`.`sessions`;\n" +
				"CREATE TABLE `analytics`.`sessions`\n" +
				"PRIMARY KEY(`id`)\n" +
				"DISTRIBUTED BY HASH(`id`) BUCKETS 4\n" +
				"ORDER BY(`start_time`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\")\n" +
				"AS\n" +
				"SELECT id, start_time FROM staging;",
		},
		{
			name: "create replace builds a typed table when only the sort key is set",
			asset: &pipeline.Asset{
				Name: "analytics.events",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyCreateReplace,
				},
				StarRocks: pipeline.StarRocksConfig{OrderBy: []string{"event_time"}},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT"},
					{Name: "event_time", Type: "DATETIME"},
				},
			},
			query: "SELECT id, event_time FROM staging",
			want: "DROP TABLE IF EXISTS `analytics`.`events`;\n" +
				"CREATE TABLE `analytics`.`events` (\n" +
				"`id` INT,\n" +
				"`event_time` DATETIME\n" +
				")\n" +
				"DUPLICATE KEY(`id`)\n" +
				"DISTRIBUTED BY HASH(`id`)\n" +
				"ORDER BY(`event_time`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\");\n" +
				"INSERT INTO `analytics`.`events` (`id`, `event_time`)\n" +
				"SELECT id, event_time FROM staging;",
		},
		{
			name: "ddl rejects sort key columns that are not declared columns",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				StarRocks: pipeline.StarRocksConfig{OrderBy: []string{"missing"}},
				Columns:   []pipeline.Column{{Name: "id", Type: "INT"}},
			},
			wantErr: "starrocks order_by column \"missing\" is not one of the asset's `columns`",
		},
		{
			name: "create replace rejects empty sort key columns",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyCreateReplace,
				},
				StarRocks: pipeline.StarRocksConfig{OrderBy: []string{" "}},
			},
			query:   "SELECT id FROM staging",
			wantErr: "starrocks order_by columns cannot be empty",
		},
		{
			name: "duplicate key table is keyed on the primary key columns in declaration order",
			asset: (&pipeline.Asset{
				Name: "analytics.results",
				Materialization: pipeline.Materialization{
					Type:        pipeline.MaterializationTypeTable,
					Strategy:    pipeline.MaterializationStrategyTruncateInsert,
					PartitionBy: "date_trunc('month', `test_date`)",
					ClusterBy:   []string{"device"},
				},
				StarRocks: pipeline.StarRocksConfig{TableModel: "duplicate_key", Buckets: 16},
				Columns: []pipeline.Column{
					{Name: "v", Type: "DOUBLE"},
					{Name: "nvsn", Type: "VARCHAR(128)", PrimaryKey: true},
					{Name: "device", Type: "VARCHAR(256)", PrimaryKey: true},
					{Name: "test_date", Type: "DATETIME", PrimaryKey: true},
				},
			}).FirstRun(),
			query: "SELECT v, nvsn, device, test_date FROM source",
			want: "DROP TABLE IF EXISTS `analytics`.`results`;\n" +
				"CREATE TABLE `analytics`.`results` (\n" +
				"`nvsn` VARCHAR(128),\n" +
				"`device` VARCHAR(256),\n" +
				"`test_date` DATETIME,\n" +
				"`v` DOUBLE\n" +
				")\n" +
				"DUPLICATE KEY(`nvsn`, `device`, `test_date`)\n" +
				"PARTITION BY date_trunc('month', `test_date`)\n" +
				"DISTRIBUTED BY HASH(`device`) BUCKETS 16\n" +
				"PROPERTIES (\"replication_num\" = \"1\");\n" +
				"INSERT INTO `analytics`.`results` (`v`, `nvsn`, `device`, `test_date`)\n" +
				"SELECT v, nvsn, device, test_date FROM source;",
		},
		{
			name: "duplicate key ddl prefers starrocks keys over primary key columns",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				StarRocks: pipeline.StarRocksConfig{Keys: []string{"region"}},
				Columns: []pipeline.Column{
					{Name: "id", Type: "INT", PrimaryKey: true},
					{Name: "region", Type: "VARCHAR(16)"},
				},
			},
			want: "CREATE TABLE IF NOT EXISTS `analytics`.`orders` (\n" +
				"`region` VARCHAR(16),\n" +
				"`id` INT\n" +
				")\n" +
				"DUPLICATE KEY(`region`)\n" +
				"DISTRIBUTED BY HASH(`region`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\");",
		},
		{
			name: "ddl rejects keys that are not declared columns",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyDDL,
				},
				StarRocks: pipeline.StarRocksConfig{Keys: []string{"missing"}},
				Columns:   []pipeline.Column{{Name: "id", Type: "INT"}},
			},
			wantErr: "starrocks key column \"missing\" is not one of the asset's `columns`",
		},
		{
			name: "merge accepts starrocks keys instead of primary key flags",
			asset: &pipeline.Asset{
				Name: "analytics.accounts",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategyMerge,
				},
				StarRocks: pipeline.StarRocksConfig{Keys: []string{"id"}},
				Columns: []pipeline.Column{
					{Name: "status", Type: "VARCHAR(20)"},
					{Name: "id", Type: "INT"},
				},
			},
			query: "SELECT status, id FROM staging",
			want: "CREATE TABLE IF NOT EXISTS `analytics`.`accounts` (\n" +
				"`id` INT NOT NULL,\n" +
				"`status` VARCHAR(20)\n" +
				")\n" +
				"PRIMARY KEY(`id`)\n" +
				"DISTRIBUTED BY HASH(`id`)\n" +
				"PROPERTIES (\"replication_num\" = \"1\");\n" +
				"INSERT INTO `analytics`.`accounts` (`status`, `id`)\n" +
				"SELECT status, id FROM staging;",
		},
		{
			name: "scd2 by column is not supported",
			asset: &pipeline.Asset{
				Name: "analytics.orders",
				Materialization: pipeline.Materialization{
					Type:     pipeline.MaterializationTypeTable,
					Strategy: pipeline.MaterializationStrategySCD2ByColumn,
				},
			},
			query:   "SELECT id FROM source",
			wantErr: "materialization strategy scd2_by_column is not supported",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := NewMaterializer(tt.fullRefresh).Render(tt.asset, tt.query)
			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestQuoteIdentifier(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "`analytics`.`orders`", quoteIdentifier("analytics.orders"))
	assert.Equal(t, "`odd``name`", quoteIdentifier("odd`name"))
}

func TestDeleteInsertRejectsIncrementalPredicate(t *testing.T) {
	t.Parallel()

	asset := &pipeline.Asset{
		Name: "my.asset",
		Materialization: pipeline.Materialization{
			Type:                 pipeline.MaterializationTypeTable,
			Strategy:             pipeline.MaterializationStrategyDeleteInsert,
			IncrementalKey:       "id",
			IncrementalPredicate: "dt >= '2026-07-01'",
		},
	}

	_, err := buildIncrementalQuery(asset, "SELECT 1")
	require.EqualError(t, err, "incremental_predicate is not supported for StarRocks delete+insert materialization")
}

func TestAddColumnsSQL(t *testing.T) {
	t.Parallel()
	got, err := (&Client{}).AddColumnsSQL(&pipeline.Asset{Name: "db.order-items"}, []sqlparser.Column{
		{Name: "signup_date", Type: "DATE"}, {Name: "note", Type: "VARCHAR"}, {Name: "code", Type: "VARCHAR(20)"}, {Name: "amount", Type: "DECIMAL(10, 2)"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE `db`.`order-items` ADD COLUMN `signup_date` DATE NULL",
		"ALTER TABLE `db`.`order-items` ADD COLUMN `note` STRING NULL",
		"ALTER TABLE `db`.`order-items` ADD COLUMN `code` VARCHAR(20) NULL",
		"ALTER TABLE `db`.`order-items` ADD COLUMN `amount` DECIMAL(10, 2) NULL",
	}, got, "one ALTER per column, as ingestr writes them; a string without a length is STRING")
	for _, stmt := range got {
		_, _, err := byname.AlterTarget(stmt, "starrocks")
		require.NoError(t, err, "main's parser reads it, as a dev run needs")
	}
}

func TestAddColumnsSQLWritesTheConfiguredAggregation(t *testing.T) {
	t.Parallel()
	asset := &pipeline.Asset{Name: "db.metrics", StarRocks: pipeline.StarRocksConfig{Aggregations: map[string]string{"revenue": "sum"}}}
	got, err := (&Client{}).AddColumnsSQL(asset, []sqlparser.Column{{Name: "Revenue", Type: "DECIMAL(18, 2)"}, {Name: "note", Type: "VARCHAR"}})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE `db`.`metrics` ADD COLUMN `Revenue` DECIMAL(18, 2) SUM NULL",
		"ALTER TABLE `db`.`metrics` ADD COLUMN `note` STRING NULL",
	}, got, "an aggregate_key table's new value column takes its starrocks.aggregations method, as CREATE TABLE writes it")
	for _, stmt := range got {
		_, _, err := byname.AlterTarget(stmt, "starrocks")
		require.NoError(t, err, "main's parser reads it, as a dev run needs")
	}
}
