package sqlengine

import "testing"

// TestDorisShowCreateTable checks that Doris' own SHOW CREATE TABLE output parses as a CREATE TABLE and is written back:
// aggregate tables with their aggregations, BITMAP, HLL, QUANTILE_STATE, LARGEINT, IPV4 and IPV6 columns, struct fields
// as name:type, index PROPERTIES, and auto partitioned tables.
func TestDorisShowCreateTable(t *testing.T) {
	t.Parallel()
	d, err := GetDialect("doris")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct{ sql, want string }{
		{
			sql:  "CREATE TABLE `ag` (\n  `id` int NOT NULL,\n  `total` bigint SUM NOT NULL COMMENT \"sum it\",\n  `b` bitmap BITMAP_UNION NOT NULL DEFAULT BITMAP_EMPTY,\n  `h` hll HLL_UNION NOT NULL,\n  `q` quantile_state QUANTILE_UNION NOT NULL,\n  `r` varchar(10) REPLACE_IF_NOT_NULL NULL\n) ENGINE=OLAP\nAGGREGATE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1",
			want: "CREATE TABLE `ag` (`id` INT NOT NULL, `total` BIGINT SUM NOT NULL COMMENT 'sum it', `b` BITMAP BITMAP_UNION NOT NULL DEFAULT BITMAP_EMPTY, `h` HLL HLL_UNION NOT NULL, `q` QUANTILE_STATE QUANTILE_UNION NOT NULL, `r` VARCHAR(10) REPLACE_IF_NOT_NULL NULL) ENGINE=OLAP AGGREGATE KEY (`id`) DISTRIBUTED BY HASH (`id`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE `ix` (\n  `id` int NOT NULL,\n  `name` varchar(50) NOT NULL,\n  INDEX idx_name (`name`) USING INVERTED PROPERTIES(\"parser\" = \"english\") COMMENT \"inv\",\n  INDEX idx_ng (`name`) USING NGRAM_BF PROPERTIES(\"bf_size\" = \"256\", \"gram_size\" = \"3\")\n) ENGINE=OLAP\nDUPLICATE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1",
			want: "CREATE TABLE `ix` (`id` INT NOT NULL, `name` VARCHAR(50) NOT NULL, INDEX idx_name (`name`) USING INVERTED PROPERTIES ('parser'='english') COMMENT 'inv', INDEX idx_ng (`name`) USING NGRAM_BF PROPERTIES ('bf_size'='256', 'gram_size'='3')) ENGINE=OLAP DUPLICATE KEY (`id`) DISTRIBUTED BY HASH (`id`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE `ap` (\n  `dt` datetime NOT NULL,\n  `id` int NOT NULL\n) ENGINE=OLAP\nDUPLICATE KEY(`dt`)\nAUTO PARTITION BY RANGE (date_trunc(`dt`, 'month'))\n(PARTITION p20260101000000 VALUES [('2026-01-01 00:00:00'), ('2026-02-01 00:00:00')))\nDISTRIBUTED BY HASH(`id`) BUCKETS 1",
			want: "CREATE TABLE `ap` (`dt` DATETIME NOT NULL, `id` INT NOT NULL) ENGINE=OLAP DUPLICATE KEY (`dt`) AUTO PARTITION BY RANGE (DATE_TRUNC(`dt`, 'MONTH')) (PARTITION p20260101000000 VALUES [('2026-01-01 00:00:00'), ('2026-02-01 00:00:00'))) DISTRIBUTED BY HASH (`id`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE `al` (\n  `city` varchar(20) NOT NULL,\n  `id` int NOT NULL\n) ENGINE=OLAP\nDUPLICATE KEY(`city`)\nAUTO PARTITION BY LIST (`city`)\n(PARTITION pist3 VALUES IN (\"ist\"))\nDISTRIBUTED BY HASH(`id`) BUCKETS 1",
			want: "CREATE TABLE `al` (`city` VARCHAR(20) NOT NULL, `id` INT NOT NULL) ENGINE=OLAP DUPLICATE KEY (`city`) AUTO PARTITION BY LIST (`city`) (PARTITION pist3 VALUES IN ('ist')) DISTRIBUTED BY HASH (`id`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE `ae` (\n  `city` varchar(20) NOT NULL\n) ENGINE=OLAP\nDUPLICATE KEY(`city`)\nAUTO PARTITION BY LIST (`city`)\n()\nDISTRIBUTED BY HASH(`city`) BUCKETS 1",
			want: "CREATE TABLE `ae` (`city` VARCHAR(20) NOT NULL) ENGINE=OLAP DUPLICATE KEY (`city`) AUTO PARTITION BY LIST (`city`) () DISTRIBUTED BY HASH (`city`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE `ar` (\n  `dt` datetime NOT NULL\n) ENGINE=OLAP\nDUPLICATE KEY(`dt`)\nAUTO PARTITION BY RANGE (date_trunc(`dt`, 'month'))\n()\nDISTRIBUTED BY HASH(`dt`) BUCKETS 1",
			want: "CREATE TABLE `ar` (`dt` DATETIME NOT NULL) ENGINE=OLAP DUPLICATE KEY (`dt`) AUTO PARTITION BY RANGE (DATE_TRUNC(`dt`, 'MONTH')) () DISTRIBUTED BY HASH (`dt`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE `ty` (\n  `id` int NOT NULL,\n  `big` largeint NOT NULL,\n  `ip4` ipv4 NULL,\n  `ip6` ipv6 NULL,\n  `s` struct<a:int,b:text> NOT NULL,\n  `arr` array<struct<x:int>> NULL\n) ENGINE=OLAP\nDUPLICATE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1",
			want: "CREATE TABLE `ty` (`id` INT NOT NULL, `big` LARGEINT NOT NULL, `ip4` IPV4 NULL, `ip6` IPV6 NULL, `s` STRUCT<a:INT, b:STRING> NOT NULL, `arr` ARRAY<STRUCT<x:INT>> NULL) ENGINE=OLAP DUPLICATE KEY (`id`) DISTRIBUTED BY HASH (`id`) BUCKETS 1",
		},
		{
			sql:  "ALTER TABLE se.ag MODIFY COLUMN `total` BIGINT SUM NULL COMMENT 'sum it', MODIFY COLUMN `mx` INT MAX NULL DEFAULT '0'",
			want: "ALTER TABLE se.ag MODIFY COLUMN `total` BIGINT SUM NULL COMMENT 'sum it', MODIFY COLUMN `mx` INT MAX NULL DEFAULT '0'",
		},
		{
			sql:  "SELECT bitmap, hll_union_agg(h), CAST(x AS BITMAP) FROM t",
			want: "SELECT `bitmap`, HLL_UNION_AGG(h), CAST(x AS BITMAP) FROM t",
		},
	}
	for _, tt := range tests {
		e, err := d.ParseOne(tt.sql, nil)
		if err != nil {
			t.Errorf("%s: %v", tt.sql, err)
			continue
		}
		if e.IsA(KCommand) {
			t.Errorf("%s: parsed as an opaque command", tt.sql)
			continue
		}
		got, err := e.SQL("doris", nil)
		if err != nil || got != tt.want {
			t.Errorf("%s:\n got %q %v\nwant %q", tt.sql, got, err, tt.want)
		}
	}
}
