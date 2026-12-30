package sqlengine

import "testing"

// TestStarRocksShowCreateTable checks that StarRocks' own SHOW CREATE TABLE output parses and is written back unchanged:
// bitmap and percentile columns, index options, and range partitions, which it always writes as VALUES [(start), (end)).
func TestStarRocksShowCreateTable(t *testing.T) {
	t.Parallel()
	d, err := GetDialect("starrocks")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct{ sql, want string }{
		{
			sql:  "CREATE TABLE `bm` (\n  `id` int(11) NOT NULL COMMENT \"\",\n  `b` bitmap BITMAP_UNION NOT NULL COMMENT \"\",\n  `p` percentile PERCENTILE_UNION NOT NULL COMMENT \"\",\n  `h` hll HLL_UNION NOT NULL COMMENT \"\"\n) ENGINE=OLAP \nAGGREGATE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1",
			want: "CREATE TABLE `bm` (`id` INT(11) NOT NULL COMMENT '', `b` BITMAP BITMAP_UNION NOT NULL COMMENT '', `p` PERCENTILE PERCENTILE_UNION NOT NULL COMMENT '', `h` HLL HLL_UNION NOT NULL COMMENT '') ENGINE=OLAP AGGREGATE KEY (`id`) DISTRIBUTED BY HASH (`id`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE `rp` (\n  `dt` date NOT NULL COMMENT \"\",\n  `v` int(11) NULL COMMENT \"\"\n) ENGINE=OLAP \nDUPLICATE KEY(`dt`)\nPARTITION BY RANGE(`dt`)\n(PARTITION p1 VALUES [(\"0000-01-01\"), (\"2026-02-01\")),\nPARTITION p2 VALUES [(\"2026-02-01\"), (\"2026-03-01\")))\nDISTRIBUTED BY HASH(`dt`) BUCKETS 1",
			want: "CREATE TABLE `rp` (`dt` DATE NOT NULL COMMENT '', `v` INT(11) NULL COMMENT '') ENGINE=OLAP DUPLICATE KEY (`dt`) PARTITION BY RANGE (`dt`) (PARTITION p1 VALUES [('0000-01-01'), ('2026-02-01')), PARTITION p2 VALUES [('2026-02-01'), ('2026-03-01'))) DISTRIBUTED BY HASH (`dt`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE `pkb` (\n  `id` int(11) NOT NULL COMMENT \"\",\n  `b` bitmap NULL COMMENT \"\",\n  `p` percentile NULL COMMENT \"\"\n) ENGINE=OLAP \nPRIMARY KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1",
			want: "CREATE TABLE `pkb` (`id` INT(11) NOT NULL COMMENT '', `b` BITMAP NULL COMMENT '', `p` PERCENTILE NULL COMMENT '') ENGINE=OLAP PRIMARY KEY (`id`) DISTRIBUTED BY HASH (`id`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE `ix` (\n  `id` int(11) NOT NULL COMMENT \"\",\n  `name` varchar(50) NOT NULL COMMENT \"\",\n  INDEX idx_name (`name`) USING NGRAMBF(\"bloom_filter_fpp\" = \"0.05\", \"gram_num\" = \"4\") COMMENT 'ngram',\n  INDEX idx_id (`id`) USING BITMAP COMMENT 'bm'\n) ENGINE=OLAP \nDUPLICATE KEY(`id`)\nDISTRIBUTED BY HASH(`id`) BUCKETS 1",
			want: "CREATE TABLE `ix` (`id` INT(11) NOT NULL COMMENT '', `name` VARCHAR(50) NOT NULL COMMENT '', INDEX idx_name (`name`) USING NGRAMBF('bloom_filter_fpp'='0.05', 'gram_num'='4') COMMENT 'ngram', INDEX idx_id (`id`) USING BITMAP COMMENT 'bm') ENGINE=OLAP DUPLICATE KEY (`id`) DISTRIBUTED BY HASH (`id`) BUCKETS 1",
		},
		{
			sql:  "CREATE TABLE t (a INT, b INT) PARTITION BY RANGE (a, b) (PARTITION p1 VALUES LESS THAN ('10', '20'), PARTITION p2 VALUES [('10', '20'), ('30', '40')))",
			want: "CREATE TABLE t (a INT, b INT) PARTITION BY RANGE (a, b) (PARTITION p1 VALUES LESS THAN ('10', '20'), PARTITION p2 VALUES [('10', '20'), ('30', '40')))",
		},
		{
			sql:  "SELECT bitmap, percentile(x, 0.5) FROM t",
			want: "SELECT `bitmap`, PERCENTILE(x, 0.5) FROM t",
		},
		{
			sql:  "SELECT CAST(x AS BITMAP) FROM t",
			want: "SELECT CAST(x AS BITMAP) FROM t",
		},
		{
			sql:  "CREATE TABLE t (dt DATE) PARTITION BY RANGE (dt) (PARTITION p1 VALUES LESS THAN ('2026-02-01'))",
			want: "CREATE TABLE t (dt DATE) PARTITION BY RANGE (dt) (PARTITION p1 VALUES LESS THAN ('2026-02-01'))",
		},
	}
	for _, tt := range tests {
		e, err := d.ParseOne(tt.sql, nil)
		if err != nil {
			t.Errorf("%s: %v", tt.sql, err)
			continue
		}
		got, err := e.SQL("starrocks", nil)
		if err != nil || got != tt.want {
			t.Errorf("%s:\n got %q %v\nwant %q", tt.sql, got, err, tt.want)
		}
	}
}
