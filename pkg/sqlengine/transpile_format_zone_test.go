package sqlengine

import "testing"

func TestClickHouseFormatZone(t *testing.T) {
	t.Parallel()
	sql := "SELECT formatDateTime(TIMESTAMP '2024-03-03 01:02:03','%H:%i','Asia/Tokyo')"
	e, err := MustDialect("clickhouse").ParseOne(sql, nil)
	if err != nil {
		t.Fatal(err)
	}
	g := MustDialect("duckdb").NewGenerator(nil)
	got, err := g.Generate(e, true)
	want := "SELECT STRFTIME(TIMEZONE('Asia/Tokyo', TIMEZONE('UTC', CAST('2024-03-03 01:02:03' AS TIMESTAMP))), '%H:%M')"
	if err != nil || got != want || len(g.Warnings()) != 1 {
		t.Fatalf("got %s, warnings %v, error %v; want %s with a source zone warning", got, g.Warnings(), err, want)
	}
	if got := transpileOne(t, "clickhouse", "duckdb", "SELECT formatDateTime(now(), '%H:%i', 'UTC')"); got != "SELECT STRFTIME(TIMEZONE('UTC', NOW()), '%H:%M')" {
		t.Errorf("unexpected conversion of an instant: %s", got)
	}
}
