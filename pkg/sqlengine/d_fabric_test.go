package sqlengine

import "testing"

// TestFabricCTAS checks that Fabric writes CREATE TABLE ... AS SELECT back as CTAS, which Fabric
// Warehouse runs natively, and that the output parses back to itself.
func TestFabricCTAS(t *testing.T) {
	t.Parallel()
	cases := []struct{ sql, want string }{
		// T-SQL rewrote these as SELECT * INTO dbo.t FROM (...) AS temp.
		{"CREATE TABLE dbo.t AS SELECT a FROM dbo.s", "CREATE TABLE dbo.t AS SELECT a FROM dbo.s"},
		{"CREATE TABLE dbo.t AS SELECT a FROM dbo.s UNION ALL SELECT a FROM dbo.u", "CREATE TABLE dbo.t AS SELECT a FROM dbo.s UNION ALL SELECT a FROM dbo.u"},
		// The CTEs stay after AS.
		{"CREATE TABLE dbo.t AS WITH c AS (SELECT a FROM dbo.s) SELECT a FROM c", "CREATE TABLE dbo.t AS WITH c AS (SELECT a AS a FROM dbo.s) SELECT a FROM c"},
		// A temporary table keeps SELECT ... INTO.
		{"CREATE TABLE #t AS SELECT a FROM dbo.s", "SELECT * INTO #t FROM (SELECT a AS a FROM dbo.s) AS temp"},
		{"CREATE TABLE dbo.t (a VARCHAR)", "CREATE TABLE dbo.t (a VARCHAR(1))"},
	}
	d := MustDialect("fabric")
	for _, c := range cases {
		e, err := d.ParseOne(c.sql, nil)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		got, err := d.Generate(e, nil)
		if err != nil || got != c.want {
			t.Errorf("%s:\n got %s (%v)\nwant %s", c.sql, got, err, c.want)
			continue
		}
		if again, err := d.ParseOne(got, nil); err != nil {
			t.Errorf("%s: output does not parse: %v", got, err)
		} else if out, _ := d.Generate(again, nil); out != got {
			t.Errorf("%s: round trip gives %s", got, out)
		}
	}

	// T-SQL itself keeps the SELECT ... INTO rewrite.
	tsql := MustDialect("tsql")
	e, err := tsql.ParseOne("CREATE TABLE dbo.t AS SELECT a FROM dbo.s", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := tsql.Generate(e, nil); got != "SELECT * INTO dbo.t FROM (SELECT a AS a FROM dbo.s) AS temp" {
		t.Errorf("tsql CTAS: %s", got)
	}
}
