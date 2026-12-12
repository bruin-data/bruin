package sqlengine

import "testing"

func TestOpaqueCommandVerification(t *testing.T) {
	t.Parallel()
	d := MustDialect("bigquery")
	for _, query := range []string{"CREATE TABLE x AS SELEC id FROM raw.orders", "CREATE TABLE x AS"} {
		if _, err := d.Parse(query, nil); err == nil {
			t.Errorf("accepted broken query: %s", query)
		}
	}
	if _, err := d.Parse("CREATE TABLE x AS SELECT id FROM raw.orders", nil); err != nil {
		t.Fatal(err)
	}
	e, err := d.ParseOne("CREATE OR REPLACE STAGE s", nil)
	if err != nil || !e.IsA(KCommand) || e.MetaGet("unparsed") != true {
		t.Fatalf("expected command fallback, got %v: %v", e, err)
	}
	raise := ErrorLevelRaise
	if _, err := MustDialect("postgres").Generate(e, &GenerateOptions{Verify: true, UnsupportedLevel: &raise}); err == nil {
		t.Error("verified opaque command")
	}
}
