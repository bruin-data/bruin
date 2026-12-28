package sqlengine

import (
	"sync"
	"testing"
)

// TestRedshiftDataTypeConcurrent writes Redshift types from several goroutines at once. Comparing a
// user-defined type with the shared TEXT type hashes it, so its hash must be cached before any
// goroutine reads it; go test -race catches the data race otherwise.
func TestRedshiftDataTypeConcurrent(t *testing.T) {
	t.Parallel()
	d := MustDialect("redshift")
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Redshift does not parse a user-defined type name, but a transpile from another
			// dialect can bring one.
			for _, c := range []struct {
				e    *Expr
				want string
			}{
				{DataTypeBuild("my_type", nil, true, true), "my_type"},
				{DataTypeBuild("text", nil, false, true), "VARCHAR(MAX)"},
			} {
				if got, err := d.Generate(c.e, nil); err != nil || got != c.want {
					t.Errorf("got %s (%v), want %s", got, err, c.want)
				}
			}
		}()
	}
	wg.Wait()
}
