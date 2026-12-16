package duck

import (
	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
)

// An SCD2 upstream's columns are read from the SQL its full refresh creates the table with.
func init() { //nolint:gochecknoinits
	byname.RegisterTableSQL(pipeline.AssetTypeDuckDBQuery, func(a *pipeline.Asset, query string) (string, error) {
		return NewMaterializer(true).Render(a, query)
	})
}
