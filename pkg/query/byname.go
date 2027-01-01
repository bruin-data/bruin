package query

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlengine"
	"github.com/bruin-data/bruin/pkg/sqlparser"
)

// Modifier rewrites a query's table names for a dev run (devenv.DevEnvQueryModifier).
type Modifier interface {
	Modify(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset, q *Query) (*Query, error)
}

// CheckByName is the by-name check (4d) on the query as the run executes it, with a dev run's table names.
// It returns the names to insert by, or nil to insert by position.
func CheckByName(ctx context.Context, writer any, extractor AssetCloner, dev Modifier, p *pipeline.Pipeline, t *pipeline.Asset, connName, rawQuery string) ([]string, error) {
	devNames := func(ctx context.Context, a *pipeline.Asset, q string) (string, error) {
		if dev == nil {
			return q, nil
		}
		m, err := dev.Modify(ctx, p, a, &Query{Query: q})
		if err != nil {
			return "", err
		}
		return m.Query, nil
	}
	render := AssetRenderer(extractor, p)
	up := byname.Upstreams{Pipeline: p, Render: func(ctx context.Context, a *pipeline.Asset) (string, error) {
		q, err := render(ctx, a)
		if err != nil {
			return "", err
		}
		return devNames(ctx, a, q)
	}}
	w, _ := writer.(io.Writer)
	return byname.Check(ctx, w, up, connName, t, func(ctx context.Context) (string, error) { return devNames(ctx, t, rawQuery) })
}

// EvolveTable runs the ALTER statements the last check found for the asset, each through the dev rewrite: it adds
// the query's new columns, drops NOT NULL from the columns the query leaves out, then widens column types.
func EvolveTable(ctx context.Context, dev Modifier, p *pipeline.Pipeline, t *pipeline.Asset, connName string, run func(context.Context, *Query) error) error {
	c := byname.CacheFromContext(ctx)
	adds, err := byname.AddColumns(c, connName, t)
	if err != nil {
		return err
	}
	relaxes, err := byname.RelaxColumns(c, connName, t)
	if err != nil {
		return err
	}
	widens, err := byname.WidenColumns(c, connName, t)
	if err != nil {
		return err
	}
	fields, changer := byname.StructFieldChanges(c, connName, t)
	if len(adds) == 0 && len(relaxes) == 0 && len(widens) == 0 && len(fields) == 0 {
		return nil
	}
	for _, step := range []struct {
		stmts []string
		what  string
	}{
		{adds, "adding the query's new columns to the table"},
		{relaxes, "dropping NOT NULL from the columns the query leaves out"},
		{widens, "widening the table's columns to the query's types"},
	} {
		for _, s := range step.stmts {
			q := &Query{Query: s}
			if dev != nil {
				if q, err = dev.Modify(ctx, p, t, q); err != nil {
					return err
				}
			}
			if err := run(ctx, q); err != nil {
				return fmt.Errorf("%s: %w", step.what, err)
			}
		}
	}
	if len(fields) > 0 {
		table, err := DevTable(ctx, dev, p, t)
		if err != nil {
			return err
		}
		if err := changer.ChangeStructFields(ctx, table, fields); err != nil {
			return fmt.Errorf("changing the table's struct fields to the query's: %w", err)
		}
	}
	c.Forget(t.Name) // later reads see the new columns and types
	return nil
}

// DevTable is the asset's table as a dev run names it, for a change made with the platform's API rather than SQL.
func DevTable(ctx context.Context, dev Modifier, p *pipeline.Pipeline, t *pipeline.Asset) (string, error) {
	if dev == nil {
		return t.Name, nil
	}
	dialect, err := sqlparser.AssetTypeToDialect(t.Type)
	if err != nil {
		return "", err
	}
	q, err := dev.Modify(ctx, p, t, &Query{Query: "ALTER TABLE " + t.Name + " ADD COLUMN bruin_dev_name INT64"})
	if err != nil {
		return "", err
	}
	return byname.AlterTable(q.Query, dialect)
}

// RunSchemaChange runs an ALTER that StarRocks and Doris may finish as a background job, and waits for that job, as
// ingestr does. It reads the table's latest column change job, newest by orderBy: one that wasn't there before the
// ALTER is this one, and none means the ALTER finished inside it (fast or light schema change).
func RunSchemaChange(ctx context.Context, run func(context.Context, *Query) error, sel func(context.Context, *Query) (*QueryResult, error), dialect, orderBy string, q *Query) error {
	show, err := schemaChangeShow(q.Query, dialect, orderBy)
	if err != nil {
		return err
	}
	latest := func() (map[string]string, error) {
		res, err := sel(ctx, &Query{Query: show})
		if err != nil || res == nil || len(res.Rows) == 0 {
			return nil, err
		}
		job := make(map[string]string, len(res.Columns))
		for i, name := range res.Columns {
			if i < len(res.Rows[0]) {
				job[name] = fmt.Sprint(res.Rows[0][i])
			}
		}
		return job, nil
	}
	prior, err := latest()
	if err != nil {
		return fmt.Errorf("failed to read the table's schema changes: %w", err)
	}
	if err := run(ctx, q); err != nil {
		return err
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		job, err := latest()
		if err != nil {
			return fmt.Errorf("failed to read the table's schema change: %w", err)
		}
		if job == nil || prior != nil && job["JobId"] == prior["JobId"] {
			return nil
		}
		switch job["State"] {
		case "FINISHED":
			return nil
		case "CANCELLED":
			return fmt.Errorf("the schema change adding the new columns was cancelled: %s", job["Msg"])
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for the schema change adding the new columns: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// DescribeQueryColumns reads a query's output columns and types with Spark SQL's DESCRIBE QUERY, which doesn't run
// it, through the client's Select: each row is its col_name and data_type.
func DescribeQueryColumns(ctx context.Context, sel func(context.Context, *Query) ([][]interface{}, error), q string) ([]sqlparser.Column, error) {
	rows, err := sel(ctx, &Query{Query: "DESCRIBE QUERY " + strings.TrimSuffix(strings.TrimSpace(q), ";")})
	if err != nil {
		return nil, fmt.Errorf("failed to describe the query's columns: %w", err)
	}
	cols := make([]sqlparser.Column, 0, len(rows))
	for _, row := range rows {
		if len(row) < 2 {
			return nil, fmt.Errorf("failed to describe the query's columns: got %d values in a row, want col_name and data_type", len(row))
		}
		name, _ := row[0].(string)
		typ, _ := row[1].(string)
		cols = append(cols, sqlparser.Column{Name: name, Type: typ})
	}
	return cols, nil
}

// schemaChangeShow reads the latest column change job of the table the ALTER changes, as it runs after a dev run's
// rename.
func schemaChangeShow(alter, dialect, orderBy string) (string, error) {
	db, table, err := byname.AlterTarget(alter, dialect)
	if err != nil {
		return "", fmt.Errorf("failed to read the table the new columns go to: %w", err)
	}
	from := ""
	if db != "" {
		quoted, err := byname.QuoteColumn(db, dialect)
		if err != nil {
			return "", err
		}
		from = " FROM " + quoted
	}
	name, err := sqlengine.LiteralString(table).SQL(dialect, nil)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("SHOW ALTER TABLE COLUMN%s WHERE TableName = %s ORDER BY %s DESC LIMIT 1", from, name, orderBy), nil
}
