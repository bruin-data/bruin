package byname

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"golang.org/x/sync/singleflight"
)

// Fetcher reads a table's columns in table order; empty means the table does not exist.
type Fetcher func(ctx context.Context, connection, table string) ([]string, error)

// TypedFetcher reads a table's columns in table order with their types ("" when the client gives none).
type TypedFetcher func(ctx context.Context, connection, table string) ([]sqlparser.Column, error)

// requestTimeout bounds one read, including the database client's own retries, from when it gets its turn.
const requestTimeout = 30 * time.Second

// readsPerConnection is how many reads run at once on one connection; the others wait their turn, so a big
// pipeline's prefetch doesn't take every pooled connection at once.
const readsPerConnection = 8

// Cache holds the table columns read during one run: each table is read once, and concurrent
// callers wait for that read (as pkg/inference's result cache). Failed reads are not kept.
type Cache struct {
	fetch    TypedFetcher
	timeout  time.Duration
	mu       sync.Mutex
	entries  map[cacheKey][]sqlparser.Column
	inflight singleflight.Group
	// turns holds, per connection, a slot for each read running on it (readsPerConnection).
	turns map[string]chan struct{}
	// versions counts the Forgets per table name: a read started before one is neither joined nor stored.
	versions map[string]int
	// Validating is set by bruin validate: a table another pipeline asset builds may not exist yet.
	Validating bool
	// Describe returns a query's output columns with their types from the database, without running it; for the
	// new columns the SQL can't type (schema evolution on). Nil, or an error, when the platform can't.
	Describe func(ctx context.Context, connection, query string) ([]sqlparser.Column, error)
	// AssetContext adds what Prefetch's read of an asset's table needs from the asset, such as Snowflake's QUERY_TAG.
	AssetContext func(ctx context.Context, p *pipeline.Pipeline, a *pipeline.Asset) context.Context
	// Adder finds the connection's ColumnAdder; nil, or a nil result, when its platform can't add columns.
	Adder func(connection string) ColumnAdder
	// added holds, per destination, the query's columns the table doesn't have yet, with their types ("" when
	// the SQL and the sources can't tell) (schema evolution on).
	added map[cacheKey][]sqlparser.Column
	// untyped is, per destination, why some of its new columns have no type (nil when all have one).
	untyped map[cacheKey]error
}

type cacheKey struct{ connection, table string }

func NewCache(fetch Fetcher) *Cache {
	return NewTypedCache(func(ctx context.Context, connection, table string) ([]sqlparser.Column, error) {
		names, err := fetch(ctx, connection, table)
		if err != nil {
			return nil, err
		}
		cols := make([]sqlparser.Column, len(names))
		for i, n := range names {
			cols[i] = sqlparser.Column{Name: n}
		}
		return cols, nil
	})
}

// NewTypedCache is NewCache for a client that also reads the columns' types, from the same request.
func NewTypedCache(fetch TypedFetcher) *Cache {
	return &Cache{fetch: fetch, timeout: requestTimeout, entries: map[cacheKey][]sqlparser.Column{}, versions: map[string]int{}, turns: map[string]chan struct{}{}}
}

// Prefetch starts reading all the tables at once and returns without waiting.
func (c *Cache) Prefetch(ctx context.Context, connection string, tables []string) {
	for _, t := range tables {
		if t != "" {
			c.read(ctx, connection, t)
		}
	}
}

// Columns returns the table's column names, waiting for a read in flight or reading it now.
func (c *Cache) Columns(ctx context.Context, connection, table string) ([]string, error) {
	cols, err := c.Schema(ctx, connection, table)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(cols))
	for i, col := range cols {
		names[i] = col.Name
	}
	return names, nil
}

// Schema is Columns with each column's type ("" when the client gives none).
func (c *Cache) Schema(ctx context.Context, connection, table string) ([]sqlparser.Column, error) {
	k := cacheKey{connection, table}
	c.mu.Lock()
	cols, ok := c.entries[k]
	c.mu.Unlock()
	if ok {
		return cols, nil
	}
	select {
	case r := <-c.read(ctx, connection, table):
		cols, _ := r.Val.([]sqlparser.Column)
		return cols, r.Err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// read starts the table's read, or joins the one in flight for the table's current version. It is
// detached from the caller's context, so one asset's cancel or timeout can't fail the read for the others.
func (c *Cache) read(ctx context.Context, connection, table string) <-chan singleflight.Result {
	k := cacheKey{connection, table}
	c.mu.Lock()
	version := c.versions[lastPart(table)]
	c.mu.Unlock()
	fetchCtx := context.WithoutCancel(ctx)
	key := fmt.Sprintf("%s\x00%s\x00%d", connection, table, version)
	return c.inflight.DoChan(key, func() (any, error) {
		// A read that finished just before this flight started may have stored the table already.
		c.mu.Lock()
		cols, ok := c.entries[k]
		c.mu.Unlock()
		if ok {
			return cols, nil
		}
		turn := c.turn(connection)
		turn <- struct{}{}
		defer func() { <-turn }()
		reqCtx, cancel := context.WithTimeout(fetchCtx, c.timeout)
		defer cancel()
		cols, err := c.fetch(reqCtx, connection, table)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		if c.versions[lastPart(table)] == version {
			c.entries[k] = cols
		}
		c.mu.Unlock()
		return cols, nil
	})
}

// turn is the connection's slots for running reads.
func (c *Cache) turn(connection string) chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.turns[connection]
	if !ok {
		t = make(chan struct{}, readsPerConnection)
		c.turns[connection] = t
	}
	return t
}

func (c *Cache) setNewColumns(connection, table string, cols []sqlparser.Column, untyped *ProblemError) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.added == nil {
		c.added, c.untyped = map[cacheKey][]sqlparser.Column{}, map[cacheKey]error{}
	}
	k := cacheKey{connection, table}
	delete(c.untyped, k)
	if untyped != nil {
		c.untyped[k] = untyped
	}
	if len(cols) == 0 {
		delete(c.added, k)
		return
	}
	c.added[k] = cols
}

// NewColumns returns the query's columns the asset's table doesn't have, with their types, as the last check found
// them, and why some have no type (nil when all have one).
func (c *Cache) NewColumns(connection, table string) ([]sqlparser.Column, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := cacheKey{connection, table}
	return c.added[k], c.untyped[k]
}

// Forget drops a table after an asset wrote it, under every spelling (t, main.t, db.main.t) and
// connection, so it is read again; other tables with the same last name part are just read again too.
func (c *Cache) Forget(table string) {
	name := lastPart(table)
	c.mu.Lock()
	c.versions[name]++
	for k := range c.entries {
		if lastPart(k.table) == name {
			delete(c.entries, k)
		}
	}
	c.mu.Unlock()
}

// lastPart is the table's own name without schema or database, e.g. "t" for "db.main.t".
func lastPart(table string) string {
	return strings.ToLower(table[strings.LastIndex(table, ".")+1:])
}

type cacheContextKey struct{}

func WithCache(ctx context.Context, c *Cache) context.Context {
	return context.WithValue(ctx, cacheContextKey{}, c)
}

func CacheFromContext(ctx context.Context) *Cache {
	c, _ := ctx.Value(cacheContextKey{}).(*Cache)
	return c
}

// Forget drops a table from the run's cache once an asset wrote it, so later readers see its new columns.
func Forget(ctx context.Context, table string) {
	if c := CacheFromContext(ctx); c != nil {
		c.Forget(table)
	}
}
