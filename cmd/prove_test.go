package cmd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/stretchr/testify/require"
)

// proofRepo creates an empty repository, and returns functions that write files to it and run git in it.
func proofRepo(t *testing.T) (write func(files map[string]string), runGit func(args ...string), repo string) {
	t.Helper()
	repo = t.TempDir()
	write = func(files map[string]string) {
		for name, content := range files {
			file := filepath.Join(repo, name)
			require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
			require.NoError(t, os.WriteFile(file, []byte(content), 0o644))
		}
	}
	runGit = func(args ...string) {
		out, err := exec.CommandContext(t.Context(), "git", append([]string{"-C", repo, "-c", "user.name=Test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"}, args...)...).CombinedOutput()
		require.NoError(t, err, string(out))
	}
	runGit("init", "-q", "-b", "main")
	return write, runGit, repo
}

func TestProveChanges(t *testing.T) {
	t.Parallel()

	write, runGit, repo := proofRepo(t)
	sql := func(name, settings, query string) string {
		return "/* @bruin\nname: " + name + "\ntype: duckdb.sql\n" + settings + "\n@bruin */\n" + query
	}
	const (
		merge = "materialization: {type: table, strategy: merge}\ncolumns:\n  - {name: id, type: int, primary_key: true}\n  - {name: total, type: int, update_on_merge: true}"
		table = "materialization: {type: table}"
	)

	write(map[string]string{
		"shop/pipeline.yml":          "name: shop\ndefault_connections: {duckdb: local}\n",
		"shop/assets/orders.sql":     sql("stg.orders", table, "SELECT id, customer, amount, amount * 0.2 AS tax FROM raw.orders"),
		"shop/assets/tidied.sql":     sql("stg.tidied", table, "SELECT a.id FROM raw.things AS a WHERE a.id > 1 AND a.x = 2"),
		"shop/assets/count.sql":      sql("mart.count", "depends: [stg.orders]", "SELECT customer, COUNT(*) AS n FROM stg.orders GROUP BY 1"),
		"shop/assets/tax.sql":        sql("mart.tax", "", "SELECT customer, SUM(tax) AS tax, SUM(amount) AS amount FROM stg.orders GROUP BY 1"),
		"shop/assets/taxed.sql":      sql("mart.taxed", "", "SELECT id FROM stg.orders WHERE tax > 10"),
		"shop/assets/running.sql":    sql("mart.running", merge+"\n  - {name: last, type: int, update_on_merge: true}", "SELECT o.id, o.amount AS total, r.total AS last FROM raw.payments o LEFT JOIN {{ this }} r ON r.id = o.id"),
		"shop/assets/keyed.sql":      sql("mart.keyed", merge, "SELECT id, amount AS total FROM raw.payments"),
		"shop/assets/stored.sql":     sql("mart.stored", table, "SELECT id FROM raw.payments"),
		"shop/assets/refresh.sql":    sql("mart.refresh", table, "SELECT id, 1 AS v FROM raw.payments {% if full_refresh %} WHERE id > 1 {% endif %}"),
		"shop/assets/described.sql":  sql("mart.described", table, "SELECT id FROM raw.payments"),
		"shop/assets/untouched.sql":  sql("mart.untouched", table, "SELECT id FROM raw.payments"),
		"shop/assets/score.py":       "\"\"\" @bruin\nname: ml.score\ntype: python\ndepends: [stg.orders]\n@bruin \"\"\"\nprint(1)\n",
		"shop/assets/independent.py": "\"\"\" @bruin\nname: ml.independent\ntype: python\n@bruin \"\"\"\nprint(1)\n",
		"shop/assets/indirect.sql":   sql("mart.indirect", "depends: [stg.orders]", "SELECT id FROM raw.written_by_orders"),
		"shop/assets/hooked.sql":     sql("mart.hooked", "hooks: {post: [{query: \"DELETE FROM mart.hooked WHERE id IN (SELECT id FROM stg.orders WHERE tax > 1)\"}]}", "SELECT id FROM stg.orders"),
		"lib/shared.py":              "x = 1\n",
	})
	runGit("add", ".")
	runGit("commit", "-qm", "base")
	runGit("checkout", "-qb", "feature")
	write(map[string]string{
		"shop/assets/orders.sql": sql("stg.orders", table, "SELECT id, customer, amount, amount * 0.25 AS tax FROM raw.orders"),
		"shop/assets/tidied.sql": sql("stg.tidied", table, "-- tidier\nSELECT things.id\nFROM raw.things\nWHERE things.x = 2 AND things.id > 1"),
	})
	runGit("commit", "-qam", "change")
	// The rest is not committed.
	write(map[string]string{
		"shop/assets/running.sql":   sql("mart.running", merge+"\n  - {name: last, type: int, update_on_merge: true}", "SELECT o.id, o.amount + 1 AS total, r.total AS last FROM raw.payments o LEFT JOIN {{ this }} r ON r.id = o.id"),
		"shop/assets/keyed.sql":     sql("mart.keyed", merge, "SELECT id + 1 AS id, amount AS total FROM raw.payments"),
		"shop/assets/stored.sql":    sql("mart.stored", merge, "SELECT id FROM raw.payments"),
		"shop/assets/refresh.sql":   sql("mart.refresh", table, "SELECT id, 1 AS v FROM raw.payments {% if full_refresh %} WHERE id > 2 {% endif %}"),
		"shop/assets/described.sql": sql("mart.described", table+"\ndescription: Payments\nowner: a@example.com", "SELECT id FROM raw.payments"),
		"shop/assets/added.sql":     sql("mart.added", "", "SELECT 1 AS a"),
		"lib/shared.py":             "x = 2\n",
	})

	report, err := proveChanges(t.Context(), repo, "", defaultStartDate, defaultEndDate, nil)
	require.NoError(t, err)

	type result struct {
		verdict sqlparser.QueryVerdict
		rows    bool
		changed []string
		edited  bool
	}
	got := map[string]result{}
	for _, a := range report.Assets {
		got[a.Name] = result{a.Verdict, a.RowsChanged, a.Changed, a.Edited}
	}
	require.Equal(t, map[string]result{
		"stg.orders":    {sqlparser.QueryChanged, false, []string{"tax"}, true},
		"stg.tidied":    {sqlparser.QueryEquivalent, false, nil, true},
		"mart.count":    {sqlparser.QueryEquivalent, false, nil, false},
		"mart.tax":      {sqlparser.QueryChanged, false, []string{"tax"}, false},
		"mart.taxed":    {sqlparser.QueryChanged, true, nil, false},
		"mart.running":  {sqlparser.QueryChanged, false, []string{"last", "total"}, true}, // reads its own total
		"mart.keyed":    {sqlparser.QueryChanged, true, nil, true},
		"mart.stored":   {sqlparser.QueryChanged, true, nil, true},
		"mart.refresh":  {sqlparser.QueryChanged, true, nil, true}, // only in a full refresh
		"mart.added":    {proveAdded, false, nil, true},
		"mart.indirect": {sqlparser.QueryUnknown, false, nil, false},
		"mart.hooked":   {sqlparser.QueryUnknown, false, nil, false},
		"ml.score":      {sqlparser.QueryUnknown, false, nil, false},
	}, got)
	reasons := map[string][]sqlparser.RowChange{}
	for _, a := range report.Assets {
		if a.RowsExplained {
			reasons[a.Name] = a.RowChanges
		}
	}
	require.Equal(t, map[string][]sqlparser.RowChange{
		"mart.taxed":   {{Kind: "source", Detail: "reads stg.orders, where these columns change: tax"}},
		"mart.refresh": {{Kind: "filter", Detail: "WHERE id > 2 was id > 1"}},
	}, reasons)
	require.Equal(t, 16, report.Compared)
	require.Equal(t, []string{"lib/shared.py"}, report.OtherFiles)
}

func TestProveChangesReadsSchemas(t *testing.T) {
	t.Parallel()

	write, runGit, repo := proofRepo(t)
	asset := func(name, strategy, query string) string {
		return "/* @bruin\nname: " + name + "\ntype: duckdb.sql\nmaterialization: {type: table" + strategy + "}\n@bruin */\n" + query
	}
	write(map[string]string{
		"shop/pipeline.yml":         "name: shop\ndefault_connections: {duckdb: local}\n",
		"shop/assets/base.sql":      asset("stg.base", "", "SELECT b, a FROM raw.base"),
		"shop/assets/built.sql":     asset("mart.built", "", "SELECT * FROM stg.base"),
		"shop/assets/read.sql":      asset("mart.read", "", "SELECT * FROM raw.orders"),
		"shop/assets/missing.sql":   asset("mart.missing", "", "SELECT * FROM raw.missing"),
		"shop/assets/failing.sql":   asset("mart.failing", "", "SELECT * FROM raw.failing"),
		"shop/assets/fewer.sql":     asset("mart.fewer", "", "SELECT a FROM stg.base"),
		"shop/assets/appended.sql":  asset("mart.appended", ", strategy: append", "SELECT a FROM stg.base"),
		"shop/assets/after.sql":     asset("mart.after", "", "SELECT a FROM mart.fewer WHERE a < 9"),
		"shop/assets/untouched.sql": asset("mart.untouched", "", "SELECT * FROM raw.unrelated"),
	})
	runGit("add", ".")
	runGit("commit", "-qm", "base")
	write(map[string]string{
		"shop/assets/built.sql":    asset("mart.built", "", "SELECT b, a FROM stg.base"),
		"shop/assets/read.sql":     asset("mart.read", "", "SELECT id, amount FROM raw.orders"),
		"shop/assets/missing.sql":  asset("mart.missing", "", "SELECT id FROM raw.missing"),
		"shop/assets/failing.sql":  asset("mart.failing", "", "SELECT id FROM raw.failing"),
		"shop/assets/fewer.sql":    asset("mart.fewer", "", "SELECT a FROM stg.base WHERE a > 1"),
		"shop/assets/appended.sql": asset("mart.appended", ", strategy: append", "SELECT a FROM stg.base WHERE a > 1"),
	})

	var mu sync.Mutex
	var read []string
	fetch := func(_ context.Context, connection, table string) ([]sqlparser.Column, error) {
		mu.Lock()
		defer mu.Unlock()
		read = append(read, connection+" "+table)
		switch table {
		case "raw.orders":
			return []sqlparser.Column{{Name: "id", Type: "INTEGER"}, {Name: "amount", Type: "INTEGER"}}, nil
		case "raw.failing":
			return nil, errors.New("no access")
		default:
			return nil, nil
		}
	}
	verdicts := func(report *proveReport) map[string]string {
		out := map[string]string{}
		for _, a := range report.Assets {
			out[a.Name] = strings.TrimSpace(string(a.Verdict) + " " + string(a.RowsOnly))
		}
		return out
	}

	report, err := proveChanges(t.Context(), repo, "", defaultStartDate, defaultEndDate, fetch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"mart.built":    "equivalent", // the columns of stg.base are in its SQL
		"mart.read":     "equivalent",
		"mart.missing":  "changed",
		"mart.failing":  "changed",
		"mart.fewer":    "changed removed",
		"mart.after":    "changed removed",
		"mart.appended": "changed", // the rows of earlier runs stay
	}, verdicts(report))
	require.Equal(t, []unreadTable{{"raw.failing", "no access"}, {"raw.missing", "it does not exist"}}, report.UnreadTables)
	require.ElementsMatch(t, []string{"local raw.orders", "local raw.missing", "local raw.failing", "local raw.base"}, read)

	report, err = proveChanges(t.Context(), repo, "", defaultStartDate, defaultEndDate, nil)
	require.NoError(t, err)
	require.Equal(t, "equivalent", verdicts(report)["mart.built"])
	require.Equal(t, "changed", verdicts(report)["mart.read"])
}

func TestProveChangesFollowsScripts(t *testing.T) {
	t.Parallel()

	write, runGit, repo := proofRepo(t)
	asset := func(name, settings, query string) string {
		return "/* @bruin\nname: " + name + "\ntype: ms.sql\n" + settings + "\n@bruin */\n" + query
	}
	const table = "materialization: {type: table}"
	procedure := func(rate string) string {
		return asset("load.orders", "", `CREATE OR ALTER PROCEDURE dbo.load_orders @day DATE AS BEGIN
			SELECT id, customer, amount, amount * `+rate+` AS tax INTO #orders FROM raw.orders WHERE day = @day;
			DELETE FROM mart.orders WHERE day = @day;
			INSERT INTO mart.orders (id, day, tax) SELECT id, @day, tax FROM #orders;
			INSERT INTO mart.customers (customer, orders) SELECT customer, COUNT(*) FROM #orders GROUP BY customer;
		END`)
	}
	write(map[string]string{
		"shop/pipeline.yml":        "name: shop\ndefault_connections: {mssql: local}\n",
		"shop/assets/load.sql":     procedure("0.2"),
		"shop/assets/tax.sql":      asset("report.tax", table, "SELECT day, SUM(tax) AS total FROM mart.orders GROUP BY day"),
		"shop/assets/days.sql":     asset("report.days", table, "SELECT day, COUNT(*) AS orders FROM mart.orders GROUP BY day"),
		"shop/assets/declared.sql": asset("report.declared", table+"\ndepends: [load.orders]", "SELECT customer FROM mart.customers"),
		"shop/assets/opaque.sql":   asset("load.legacy", "", "EXEC dbo.legacy"),
	})
	runGit("add", ".")
	runGit("commit", "-qm", "base")
	write(map[string]string{"shop/assets/load.sql": strings.ReplaceAll(procedure("0.25"), "mart.orders", "mart.Orders")})

	report, err := proveChanges(t.Context(), repo, "", defaultStartDate, defaultEndDate, nil)
	require.NoError(t, err)
	got := map[string]string{}
	for _, a := range report.Assets {
		got[a.Name] = string(a.Verdict) + " " + strings.Join(a.Changed, ",")
		for _, table := range a.Tables {
			got[a.Name+" > "+table.Name] = string(table.Verdict) + " " + strings.Join(table.Changed, ",")
		}
	}
	require.Equal(t, map[string]string{
		"load.orders":                  "changed tax",
		"load.orders > mart.Orders":    "changed tax",
		"load.orders > mart.customers": "equivalent ",
		"report.tax":                   "changed total",
		"report.days":                  "equivalent ",
	}, got)
	require.Len(t, report.Hidden, 1)
	require.Equal(t, "load.legacy", report.Hidden[0].Asset)
}

// Settings and strategies decide where the result of a query ends up.
func TestProveChangesFollowsStorage(t *testing.T) {
	t.Parallel()

	write, runGit, repo := proofRepo(t)
	asset := func(name, kind, settings, query string) string {
		return "/* @bruin\nname: " + name + "\ntype: " + kind + "\n" + settings + "\n@bruin */\n" + query
	}
	const (
		table  = "materialization: {type: table}"
		insert = "materialization: {type: table, strategy: truncate+insert}"
		typed  = table + "\ncolumns:\n"
		hook   = "hooks: {post: [{query: \"DELETE FROM mart.hooked WHERE tax > 1\"}]}"
	)
	files := map[string]string{
		"shop/pipeline.yml":        "name: shop\ndefault_connections: {mssql: local, duckdb: local}\n",
		"shop/assets/scale.sql":    asset("mart.scale", "ms.sql", typed+"  - {name: id, type: int}\n  - {name: Tax, type: decimal, precision: 10, scale: 2}", "SELECT id, tax FROM raw.a"),
		"shop/assets/scaled.sql":   asset("mart.scaled", "ms.sql", table, "SELECT r.TAX FROM mart.scale AS r"),
		"shop/assets/starred.sql":  asset("mart.starred", "ms.sql", table, "SELECT * FROM mart.scale"),
		"shop/assets/unscaled.sql": asset("mart.unscaled", "ms.sql", table, "SELECT r.id FROM mart.scale AS r"),
		"shop/assets/ordered.sql":  asset("mart.ordered", "ms.sql", typed+"  - {name: a, type: int}\n  - {name: b, type: int}", "SELECT b, a FROM raw.a"),
		"shop/assets/reads.sql":    asset("mart.reads", "ms.sql", table, "SELECT * FROM mart.ordered"),
		"shop/assets/lists.sql":    asset("mart.lists", "ms.sql", table, "SELECT * FROM mart.ordered"),
		"shop/assets/fewer.sql":    asset("mart.fewer", "ms.sql", typed+"  - {name: a, type: int}\n  - {name: b, type: int}", "SELECT b, a FROM raw.src"),
		"shop/assets/declared.sql": asset("mart.declared", "ms.sql", typed+"  - {name: a, type: int}\n  - {name: b, type: int}", "SELECT 1 AS a, 2 AS b"),
		"shop/assets/refilled.sql": asset("mart.refilled", "ms.sql", insert+"\ncolumns:\n  - {name: a, type: int}\n  - {name: b, type: int}", "SELECT 1 AS a, 2 AS b"),
		"shop/assets/selected.sql": asset("mart.selected", "ms.sql", typed+"  - {name: a, type: int}\n  - {name: b, type: int}", "SELECT a, b FROM raw.a"),
		"shop/assets/value.sql":    asset("mart.value", "ms.sql", typed+"  - {name: a, type: int}\n  - {name: b, type: int}", "SELECT a, b FROM raw.a"),
		"shop/assets/inserted.sql": asset("mart.inserted", "duckdb.sql", insert, "SELECT a, b FROM raw.a"),
		"shop/assets/replaced.sql": asset("mart.replaced", "duckdb.sql", table, "SELECT a, b FROM raw.a"),
		"shop/assets/last.sql":     asset("mart.last", "duckdb.sql", insert, "SELECT a, b FROM raw.a"),
		"shop/assets/checked.sql":  asset("raw.checked", "duckdb.sql", "", "SELECT id FROM raw.other"),
		"shop/assets/star.sql":     asset("mart.star", "duckdb.sql", table, "SELECT * FROM raw.checked"),
		"shop/assets/hooked.sql":   asset("mart.hooked", "duckdb.sql", hook, "CREATE OR REPLACE TABLE mart.hooked AS SELECT id, tax FROM raw.a; SELECT 1"),
		"shop/assets/count.sql":    asset("mart.count", "duckdb.sql", table, "SELECT COUNT(*) AS n FROM mart.hooked"),
	}
	const links = 14
	for i := range links { // each one reads the next, which comes later
		files[fmt.Sprintf("shop/assets/link%02d.sql", i)] = asset(fmt.Sprintf("chain.link%02d", i), "duckdb.sql", table, fmt.Sprintf("SELECT id, v FROM chain.link%02d", i+1))
	}
	write(files)
	runGit("add", ".")
	runGit("commit", "-qm", "base")
	edit := func(file, old, replacement string) {
		file = "shop/assets/" + file + ".sql"
		require.Contains(t, files[file], old)
		write(map[string]string{file: strings.Replace(files[file], old, replacement, 1)})
	}
	edit("scale", "scale: 2", "scale: 0")
	edit("declared", "{name: a, type: int}\n  - {name: b, type: int}", "{name: b, type: int}\n  - {name: a, type: int}")
	edit("reads", "SELECT *", "SELECT b, a")
	edit("lists", "SELECT *", "SELECT a, b")
	edit("fewer", "SELECT b, a FROM raw.src", "SELECT a, b FROM raw.src WHERE a > 0")
	edit("refilled", "{name: a, type: int}\n  - {name: b, type: int}", "{name: b, type: int}\n  - {name: a, type: int}")
	edit("selected", "SELECT a, b", "SELECT b, a")
	edit("value", "SELECT a, b", "SELECT a, b + 1 AS b")
	edit("inserted", "SELECT a, b", "SELECT b, a")
	edit("replaced", "SELECT a, b", "SELECT b, a")
	edit("last", "SELECT a, b", "SELECT a, b, c")
	edit("star", "SELECT *", "SELECT id")
	edit("hooked", "tax FROM", "tax + 1 AS tax FROM")
	edit(fmt.Sprintf("link%02d", links-1), "SELECT id, v", "SELECT id, v + 1 AS v")

	report, err := proveChanges(t.Context(), repo, "", defaultStartDate, defaultEndDate, nil)
	require.NoError(t, err)
	got := map[string]string{}
	for _, a := range report.Assets {
		switch {
		case a.RowsChanged:
			require.Empty(t, a.RowsOnly, a.Name)
			got[a.Name] = "rows"
		case a.Verdict == sqlparser.QueryChanged:
			got[a.Name] = strings.Join(append(append(a.Changed, a.Added...), a.Removed...), ",")
		default:
			got[a.Name] = string(a.Verdict)
		}
	}
	want := map[string]string{
		"mart.scale":    "Tax",
		"mart.scaled":   "tax",
		"mart.starred":  "rows",
		"mart.unscaled": "equivalent",
		"mart.reads":    "", // only the order of its columns
		"mart.lists":    "equivalent",
		"mart.fewer":    "rows",
		"mart.declared": "rows",
		"mart.refilled": "rows",
		"mart.selected": "rows",
		"mart.value":    "b",
		"mart.inserted": "rows",
		"mart.replaced": "", // only the order of its columns
		"mart.last":     "c",
		"mart.star":     "id,other columns of raw.checked",
		"mart.hooked":   "unknown",
		"mart.count":    "rows",
	}
	for i := range links {
		want[fmt.Sprintf("chain.link%02d", i)] = "v"
	}
	require.Equal(t, want, got)
}
