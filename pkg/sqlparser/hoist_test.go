package sqlparser

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/require"
)

func TestSQLParserSmoke(t *testing.T) {
	t.Parallel()

	parser := sharedSQLParser

	lineage, err := parser.ColumnLineage(
		"SELECT IF(col1 IS NOT NULL, 1, 0) AS x FROM t",
		"bigquery",
		Schema{"t": {"col1": "STRING"}},
	)
	require.NoError(t, err)
	require.Equal(
		t,
		[]ColumnLineage{
			{
				Name: "x",
				Upstream: []UpstreamColumn{
					{Column: "col1", Table: "t"},
				},
				Type: "INT",
			},
		},
		lineage.Columns,
	)
	require.Empty(t, lineage.Errors)

	tables, err := parser.UsedTables(
		"WITH base AS (SELECT * FROM raw.my_cte) SELECT * FROM base",
		"bigquery",
	)
	require.NoError(t, err)
	require.Equal(t, []string{"raw.my_cte"}, tables)
}

func TestSQLParser_HoistDeclares(t *testing.T) {
	t.Parallel()

	parser := sharedSQLParser

	t.Run("no declare is a no-op", func(t *testing.T) {
		t.Parallel()
		got, err := parser.HoistDeclares("SELECT 1; SELECT 2;", pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, "SELECT 1; SELECT 2;", got)
	})

	t.Run("already-ordered declare returns input verbatim", func(t *testing.T) {
		t.Parallel()
		in := "DECLARE x INT64;\nSELECT 1;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, in, got)
	})

	t.Run("declare after non-declare gets hoisted with original text preserved", func(t *testing.T) {
		t.Parallel()
		in := "SET x = 1;\nDECLARE y INT64;\nSELECT 1;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		// Each statement's original text is preserved verbatim — only order
		// and the ';\n' separator are rewritten.
		require.Equal(t, "DECLARE y INT64;\nSET x = 1;\nSELECT 1;", got)
	})

	t.Run("declare keyword inside string literal does not trigger reordering", func(t *testing.T) {
		t.Parallel()
		in := "SELECT 'declare bankruptcy' AS msg;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, in, got)
	})

	t.Run("semicolon inside string literal does not split", func(t *testing.T) {
		t.Parallel()
		in := "SET separator = ';';\nDECLARE y INT64;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, "DECLARE y INT64;\nSET separator = ';';", got)
	})

	t.Run("declare inside BEGIN..END block is not hoisted", func(t *testing.T) {
		t.Parallel()
		in := "SET x = 1;\nBEGIN\n  DECLARE y INT64;\n  SELECT y;\nEND;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, in, got)
	})

	t.Run("CASE..END inside BEGIN body does not leak DECLAREs", func(t *testing.T) {
		t.Parallel()
		// CASE shares its closing END token with BEGIN. Without per-construct
		// depth tracking, the CASE's END would prematurely close the BEGIN
		// block and the inner DECLARE would be hoisted out, breaking the
		// stored-procedure body.
		in := "SET x = 1;\nBEGIN\n  SELECT CASE WHEN x>0 THEN 'a' ELSE 'b' END;\n  DECLARE y INT64;\nEND;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, in, got)
	})

	t.Run("leading comment is preserved with its statement", func(t *testing.T) {
		t.Parallel()
		in := "SET x = 1;\n-- setup\nDECLARE y INT64;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, "-- setup\nDECLARE y INT64;\nSET x = 1;", got)
	})

	t.Run("array type syntax preserved verbatim", func(t *testing.T) {
		t.Parallel()
		// `array<STRING>` lower-case casing must survive — we slice the
		// original text rather than regenerating from the AST.
		in := "SET x = 1;\nDECLARE distinct_keys array<STRING>;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, "DECLARE distinct_keys array<STRING>;\nSET x = 1;", got)
	})

	t.Run("BEGIN TRANSACTION does not swallow following semicolons", func(t *testing.T) {
		t.Parallel()
		// `BEGIN TRANSACTION` emits a TK_BEGIN token without a matching
		// END (COMMIT/ROLLBACK don't produce TK_END). If we
		// blindly tracked it as a block, every ';' after it would be
		// classified as nested and the script would collapse into one
		// non-DECLARE slice.
		in := "DECLARE distinct_keys array<STRING>;\n" +
			"BEGIN TRANSACTION;\n" +
			"SELECT 1;\n" +
			"COMMIT TRANSACTION;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		// Already-ordered: input returned verbatim.
		require.Equal(t, in, got)
	})

	t.Run("hoist past BEGIN TRANSACTION", func(t *testing.T) {
		t.Parallel()
		// A DECLARE appearing after a BEGIN TRANSACTION must still be
		// recognized as top-level and hoisted to the front. Without the
		// BEGIN TRANSACTION lookahead, it would be wrongly treated as
		// nested inside the transaction "block" and skipped.
		in := "BEGIN TRANSACTION;\nSET x = 1;\nDECLARE y INT64;\nCOMMIT TRANSACTION;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(
			t,
			"DECLARE y INT64;\nBEGIN TRANSACTION;\nSET x = 1;\nCOMMIT TRANSACTION;",
			got,
		)
	})

	t.Run("non-ASCII text survives the round trip", func(t *testing.T) {
		t.Parallel()
		// Non-ASCII text must come back unchanged, not as 'é›ª' (UTF-8
		// read in a Windows code page, a bug of the old parser process).
		in := "SELECT 'pre; \u96ea' AS message;\nDECLARE y INT64;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, "DECLARE y INT64;\nSELECT 'pre; \u96ea' AS message;", got)
	})

	t.Run("unmapped asset type returns error and input unchanged", func(t *testing.T) {
		t.Parallel()
		in := "SET x = 1;\nDECLARE y INT64;"
		got, err := parser.HoistDeclares(in, pipeline.AssetTypePython)
		require.Error(t, err)
		require.Equal(t, in, got)
	})
}

func TestSQLParser_HoistDeclaresList(t *testing.T) {
	t.Parallel()

	parser := sharedSQLParser

	t.Run("no declare is a no-op", func(t *testing.T) {
		t.Parallel()
		in := []string{"SELECT 1", "SELECT 2"}
		got, err := parser.HoistDeclaresList(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, in, got)
	})

	t.Run("declare after non-declare gets hoisted while preserving text", func(t *testing.T) {
		t.Parallel()
		in := []string{"SET x = 1", "DECLARE y INT64", "SELECT 1"}
		got, err := parser.HoistDeclaresList(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, []string{"DECLARE y INT64", "SET x = 1", "SELECT 1"}, got)
	})

	t.Run("non-ASCII text survives the round trip", func(t *testing.T) {
		t.Parallel()
		in := []string{"SELECT 'pre; \u96ea' AS message", "DECLARE y INT64"}
		got, err := parser.HoistDeclaresList(in, pipeline.AssetTypeBigqueryQuery)
		require.NoError(t, err)
		require.Equal(t, []string{"DECLARE y INT64", "SELECT 'pre; \u96ea' AS message"}, got)
	})

	t.Run("unsupported asset preserves list", func(t *testing.T) {
		t.Parallel()
		in := []string{"SELECT 1", "DECLARE y INT64"}
		got, err := parser.HoistDeclaresList(in, pipeline.AssetTypePython)
		require.Error(t, err)
		require.Equal(t, in, got)
	})

	t.Run("empty lists retain nil or empty shape", func(t *testing.T) {
		t.Parallel()
		for _, in := range [][]string{nil, {}} {
			got, err := parser.HoistDeclaresList(in, pipeline.AssetTypeBigqueryQuery)
			require.NoError(t, err)
			require.Equal(t, in, got)
		}
	})
}

func TestSQLParser_HooksAcrossAssetTypes(t *testing.T) {
	t.Parallel()
	for assetType := range assetTypeDialectMap {
		t.Run(string(assetType), func(t *testing.T) {
			t.Parallel()
			hooks := pipeline.Hooks{
				Pre:  []pipeline.Hook{{Query: "SELECT 17"}},
				Post: []pipeline.Hook{{Query: "DECLARE last_var INT"}, {Query: "SELECT 42"}},
			}
			got := pipeline.WrapHooks("DECLARE first_var INT;\nSELECT 29", hooks, sharedSQLParser, assetType)
			want := "SELECT 17;\nDECLARE first_var INT;\nSELECT 29;\nDECLARE last_var INT;\nSELECT 42;"
			if assetTypeDialectMap[assetType] == "bigquery" {
				want = "DECLARE first_var INT;\nDECLARE last_var INT;\nSELECT 17;\nSELECT 29;\nSELECT 42;"
			}
			require.Equal(t, want, got)
		})
	}
}

func TestSQLParser_HoistingStartsLazilyAndPreservesErrors(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dir, err := filepath.Rel(os.TempDir(), filepath.Join(root, "parser"))
	require.NoError(t, err)
	parser := newSQLParserInternal(dir, false, 10000)
	t.Cleanup(func() { require.NoError(t, parser.Close()) })
	hooks := pipeline.Hooks{Pre: []pipeline.Hook{{Query: "SELECT 17"}}}
	require.Equal(t, "SELECT 17;\nSELECT 29;", pipeline.WrapHooks("SELECT 29", hooks, parser, pipeline.AssetTypeBigqueryQuery))
	require.False(t, parser.started)
	files, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Empty(t, files, "constructing an unused hoister must not extract embedded files")
	got, err := parser.HoistDeclaresList([]string{"SELECT 17", "DECLARE x INT64"}, pipeline.AssetTypeBigqueryQuery)
	require.NoError(t, err)
	require.Equal(t, []string{"DECLARE x INT64", "SELECT 17"}, got)
	require.True(t, parser.started)
	// The parser runs in-process and never extracts embedded files, even once started.
	files, err = os.ReadDir(root)
	require.NoError(t, err)
	require.Empty(t, files)
	require.NoError(t, parser.Close())
	got, err = parser.HoistDeclaresList([]string{"SELECT 29", "DECLARE y INT64"}, pipeline.AssetTypeBigqueryQuery)
	require.NoError(t, err)
	require.Equal(t, []string{"DECLARE y INT64", "SELECT 29"}, got)
	bad := "DECLARE x STRING; SELECT 'unterminated"
	unchanged, err := parser.HoistDeclares(bad, pipeline.AssetTypeBigqueryQuery)
	require.Error(t, err)
	require.Equal(t, bad, unchanged)
	require.Equal(t, "SELECT 17;\n"+bad+";", pipeline.WrapHooks(bad, hooks, parser, pipeline.AssetTypeBigqueryQuery))
}
