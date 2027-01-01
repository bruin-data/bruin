package spark

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/require"
)

func TestValidateSparkSeedFileType(t *testing.T) {
	t.Parallel()

	require.NoError(t, validateSparkSeedFileType(""))
	require.NoError(t, validateSparkSeedFileType(" csv "))
	require.NoError(t, validateSparkSeedFileType("CSV"))
	require.EqualError(t, validateSparkSeedFileType("parquet"), `spark.seed only supports CSV files, got "parquet"`)
}

func TestSparkSeedFieldsMatchesDeclaredColumnsCaseInsensitively(t *testing.T) {
	t.Parallel()

	fields := sparkSeedFields(
		[]pipeline.Column{
			{Name: "age", Type: "INT"},
			{Name: "name", Type: "STRING"},
		},
		[]string{" AGE ", "NAME"},
	)

	require.Equal(t, []arrow.Field{
		{Name: "AGE", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "NAME", Type: arrow.BinaryTypes.String, Nullable: true},
	}, fields)
}

func TestNewSeedRecordReaderTrimsHeaderNames(t *testing.T) {
	t.Parallel()

	reader, err := newSeedRecordReader(
		[]pipeline.Column{{Name: "age", Type: "INT"}, {Name: "name", Type: "STRING"}},
		[]byte(" age , name \n42,Ada\n36,Grace\n"),
	)
	require.NoError(t, err)
	defer reader.Release()

	names := make([]string, 0, reader.Schema().NumFields())
	for _, field := range reader.Schema().Fields() {
		names = append(names, field.Name)
	}
	require.Equal(t, []string{"age", "name"}, names)

	rows := 0
	for reader.Next() {
		rows += int(reader.RecordBatch().NumRows())
	}
	require.NoError(t, reader.Err())
	require.Equal(t, 2, rows)
}

func TestNewSeedRecordReaderSkipsByteOrderMark(t *testing.T) {
	t.Parallel()

	reader, err := newSeedRecordReader(
		[]pipeline.Column{{Name: "id", Type: "INT"}, {Name: "name", Type: "STRING"}},
		[]byte("\xef\xbb\xbf\"id\",name\n42,Ada\n"),
	)
	require.NoError(t, err)
	defer reader.Release()

	require.Equal(t, "id", reader.Schema().Field(0).Name)
	require.Equal(t, arrow.PrimitiveTypes.Int32, reader.Schema().Field(0).Type)
	require.True(t, reader.Next())
	require.Equal(t, int64(1), reader.RecordBatch().NumRows())
	require.NoError(t, reader.Err())
}

func TestSparkArrowTypeWidensTinyInt(t *testing.T) {
	t.Parallel()

	require.Equal(t, arrow.PrimitiveTypes.Int16, sparkArrowType("TINYINT"))
	require.Equal(t, arrow.PrimitiveTypes.Int16, sparkArrowType("BYTE"))
}

func TestReadSeedAcceptsMixedCaseHTTPScheme(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if _, err := writer.Write([]byte("id,name\n1,Ada\n")); err != nil {
			t.Errorf("failed to write seed response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	seedURL := strings.Replace(server.URL, "http://", "HTTP://", 1)
	data, err := readSeed(t.Context(), &pipeline.Asset{}, seedURL)
	require.NoError(t, err)
	require.Equal(t, "id,name\n1,Ada\n", string(data))
}
