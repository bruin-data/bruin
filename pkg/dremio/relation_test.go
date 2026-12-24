package dremio

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bruin-data/bruin/pkg/autocreate"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var _ autocreate.RelationChecker = (*Client)(nil)

func TestClient_RelationExists(t *testing.T) {
	t.Parallel()

	const listQuery = `SELECT 1 FROM information_schema."tables" WHERE LOWER(table_schema) = LOWER('analytics') AND LOWER(table_name) = LOWER('events') LIMIT 1`

	tests := []struct {
		name      string
		table     string
		probe     string
		probeErr  error
		list      string
		listErr   error
		listed    bool
		want      bool
		wantError string
	}{
		{
			name:  "table exists",
			table: "analytics.events",
			probe: `SELECT 1 FROM "analytics"."events" LIMIT 0`,
			want:  true,
		},
		{
			name:     "missing table",
			table:    "analytics.events",
			probe:    `SELECT 1 FROM "analytics"."events" LIMIT 0`,
			probeErr: errors.New("Invalid Argument: [FlightSQL] VALIDATION ERROR: Object 'events' not found within 'analytics' (InvalidArgument; GetFlightInfo)"),
			list:     listQuery,
			want:     false,
		},
		{
			name:     "missing folder",
			table:    "analytics.events",
			probe:    `SELECT 1 FROM "analytics"."events" LIMIT 0`,
			probeErr: errors.New("VALIDATION ERROR: Object 'analytics' not found"),
			list:     listQuery,
			want:     false,
		},
		{
			name:     "missing table reported by its full path",
			table:    "analytics.events",
			probe:    `SELECT 1 FROM "analytics"."events" LIMIT 0`,
			probeErr: errors.New("VALIDATION ERROR: Table 'analytics.events' not found"),
			list:     listQuery,
			want:     false,
		},
		{
			name:     "missing intermediate folder",
			table:    "lake.staging.events",
			probe:    `SELECT 1 FROM "lake"."staging"."events" LIMIT 0`,
			probeErr: errors.New("VALIDATION ERROR: Object 'staging' not found within 'lake'"),
			list:     `SELECT 1 FROM information_schema."tables" WHERE LOWER(table_schema) = LOWER('lake.staging') AND LOWER(table_name) = LOWER('events') LIMIT 1`,
			want:     false,
		},
		{
			name:     "not found is matched case-insensitively",
			table:    "Analytics.Events",
			probe:    `SELECT 1 FROM "Analytics"."Events" LIMIT 0`,
			probeErr: errors.New("VALIDATION ERROR: Object 'events' not found within 'analytics'"),
			list:     `SELECT 1 FROM information_schema."tables" WHERE LOWER(table_schema) = LOWER('Analytics') AND LOWER(table_name) = LOWER('Events') LIMIT 1`,
			want:     false,
		},
		{
			name:     "not found but listed in information_schema counts as existing",
			table:    "analytics.events",
			probe:    `SELECT 1 FROM "analytics"."events" LIMIT 0`,
			probeErr: errors.New("VALIDATION ERROR: Object 'events' not found within 'analytics'"),
			list:     listQuery,
			listed:   true,
			want:     true,
		},
		{
			name:      "an object the view reads from is not found",
			table:     "analytics.events",
			probe:     `SELECT 1 FROM "analytics"."events" LIMIT 0`,
			probeErr:  errors.New("VALIDATION ERROR: Object 'raw_events' not found within 'analytics'"),
			wantError: "raw_events",
		},
		{
			name:      "an object with the same name in another folder is not found",
			table:     "analytics.events",
			probe:     `SELECT 1 FROM "analytics"."events" LIMIT 0`,
			probeErr:  errors.New("VALIDATION ERROR: Object 'events' not found within 'raw'"),
			wantError: "not found within 'raw'",
		},
		{
			name:      "probe errors are returned",
			table:     "analytics.events",
			probe:     `SELECT 1 FROM "analytics"."events" LIMIT 0`,
			probeErr:  errors.New("PERMISSION ERROR: User does not have SELECT privilege"),
			wantError: "PERMISSION ERROR",
		},
		{
			name:      "information_schema errors are returned",
			table:     "analytics.events",
			probe:     `SELECT 1 FROM "analytics"."events" LIMIT 0`,
			probeErr:  errors.New("VALIDATION ERROR: Object 'events' not found within 'analytics'"),
			list:      listQuery,
			listErr:   errors.New("connection reset"),
			wantError: "connection reset",
		},
		{
			name:     "quotes in names are escaped in information_schema",
			table:    "analytics.o'brien",
			probe:    `SELECT 1 FROM "analytics"."o'brien" LIMIT 0`,
			probeErr: errors.New("VALIDATION ERROR: Object 'analytics' not found"),
			list:     `SELECT 1 FROM information_schema."tables" WHERE LOWER(table_schema) = LOWER('analytics') AND LOWER(table_name) = LOWER('o''brien') LIMIT 1`,
			want:     false,
		},
		{
			name:      "one-part name",
			table:     "events",
			wantError: "folder.table",
		},
		{
			name:      "empty component",
			table:     "analytics..events",
			wantError: "empty component",
		},
		{
			name:      "quoted name",
			table:     `"analytics".events`,
			wantError: "quoted names are not supported",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()

			if tt.probe != "" {
				expectation := mock.ExpectQuery(tt.probe)
				if tt.probeErr != nil {
					expectation.WillReturnError(tt.probeErr)
				} else {
					expectation.WillReturnRows(sqlmock.NewRows([]string{"EXPR$0"}))
				}
			}
			if tt.list != "" {
				expectation := mock.ExpectQuery(tt.list)
				switch {
				case tt.listErr != nil:
					expectation.WillReturnError(tt.listErr)
				case tt.listed:
					expectation.WillReturnRows(sqlmock.NewRows([]string{"EXPR$0"}).AddRow(1))
				default:
					expectation.WillReturnRows(sqlmock.NewRows([]string{"EXPR$0"}))
				}
			}

			client := &Client{connection: db}
			got, err := client.RelationExists(context.Background(), tt.table)
			if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestIsPathNotFound(t *testing.T) {
	t.Parallel()

	parts := []string{"lake", "staging", "events"}
	tests := []struct {
		message string
		want    bool
	}{
		{message: "Object 'events' not found within 'lake.staging'", want: true},
		{message: "Object 'staging' not found within 'lake'", want: true},
		{message: "Object 'lake' not found", want: true},
		{message: "Object 'events' not found", want: true},
		{message: "Table 'lake.staging.events' not found", want: true},
		{message: "Table 'staging.events' not found", want: true},
		{message: "Object 'events' not found within 'lake'", want: false},
		{message: "Object 'staging' not found within 'other'", want: false},
		{message: "Object 'lake' not found within 'staging'", want: false},
		{message: "Object 'orders' not found", want: false},
		{message: "Table 'lake.staging' not found", want: false},
		{message: "Column 'events' not found in any table", want: false},
		{message: "connection refused", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.message, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, isPathNotFound(tt.message, parts))
		})
	}
}

// TestMaterializer_FirstRunCreatesTable checks that the first run of every
// incremental strategy Dremio supports builds the table at the path the check
// looked at, without assuming that it exists.
func TestMaterializer_FirstRunCreatesTable(t *testing.T) {
	t.Parallel()

	strategies := []pipeline.Materialization{
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyAppend},
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyDeleteInsert, IncrementalKey: "id"},
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyTruncateInsert},
		{Type: pipeline.MaterializationTypeTable, Strategy: pipeline.MaterializationStrategyTimeInterval, IncrementalKey: "dt", TimeGranularity: pipeline.MaterializationTimeGranularityDate},
	}

	for _, mat := range strategies {
		t.Run(string(mat.Strategy), func(t *testing.T) {
			t.Parallel()

			asset := &pipeline.Asset{Name: "analytics.events", Materialization: mat}
			got, err := NewMaterializer(false).Render(asset.FirstRun(), "SELECT 1 AS id")
			require.NoError(t, err)
			assert.Equal(t, "DROP TABLE IF EXISTS \"analytics\".\"events\";\nCREATE TABLE \"analytics\".\"events\" AS\nSELECT 1 AS id;", strings.TrimSpace(got))
		})
	}
}
