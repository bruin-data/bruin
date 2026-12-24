package duck

import (
	"strings"
	"testing"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validIcebergLakehouseConfig() *config.LakehouseConfig {
	return &config.LakehouseConfig{
		Format: config.LakehouseFormatIceberg,
		Catalog: config.CatalogConfig{
			Type:      config.CatalogTypeGlue,
			CatalogID: "123456789012",
			Auth: config.CatalogAuth{
				AccessKey: "AKIAEXAMPLE",
				SecretKey: "secret",
			},
		},
		Storage: config.StorageConfig{
			Type: config.StorageTypeS3,
			Path: "s3://warehouse",
			Auth: config.StorageAuth{
				AccessKey: "AKIAEXAMPLE",
				SecretKey: "secret",
			},
		},
	}
}

func validDuckLakePostgresConfig() *config.LakehouseConfig {
	return &config.LakehouseConfig{
		Format: config.LakehouseFormatDuckLake,
		Catalog: config.CatalogConfig{
			Type:     config.CatalogTypePostgres,
			Host:     "localhost",
			Port:     5432,
			Database: "ducklake_catalog",
			Auth: config.CatalogAuth{
				Username: "ducklake_user",
				Password: "ducklake_password",
			},
		},
		Storage: config.StorageConfig{
			Type: config.StorageTypeS3,
			Path: "s3://warehouse",
			Auth: config.StorageAuth{
				AccessKey: "AKIAEXAMPLE",
				SecretKey: "secret",
			},
		},
	}
}

func validDuckLakeDuckDBConfig() *config.LakehouseConfig {
	cfg := validDuckLakePostgresConfig()
	cfg.Catalog = config.CatalogConfig{
		Type: config.CatalogTypeDuckDB,
		Path: "metadata.ducklake",
	}
	return cfg
}

func validDuckLakeSQLiteConfig() *config.LakehouseConfig {
	cfg := validDuckLakePostgresConfig()
	cfg.Catalog = config.CatalogConfig{
		Type: config.CatalogTypeSQLite,
		Path: "metadata.sqlite",
	}
	return cfg
}

func validDuckLakeAzureConfig() *config.LakehouseConfig {
	cfg := validDuckLakePostgresConfig()
	cfg.Storage = config.StorageConfig{
		Type: config.StorageTypeAzure,
		Path: "az://warehouse",
		Auth: config.StorageAuth{
			ConnectionString: "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=key;EndpointSuffix=core.windows.net",
		},
	}
	return cfg
}

func TestValidateLakehouseConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		build   func() *config.LakehouseConfig
		wantErr bool
		errMsg  string
	}{
		{
			name:    "nil config is valid",
			build:   func() *config.LakehouseConfig { return nil },
			wantErr: false,
		},
		{
			name:    "empty format fails generic validation",
			build:   func() *config.LakehouseConfig { return &config.LakehouseConfig{} },
			wantErr: true,
			errMsg:  "lakehouse format is required",
		},
		{
			name: "iceberg missing catalog type fails",
			build: func() *config.LakehouseConfig {
				cfg := validIcebergLakehouseConfig()
				cfg.Catalog.Type = ""
				return cfg
			},
			wantErr: true,
			errMsg:  "empty or unsupported catalog type",
		},
		{
			name: "iceberg missing storage type fails",
			build: func() *config.LakehouseConfig {
				cfg := validIcebergLakehouseConfig()
				cfg.Storage.Type = ""
				return cfg
			},
			wantErr: true,
			errMsg:  "empty or unsupported storage type",
		},
		{
			name: "iceberg with unsupported catalog type fails",
			build: func() *config.LakehouseConfig {
				cfg := validIcebergLakehouseConfig()
				cfg.Catalog.Type = config.CatalogTypePostgres
				return cfg
			},
			wantErr: true,
			errMsg:  "DuckDB iceberg does not support catalog type",
		},
		{
			name: "iceberg with glue but no catalog_id fails",
			build: func() *config.LakehouseConfig {
				cfg := validIcebergLakehouseConfig()
				cfg.Catalog.CatalogID = ""
				return cfg
			},
			wantErr: true,
			errMsg:  "requires catalog_id",
		},
		{
			name: "iceberg with glue but no catalog auth fails",
			build: func() *config.LakehouseConfig {
				cfg := validIcebergLakehouseConfig()
				cfg.Catalog.Auth = config.CatalogAuth{}
				return cfg
			},
			wantErr: true,
			errMsg:  "with glue catalog requires access_key and secret_key",
		},
		{
			name: "iceberg with glue but no storage auth fails",
			build: func() *config.LakehouseConfig {
				cfg := validIcebergLakehouseConfig()
				cfg.Storage.Auth = config.StorageAuth{}
				return cfg
			},
			wantErr: true,
			errMsg:  "with s3 storage requires access_key and secret_key",
		},
		{
			name: "iceberg with glue, s3 auth and no storage path passes",
			build: func() *config.LakehouseConfig {
				cfg := validIcebergLakehouseConfig()
				cfg.Storage.Path = ""
				return cfg
			},
			wantErr: false,
		},
		{
			name:    "iceberg with glue, s3 and auth passes",
			build:   validIcebergLakehouseConfig,
			wantErr: false,
		},
		{
			name: "iceberg with glue, gcs and auth passes",
			build: func() *config.LakehouseConfig {
				cfg := validIcebergLakehouseConfig()
				cfg.Storage.Type = config.StorageTypeGCS
				cfg.Storage.Path = "gs://warehouse"
				cfg.Storage.Region = ""
				return cfg
			},
			wantErr: false,
		},
		{
			name: "iceberg with gcs but no storage auth fails",
			build: func() *config.LakehouseConfig {
				cfg := validIcebergLakehouseConfig()
				cfg.Storage.Type = config.StorageTypeGCS
				cfg.Storage.Path = "gs://warehouse"
				cfg.Storage.Auth = config.StorageAuth{}
				return cfg
			},
			wantErr: true,
			errMsg:  "with gcs storage requires access_key and secret_key",
		},
		{
			name: "ducklake with unsupported catalog type fails",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakePostgresConfig()
				cfg.Catalog.Type = config.CatalogTypeGlue
				return cfg
			},
			wantErr: true,
			errMsg:  "DuckDB ducklake does not support catalog type",
		},
		{
			name: "ducklake postgres missing catalog auth fails",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakePostgresConfig()
				cfg.Catalog.Auth = config.CatalogAuth{}
				return cfg
			},
			wantErr: true,
			errMsg:  "requires username and password",
		},
		{
			name: "ducklake with duckdb missing path fails",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakeDuckDBConfig()
				cfg.Catalog.Path = ""
				return cfg
			},
			wantErr: true,
			errMsg:  "requires path",
		},
		{
			name: "ducklake with s3 storage missing auth fails",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakePostgresConfig()
				cfg.Storage.Auth = config.StorageAuth{}
				return cfg
			},
			wantErr: true,
			errMsg:  "with s3 storage requires access_key and secret_key",
		},
		{
			name: "ducklake with s3 storage missing path fails",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakePostgresConfig()
				cfg.Storage.Path = ""
				return cfg
			},
			wantErr: true,
			errMsg:  "with s3 storage requires path",
		},
		{
			name:    "ducklake with postgres and s3 storage passes",
			build:   validDuckLakePostgresConfig,
			wantErr: false,
		},
		{
			name:    "ducklake with duckdb catalog and s3 storage passes",
			build:   validDuckLakeDuckDBConfig,
			wantErr: false,
		},
		{
			name:    "ducklake with sqlite catalog and s3 storage passes",
			build:   validDuckLakeSQLiteConfig,
			wantErr: false,
		},
		{
			name: "ducklake with postgres and gcs storage passes",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakePostgresConfig()
				cfg.Storage.Type = config.StorageTypeGCS
				cfg.Storage.Path = "gs://warehouse"
				return cfg
			},
			wantErr: false,
		},
		{
			name: "ducklake with gcs storage missing auth fails",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakePostgresConfig()
				cfg.Storage.Type = config.StorageTypeGCS
				cfg.Storage.Path = "gs://warehouse"
				cfg.Storage.Auth = config.StorageAuth{}
				return cfg
			},
			wantErr: true,
			errMsg:  "with gcs storage requires access_key and secret_key",
		},
		{
			name: "ducklake with gcs storage missing path fails",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakePostgresConfig()
				cfg.Storage.Type = config.StorageTypeGCS
				cfg.Storage.Path = ""
				return cfg
			},
			wantErr: true,
			errMsg:  "with gcs storage requires path",
		},
		{
			name:    "ducklake with postgres and azure storage passes",
			build:   validDuckLakeAzureConfig,
			wantErr: false,
		},
		{
			name: "ducklake with azure storage (account_name / credential chain) passes",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakeAzureConfig()
				cfg.Storage.Auth = config.StorageAuth{AccountName: "acct"}
				return cfg
			},
			wantErr: false,
		},
		{
			name: "ducklake with azure storage missing auth fails",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakeAzureConfig()
				cfg.Storage.Auth = config.StorageAuth{}
				return cfg
			},
			wantErr: true,
			errMsg:  "with azure storage requires connection_string or account_name",
		},
		{
			name: "ducklake with azure storage missing path fails",
			build: func() *config.LakehouseConfig {
				cfg := validDuckLakeAzureConfig()
				cfg.Storage.Path = ""
				return cfg
			},
			wantErr: true,
			errMsg:  "with azure storage requires path",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateLakehouseConfig(tt.build())

			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.errMsg)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestLakehouseAttacher_GetRequiredExtensions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		lh       *config.LakehouseConfig
		wantExts []string
	}{
		{
			name: "iceberg with glue and s3",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatIceberg,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeGlue,
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeS3,
				},
			},
			wantExts: []string{"iceberg", "aws", "httpfs"},
		},
		{
			name: "iceberg with glue only (no storage)",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatIceberg,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeGlue,
				},
			},
			wantExts: []string{"iceberg", "aws"},
		},
		{
			name: "ducklake with postgres and s3",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypePostgres,
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeS3,
				},
			},
			wantExts: []string{"ducklake", "postgres", "aws", "httpfs"},
		},
		{
			name: "ducklake with duckdb and s3",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeDuckDB,
					Path: "metadata.ducklake",
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeS3,
				},
			},
			wantExts: []string{"ducklake", "aws", "httpfs"},
		},
		{
			name: "ducklake with sqlite and s3",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeSQLite,
					Path: "metadata.sqlite",
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeS3,
				},
			},
			wantExts: []string{"ducklake", "sqlite", "aws", "httpfs"},
		},
		{
			name: "ducklake with sqlite and gcs",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeSQLite,
					Path: "metadata.sqlite",
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeGCS,
				},
			},
			wantExts: []string{"ducklake", "sqlite", "httpfs"},
		},
		{
			name: "ducklake with postgres and azure",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypePostgres,
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeAzure,
				},
			},
			wantExts: []string{"ducklake", "postgres", "azure"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			attacher := NewLakehouseAttacher()
			extensions := attacher.getRequiredExtensions(*tt.lh)

			for _, ext := range tt.wantExts {
				assert.Contains(t, extensions, ext)
			}
		})
	}
}

func TestLakehouseAttacher_GenerateS3Secret(t *testing.T) {
	t.Parallel()
	attacher := NewLakehouseAttacher()

	boolPtr := func(b bool) *bool { return &b }

	tests := []struct {
		name    string
		storage *config.StorageConfig
		want    string
	}{
		{
			name: "s3 with access key and secret key",
			storage: &config.StorageConfig{
				Type:   config.StorageTypeS3,
				Region: "us-east-1",
				Auth: config.StorageAuth{
					AccessKey: "AKIAIOSFODNN7EXAMPLE",
					SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE s3
,   PROVIDER config
,   KEY_ID 'AKIAIOSFODNN7EXAMPLE'
,   SECRET 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY'
,   REGION 'us-east-1'
,   SCOPE 's3://'
)`,
		},
		{
			name: "s3 with session token",
			storage: &config.StorageConfig{
				Type:   config.StorageTypeS3,
				Region: "us-west-2",
				Auth: config.StorageAuth{
					AccessKey:    "AKIAIOSFODNN7EXAMPLE",
					SecretKey:    "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
					SessionToken: "FwoGZXIvYXdzEBYaDPe...",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE s3
,   PROVIDER config
,   KEY_ID 'AKIAIOSFODNN7EXAMPLE'
,   SECRET 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY'
,   SESSION_TOKEN 'FwoGZXIvYXdzEBYaDPe...'
,   REGION 'us-west-2'
,   SCOPE 's3://'
)`,
		},
		{
			name: "s3 with scope path",
			storage: &config.StorageConfig{
				Type: config.StorageTypeS3,
				Path: "s3://ducklake/warehouse",
				Auth: config.StorageAuth{
					AccessKey: "AKIAIOSFODNN7EXAMPLE",
					SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE s3
,   PROVIDER config
,   KEY_ID 'AKIAIOSFODNN7EXAMPLE'
,   SECRET 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY'
,   SCOPE 's3://ducklake/warehouse'
)`,
		},
		{
			name: "s3 without credentials returns empty",
			storage: &config.StorageConfig{
				Type: config.StorageTypeS3,
				Auth: config.StorageAuth{},
			},
			want: "",
		},
		{
			name: "s3-compatible with endpoint only",
			storage: &config.StorageConfig{
				Type:     config.StorageTypeS3,
				Path:     "s3://ducklake/warehouse",
				Endpoint: "minio.local:9000",
				Auth: config.StorageAuth{
					AccessKey: "minioadmin",
					SecretKey: "minioadmin",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE s3
,   PROVIDER config
,   KEY_ID 'minioadmin'
,   SECRET 'minioadmin'
,   ENDPOINT 'minio.local:9000'
,   SCOPE 's3://ducklake/warehouse'
)`,
		},
		{
			name: "s3-compatible MinIO (endpoint + path style + no SSL)",
			storage: &config.StorageConfig{
				Type:     config.StorageTypeS3,
				Path:     "s3://ducklake/warehouse",
				Endpoint: "minio.local:9000",
				URLStyle: "path",
				UseSSL:   boolPtr(false),
				Auth: config.StorageAuth{
					AccessKey: "minioadmin",
					SecretKey: "minioadmin",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE s3
,   PROVIDER config
,   KEY_ID 'minioadmin'
,   SECRET 'minioadmin'
,   ENDPOINT 'minio.local:9000'
,   URL_STYLE 'path'
,   USE_SSL false
,   SCOPE 's3://ducklake/warehouse'
)`,
		},
		{
			name: "s3-compatible Cloudflare R2 (endpoint + region, SSL on)",
			storage: &config.StorageConfig{
				Type:     config.StorageTypeS3,
				Path:     "s3://ducklake/warehouse",
				Region:   "auto",
				Endpoint: "abc123.r2.cloudflarestorage.com",
				UseSSL:   boolPtr(true),
				Auth: config.StorageAuth{
					AccessKey: "r2key",
					SecretKey: "r2secret",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE s3
,   PROVIDER config
,   KEY_ID 'r2key'
,   SECRET 'r2secret'
,   REGION 'auto'
,   ENDPOINT 'abc123.r2.cloudflarestorage.com'
,   USE_SSL true
,   SCOPE 's3://ducklake/warehouse'
)`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := attacher.generateS3Secret("test_secret", *tt.storage)
			assert.Equal(t, tt.want, result)
		})
	}
}

func TestLakehouseAttacher_GenerateGCSSecret(t *testing.T) {
	t.Parallel()
	attacher := NewLakehouseAttacher()

	tests := []struct {
		name    string
		storage *config.StorageConfig
		want    string
	}{
		{
			name: "gcs with access key and secret key",
			storage: &config.StorageConfig{
				Type: config.StorageTypeGCS,
				Auth: config.StorageAuth{
					AccessKey: "GOOGEXAMPLE",
					SecretKey: "gcssecret",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE gcs
,   KEY_ID 'GOOGEXAMPLE'
,   SECRET 'gcssecret'
,   SCOPE 'gs://'
)`,
		},
		{
			name: "gcs with scope path",
			storage: &config.StorageConfig{
				Type: config.StorageTypeGCS,
				Path: "gs://ducklake/warehouse",
				Auth: config.StorageAuth{
					AccessKey: "GOOGEXAMPLE",
					SecretKey: "gcssecret",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE gcs
,   KEY_ID 'GOOGEXAMPLE'
,   SECRET 'gcssecret'
,   SCOPE 'gs://ducklake/warehouse'
)`,
		},
		{
			name: "gcs without credentials returns empty",
			storage: &config.StorageConfig{
				Type: config.StorageTypeGCS,
				Auth: config.StorageAuth{},
			},
			want: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := attacher.generateGCSSecret("test_secret", *tt.storage)
			assert.Equal(t, tt.want, result)
		})
	}
}

func TestLakehouseAttacher_GenerateAzureSecret(t *testing.T) {
	t.Parallel()
	attacher := NewLakehouseAttacher()

	tests := []struct {
		name    string
		storage *config.StorageConfig
		want    string
	}{
		{
			name: "azure with connection string",
			storage: &config.StorageConfig{
				Type: config.StorageTypeAzure,
				Path: "az://ducklake/warehouse",
				Auth: config.StorageAuth{
					ConnectionString: "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=key;EndpointSuffix=core.windows.net",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE azure
,   CONNECTION_STRING 'DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=key;EndpointSuffix=core.windows.net'
,   SCOPE 'az://ducklake/warehouse'
)`,
		},
		{
			name: "azure with account name (credential chain)",
			storage: &config.StorageConfig{
				Type: config.StorageTypeAzure,
				Path: "az://ducklake/warehouse",
				Auth: config.StorageAuth{
					AccountName: "acct",
				},
			},
			want: `CREATE OR REPLACE SECRET test_secret (
    TYPE azure
,   PROVIDER credential_chain
,   ACCOUNT_NAME 'acct'
,   SCOPE 'az://ducklake/warehouse'
)`,
		},
		{
			name: "azure without credentials returns empty",
			storage: &config.StorageConfig{
				Type: config.StorageTypeAzure,
				Auth: config.StorageAuth{},
			},
			want: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := attacher.generateAzureSecret("test_secret", *tt.storage)
			assert.Equal(t, tt.want, result)
		})
	}
}

func TestLakehouseAttacher_GeneratePostgresSecret(t *testing.T) {
	t.Parallel()
	attacher := NewLakehouseAttacher()

	catalog := &config.CatalogConfig{
		Type:     config.CatalogTypePostgres,
		Host:     "localhost",
		Port:     5432,
		Database: "ducklake_catalog",
		Auth: config.CatalogAuth{
			Username: "ducklake_user",
			Password: "ducklake_password",
		},
	}

	want := `CREATE OR REPLACE SECRET test_secret (
    TYPE postgres
,   HOST 'localhost'
,   PORT 5432
,   DATABASE 'ducklake_catalog'
,   USER 'ducklake_user'
,   PASSWORD 'ducklake_password'
)`

	result := attacher.generateCatalogSecret("test_secret", *catalog)
	assert.Equal(t, want, result)
}

func TestLakehouseAttacher_GenerateGlueSecret(t *testing.T) {
	t.Parallel()
	attacher := NewLakehouseAttacher()

	catalog := &config.CatalogConfig{
		Type:   config.CatalogTypeGlue,
		Region: "us-east-1",
		Auth: config.CatalogAuth{
			AccessKey: "AKIAIOSFODNN7EXAMPLE",
			SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		},
	}

	want := `CREATE OR REPLACE SECRET test_secret (
    TYPE s3
,   PROVIDER config
,   KEY_ID 'AKIAIOSFODNN7EXAMPLE'
,   SECRET 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY'
,   REGION 'us-east-1'
)`

	result := attacher.generateGlueSecret("test_secret", *catalog)
	assert.Equal(t, want, result)
}

func TestLakehouseAttacher_GenerateIcebergAttach(t *testing.T) {
	t.Parallel()
	attacher := NewLakehouseAttacher()

	tests := []struct {
		name    string
		lh      *config.LakehouseConfig
		alias   string
		want    string
		wantErr bool
	}{
		{
			name: "iceberg with glue catalog",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatIceberg,
				Catalog: config.CatalogConfig{
					Type:      config.CatalogTypeGlue,
					CatalogID: "123456789012",
					Region:    "us-east-1",
					Auth: config.CatalogAuth{
						AccessKey: "AKIAEXAMPLE",
						SecretKey: "secret",
					},
				},
			},
			alias: "my_iceberg",
			want:  "ATTACH '123456789012' AS my_iceberg (TYPE 'iceberg', ENDPOINT_TYPE 'glue', SECRET 'bruin_my_iceberg_catalog')",
		},
		{
			name: "iceberg with glue catalog no region",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatIceberg,
				Catalog: config.CatalogConfig{
					Type:      config.CatalogTypeGlue,
					CatalogID: "123456789012",
				},
			},
			alias: "glue_catalog",
			want:  "ATTACH '123456789012' AS glue_catalog (TYPE 'iceberg', ENDPOINT_TYPE 'glue')",
		},
		{
			name: "iceberg without catalog returns error",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatIceberg,
			},
			alias:   "no_catalog",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result, err := attacher.generateIcebergAttach(*tt.lh, tt.alias)

			if tt.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, result)
		})
	}
}

func TestLakehouseAttacher_GenerateDuckLakeAttach(t *testing.T) {
	t.Parallel()
	attacher := NewLakehouseAttacher()

	tests := []struct {
		name  string
		lh    *config.LakehouseConfig
		alias string
		want  string
	}{
		{
			name: "postgres catalog",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type:     config.CatalogTypePostgres,
					Host:     "localhost",
					Database: "ducklake_catalog",
					Auth: config.CatalogAuth{
						Username: "ducklake_user",
						Password: "ducklake_password",
					},
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeS3,
					Path: "s3://ducklake/warehouse",
				},
			},
			alias: "ducklake_catalog",
			want:  "ATTACH 'ducklake:postgres:' AS ducklake_catalog (DATA_PATH 's3://ducklake/warehouse', META_SECRET 'bruin_ducklake_catalog_catalog', OVERRIDE_DATA_PATH true)",
		},
		{
			name: "duckdb catalog",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeDuckDB,
					Path: "metadata.ducklake",
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeS3,
					Path: "s3://ducklake/warehouse",
				},
			},
			alias: "ducklake_catalog",
			want:  "ATTACH 'ducklake:metadata.ducklake' AS ducklake_catalog (DATA_PATH 's3://ducklake/warehouse', OVERRIDE_DATA_PATH true)",
		},
		{
			name: "sqlite catalog",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeSQLite,
					Path: "metadata.sqlite",
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeS3,
					Path: "s3://ducklake/warehouse",
				},
			},
			alias: "ducklake_catalog",
			want:  "ATTACH 'ducklake:sqlite:metadata.sqlite' AS ducklake_catalog (DATA_PATH 's3://ducklake/warehouse', OVERRIDE_DATA_PATH true)",
		},
		{
			name: "sqlite catalog with ducklake prefix",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeSQLite,
					Path: "ducklake:sqlite:metadata.sqlite",
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeS3,
					Path: "s3://ducklake/warehouse",
				},
			},
			alias: "ducklake_catalog",
			want:  "ATTACH 'ducklake:sqlite:metadata.sqlite' AS ducklake_catalog (DATA_PATH 's3://ducklake/warehouse', OVERRIDE_DATA_PATH true)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result, err := attacher.generateDuckLakeAttach(*tt.lh, tt.alias)
			require.NoError(t, err)
			assert.Equal(t, tt.want, result)
		})
	}
}

func TestLakehouseAttacher_GenerateAttachStatements(t *testing.T) {
	t.Parallel()
	attacher := NewLakehouseAttacher()

	tests := []struct {
		name         string
		lh           *config.LakehouseConfig
		alias        string
		wantContains []string
		wantMinLen   int
		wantNil      bool
		wantErr      bool
	}{
		{
			name:    "nil config returns nil statements",
			lh:      nil,
			alias:   "test_alias",
			wantNil: true,
		},
		{
			name: "iceberg with glue, s3 storage and credentials",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatIceberg,
				Catalog: config.CatalogConfig{
					Type:      config.CatalogTypeGlue,
					CatalogID: "123456789012",
					Region:    "us-east-1",
				},
				Storage: config.StorageConfig{
					Type:   config.StorageTypeS3,
					Region: "us-east-1",
					Auth: config.StorageAuth{
						AccessKey: "AKIAEXAMPLE",
						SecretKey: "secretkey",
					},
				},
			},
			alias: "iceberg_catalog",
			wantContains: []string{
				"INSTALL iceberg",
				"LOAD iceberg",
				"INSTALL aws",
				"LOAD aws",
				"CREATE OR REPLACE SECRET",
				"PROVIDER config",
				"ATTACH '123456789012' AS iceberg_catalog",
				"CREATE SCHEMA IF NOT EXISTS iceberg_catalog.main",
				"USE iceberg_catalog",
				"TYPE 'iceberg'",
				"ENDPOINT_TYPE 'glue'",
			},
			wantMinLen: 7, // includes schema + use
		},
		{
			name: "iceberg with glue only (no storage auth)",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatIceberg,
				Catalog: config.CatalogConfig{
					Type:      config.CatalogTypeGlue,
					CatalogID: "123456789012",
					Region:    "us-east-1",
				},
			},
			alias: "glue_only",
			wantContains: []string{
				"INSTALL iceberg",
				"LOAD iceberg",
				"INSTALL aws",
				"LOAD aws",
				"ATTACH '123456789012' AS glue_only",
				"CREATE SCHEMA IF NOT EXISTS glue_only.main",
				"USE glue_only",
			},
			wantMinLen: 7,
		},
		{
			name: "ducklake with postgres and s3 storage",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type:     config.CatalogTypePostgres,
					Host:     "localhost",
					Database: "ducklake_catalog",
					Auth: config.CatalogAuth{
						Username: "ducklake_user",
						Password: "ducklake_password",
					},
				},
				Storage: config.StorageConfig{
					Type:   config.StorageTypeS3,
					Path:   "s3://ducklake/warehouse",
					Region: "us-east-1",
					Auth: config.StorageAuth{
						AccessKey: "AKIAEXAMPLE",
						SecretKey: "secretkey",
					},
				},
			},
			alias: "ducklake_catalog",
			wantContains: []string{
				"INSTALL ducklake",
				"LOAD ducklake",
				"INSTALL postgres",
				"LOAD postgres",
				"INSTALL aws",
				"LOAD aws",
				"CREATE OR REPLACE SECRET",
				"TYPE postgres",
				"TYPE s3",
				"ATTACH 'ducklake:postgres:' AS ducklake_catalog",
				"DATA_PATH 's3://ducklake/warehouse'",
				"META_SECRET 'bruin_ducklake_catalog_catalog'",
				"OVERRIDE_DATA_PATH true",
				"CREATE SCHEMA IF NOT EXISTS ducklake_catalog.main",
				"USE ducklake_catalog",
			},
			wantMinLen: 9,
		},
		{
			name: "ducklake with duckdb and s3 storage",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeDuckDB,
					Path: "metadata.ducklake",
				},
				Storage: config.StorageConfig{
					Type:   config.StorageTypeS3,
					Path:   "s3://ducklake/warehouse",
					Region: "us-east-1",
					Auth: config.StorageAuth{
						AccessKey: "AKIAEXAMPLE",
						SecretKey: "secretkey",
					},
				},
			},
			alias: "ducklake_catalog",
			wantContains: []string{
				"INSTALL ducklake",
				"LOAD ducklake",
				"INSTALL aws",
				"LOAD aws",
				"CREATE OR REPLACE SECRET",
				"TYPE s3",
				"ATTACH 'ducklake:metadata.ducklake' AS ducklake_catalog",
				"DATA_PATH 's3://ducklake/warehouse'",
				"OVERRIDE_DATA_PATH true",
				"CREATE SCHEMA IF NOT EXISTS ducklake_catalog.main",
				"USE ducklake_catalog",
			},
			wantMinLen: 8,
		},
		{
			name: "ducklake with duckdb and gcs storage",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeDuckDB,
					Path: "metadata.ducklake",
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeGCS,
					Path: "gs://ducklake/warehouse",
					Auth: config.StorageAuth{
						AccessKey: "GOOGEXAMPLE",
						SecretKey: "gcssecret",
					},
				},
			},
			alias: "ducklake_catalog",
			wantContains: []string{
				"INSTALL ducklake",
				"LOAD ducklake",
				"INSTALL httpfs",
				"LOAD httpfs",
				"CREATE OR REPLACE SECRET",
				"TYPE gcs",
				"ATTACH 'ducklake:metadata.ducklake' AS ducklake_catalog",
				"DATA_PATH 'gs://ducklake/warehouse'",
				"OVERRIDE_DATA_PATH true",
				"CREATE SCHEMA IF NOT EXISTS ducklake_catalog.main",
				"USE ducklake_catalog",
			},
			wantMinLen: 7,
		},
		{
			name: "ducklake with sqlite and s3 storage",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type: config.CatalogTypeSQLite,
					Path: "metadata.sqlite",
				},
				Storage: config.StorageConfig{
					Type:   config.StorageTypeS3,
					Path:   "s3://ducklake/warehouse",
					Region: "us-east-1",
					Auth: config.StorageAuth{
						AccessKey: "AKIAEXAMPLE",
						SecretKey: "secretkey",
					},
				},
			},
			alias: "ducklake_catalog",
			wantContains: []string{
				"INSTALL ducklake",
				"LOAD ducklake",
				"INSTALL sqlite",
				"LOAD sqlite",
				"INSTALL aws",
				"LOAD aws",
				"CREATE OR REPLACE SECRET",
				"TYPE s3",
				"ATTACH 'ducklake:sqlite:metadata.sqlite' AS ducklake_catalog",
				"DATA_PATH 's3://ducklake/warehouse'",
				"OVERRIDE_DATA_PATH true",
				"CREATE SCHEMA IF NOT EXISTS ducklake_catalog.main",
				"USE ducklake_catalog",
			},
			wantMinLen: 10,
		},
		{
			name: "ducklake with postgres and azure storage",
			lh: &config.LakehouseConfig{
				Format: config.LakehouseFormatDuckLake,
				Catalog: config.CatalogConfig{
					Type:     config.CatalogTypePostgres,
					Host:     "localhost",
					Database: "ducklake_catalog",
					Auth: config.CatalogAuth{
						Username: "ducklake_user",
						Password: "ducklake_password",
					},
				},
				Storage: config.StorageConfig{
					Type: config.StorageTypeAzure,
					Path: "az://ducklake/warehouse",
					Auth: config.StorageAuth{
						ConnectionString: "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey=key;EndpointSuffix=core.windows.net",
					},
				},
			},
			alias: "ducklake_catalog",
			wantContains: []string{
				"INSTALL ducklake",
				"LOAD ducklake",
				"INSTALL azure",
				"LOAD azure",
				"SET GLOBAL azure_transport_option_type = 'curl'",
				"CREATE OR REPLACE SECRET",
				"TYPE azure",
				"CONNECTION_STRING",
				"ATTACH 'ducklake:postgres:' AS ducklake_catalog",
				"DATA_PATH 'az://ducklake/warehouse'",
				"OVERRIDE_DATA_PATH true",
				"CREATE SCHEMA IF NOT EXISTS ducklake_catalog.main",
				"USE ducklake_catalog",
			},
			wantMinLen: 9,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			statements, err := attacher.GenerateAttachStatements(tt.lh, tt.alias)

			if tt.wantErr {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			if tt.wantNil {
				assert.Nil(t, statements)
				return
			}

			assert.GreaterOrEqual(t, len(statements), tt.wantMinLen)

			// Join all statements to check for expected content
			allStatements := strings.Join(statements, "\n") + "\n"

			for _, want := range tt.wantContains {
				assert.Contains(t, allStatements, want, "Expected statement to contain: %s", want)
			}
		})
	}
}

func TestEscapeSQLStringLiteral(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input string
		want  string
	}{
		{"hello", "hello"},
		{"it's", "it''s"},
		{"test''double", "test''''double"},
		{"path/to/file", "path/to/file"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, escapeSQLStringLiteral(tt.input))
		})
	}
}

func TestQuoteSQLStringLiteral(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input string
		want  string
	}{
		{"hello", "'hello'"},
		{"it's", "'it''s'"},
		{"token?with?questions", "'token?with?questions'"},
		{"FwoGZXIvYXdzEBYaDPe?abc", "'FwoGZXIvYXdzEBYaDPe?abc'"},
		{"contains delimiter", "'contains delimiter'"},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, quoteSQLStringLiteral(tt.input))
		})
	}
}

func TestConfig_HasLakehouse(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  Config
		want bool
	}{
		{
			name: "with lakehouse",
			cfg: Config{
				Path: "/path/to/db",
				Lakehouse: &config.LakehouseConfig{
					Format: config.LakehouseFormatIceberg,
				},
			},
			want: true,
		},
		{
			name: "without lakehouse",
			cfg: Config{
				Path: "/path/to/db",
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.cfg.HasLakehouse())
		})
	}
}

func TestConfig_GetLakehouseAlias(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{
			name: "iceberg format",
			cfg: Config{
				Lakehouse: &config.LakehouseConfig{
					Format: config.LakehouseFormatIceberg,
				},
			},
			want: "iceberg_catalog",
		},
		{
			name: "ducklake format",
			cfg: Config{
				Lakehouse: &config.LakehouseConfig{
					Format: config.LakehouseFormatDuckLake,
				},
			},
			want: "ducklake_catalog",
		},
		{
			name: "nil lakehouse",
			cfg:  Config{},
			want: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, tt.cfg.GetLakehouseAlias())
		})
	}
}
