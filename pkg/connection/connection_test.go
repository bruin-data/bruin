package connection

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/bruin-data/bruin/pkg/abraflexi"
	"github.com/bruin-data/bruin/pkg/adapty"
	"github.com/bruin-data/bruin/pkg/avalara"
	"github.com/bruin-data/bruin/pkg/bamboohr"
	"github.com/bruin-data/bruin/pkg/bigquery"
	"github.com/bruin-data/bruin/pkg/clevertap"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/confluence"
	"github.com/bruin-data/bruin/pkg/deel"
	"github.com/bruin-data/bruin/pkg/elevenx"
	"github.com/bruin-data/bruin/pkg/emr_serverless"
	"github.com/bruin-data/bruin/pkg/exchangeratesapi"
	"github.com/bruin-data/bruin/pkg/fakturoid"
	"github.com/bruin-data/bruin/pkg/gong"
	"github.com/bruin-data/bruin/pkg/gorgias"
	"github.com/bruin-data/bruin/pkg/hana"
	"github.com/bruin-data/bruin/pkg/lumify"
	"github.com/bruin-data/bruin/pkg/mongo"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/mysql"
	"github.com/bruin-data/bruin/pkg/notion"
	"github.com/bruin-data/bruin/pkg/okta"
	"github.com/bruin-data/bruin/pkg/outreach"
	"github.com/bruin-data/bruin/pkg/personio"
	"github.com/bruin-data/bruin/pkg/pitchapi"
	"github.com/bruin-data/bruin/pkg/postgres"
	"github.com/bruin-data/bruin/pkg/sageintacct"
	"github.com/bruin-data/bruin/pkg/satismeter"
	"github.com/bruin-data/bruin/pkg/sharepoint"
	"github.com/bruin-data/bruin/pkg/shopify"
	"github.com/bruin-data/bruin/pkg/sklik"
	"github.com/bruin-data/bruin/pkg/snowflake"
	"github.com/bruin-data/bruin/pkg/sumble"
	"github.com/bruin-data/bruin/pkg/twenty"
	"github.com/bruin-data/bruin/pkg/vitally"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

func TestManager_GetConnection(t *testing.T) {
	t.Parallel()

	existingDB := new(bigquery.Client)
	m := Manager{
		AllConnectionDetails: map[string]any{},
		BigQuery: map[string]*bigquery.Client{
			"another":  new(bigquery.Client),
			"existing": existingDB,
		},
		availableConnections: map[string]any{
			"another":  new(bigquery.Client),
			"existing": existingDB,
		},
	}

	tests := []struct {
		name           string
		connectionName string
		want           bigquery.DB
		wantErr        bool
	}{
		{
			name:           "should return error when no connections are found",
			connectionName: "non-existing",
			wantErr:        true,
		},
		{
			name:           "should find the correct connection",
			connectionName: "existing",
			want:           existingDB,
			wantErr:        false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, ok := m.GetConnection(tt.connectionName).(bigquery.DB)
			if tt.wantErr {
				assert.False(t, ok)
				assert.Nil(t, got)
			} else {
				assert.True(t, ok)
				assert.NotNil(t, got)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestManager_AddBqConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		availableConnections: make(map[string]any),
		AllConnectionDetails: map[string]any{},
	}

	res := m.GetConnection("test")
	assert.Nil(t, res)

	connection := &config.GoogleCloudPlatformConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		ProjectID:          "test",
	}
	connection.SetCredentials(&google.Credentials{
		ProjectID: "some-project-id",
		TokenSource: oauth2.StaticTokenSource(&oauth2.Token{
			AccessToken: "some-token",
		}),
	})

	err := m.AddBqConnectionFromConfig(connection)
	if err != nil {
		assert.NotContains(t, err.Error(), "credentials are required")
	}

	connectionResult := m.GetConnection("test")
	_ = connectionResult
}

func TestManager_AddPgConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	res := m.GetConnection("test")
	assert.Nil(t, res)

	configuration := &config.PostgresConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Host:               "somehost",
		Username:           "user",
		Password:           "pass",
		Database:           "db",
		Port:               15432,
		SslMode:            "disable",
		PoolMaxConns:       10,
	}

	err := m.AddPgConnectionFromConfig(t.Context(), configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(postgres.PgClient)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func TestManager_AddRedshiftConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	res, ok := m.GetConnection("test").(postgres.PgClient)
	assert.False(t, ok)
	assert.Nil(t, res)

	configuration := &config.RedshiftConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Host:               "somehost",
		Username:           "user",
		Password:           "pass",
		Database:           "db",
		Port:               15432,
		SslMode:            "disable",
	}

	err := m.AddRedshiftConnectionFromConfig(t.Context(), configuration)
	require.NoError(t, err)

	res, ok = m.GetConnection("test").(postgres.PgClient)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func TestManager_AddMsSQLConnectionFromConfigConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	res := m.GetConnection("test")
	assert.Nil(t, res)

	configuration := &config.MsSQLConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Host:               "somehost",
		Username:           "user",
		Password:           "pass",
		Database:           "db",
		Port:               15432,
	}

	err := m.AddMsSQLConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(mssql.MsClient)

	assert.True(t, ok)
	assert.NotNil(t, res)
}

func TestManager_AddMongoConnectionFromConfigConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	res := m.GetConnection("test")

	assert.Nil(t, res)

	configuration := &config.MongoConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Host:               "somehost",
		Username:           "user",
		Password:           "pass",
		Database:           "db",
		Port:               15432,
	}

	err := m.AddMongoConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(mongo.MongoConnection)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func TestManager_AddMySqlConnectionFromConfigConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
		Mysql:                make(map[string]*mysql.Client),
	}

	res := m.GetConnection("test")
	assert.Nil(t, res)

	configuration := &config.MySQLConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Host:               "somehost",
		Username:           "user",
		Password:           "pass",
		Database:           "db",
		Port:               15432,
	}

	m.Mysql[configuration.Name] = new(mysql.Client)
	m.availableConnections[configuration.Name] = m.Mysql[configuration.Name]

	res, ok := m.GetConnection("test").(mysql.DB)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func TestManager_AddVitessConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.VitessConnection{
		Name:     "test",
		Host:     "vtgate.internal",
		Username: "user",
		Password: "pass",
		Database: "commerce",
		Port:     15306,
		GrpcPort: 15991,
	}

	err := m.AddVitessConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*mysql.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "vitess://user:pass@vtgate.internal:15306/commerce?grpc_port=15991", uri)
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func TestManager_AddPlanetScaleConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.PlanetScaleConnection{
		Name:     "test",
		Host:     "aws.connect.psdb.cloud",
		Username: "user",
		Password: "pass",
		Database: "psdb",
		Port:     3306,
	}

	err := m.AddPlanetScaleConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*mysql.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "ps_mysql://user:pass@aws.connect.psdb.cloud:3306/psdb", uri)
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func TestManager_AddNotionConnectionFromConfigConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	res := m.GetConnection("test")
	assert.Nil(t, res)

	configuration := &config.NotionConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "xXXXXxxxxxYYY	",
	}

	err := m.AddNotionConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*notion.Client)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func TestManager_AddShopiyConnectionFromConfigConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	res := m.GetConnection("test")
	assert.Nil(t, res)

	configuration := &config.ShopifyConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "xXXXXxxxxxYYY",
		URL:                "testxxx",
	}

	err := m.AddShopifyConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*shopify.Client)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func TestManager_AddGorgiasConnectionFromConfigConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	res := m.GetConnection("test")
	assert.Nil(t, res)

	configuration := &config.GorgiasConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "xXXXXxxxxxYYY",
		Domain:             "domain",
		Email:              "email",
	}

	err := m.AddGorgiasConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*gorgias.Client)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func TestManager_AddHANAConnectionFromConfigConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	res := m.GetConnection("test")
	assert.Nil(t, res)

	configuration := &config.HANAConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Username:           "user",
		Password:           "pass",
		Host:               "somehost",
		Port:               15432,
		Database:           "db",
	}

	err := m.AddHANAConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*hana.Client)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func Test_AddEMRServerlessConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}
	res := m.GetConnection("test")
	assert.Nil(t, res)

	cfg := &config.EMRServerlessConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		AccessKey:          "AKIAEXAMPLE",
		SecretKey:          "SECRETKEYEXAMPLE",
		ApplicationID:      "application-id",
		ExecutionRole:      "execution-role",
		Region:             "us-east-1",
	}

	err := m.AddEMRServerlessConnectionFromConfig(cfg)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*emr_serverless.Client)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func Test_AddSharePointConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	maxFiles := int64(0)
	configuration := &config.SharePointConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		TenantID:           "tenant-id",
		ClientID:           "client-id",
		ClientSecret:       "client-secret",
		Hostname:           "example.sharepoint.com",
		Site:               "sites/Example",
		Library:            "Documents",
		MaxFiles:           &maxFiles,
		DownloadTimeout:    "30m",
	}

	err := m.AddSharePointConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*sharepoint.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "sharepoint://?")
	assert.Contains(t, uri, "max_files=0")
	assert.Contains(t, uri, "download_timeout=30m")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddAdaptyConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	lookbackDays := 0
	configuration := &config.AdaptyConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "secret_live_123",
		LookbackDays:       &lookbackDays,
		Timezone:           "Europe/Istanbul",
	}

	err := m.AddAdaptyConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*adapty.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "adapty://?")
	assert.Contains(t, uri, "api_key=secret_live_123")
	assert.Contains(t, uri, "lookback_days=0")
	assert.Contains(t, uri, "timezone=Europe%2FIstanbul")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddSklikConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	userID := int64(456)
	configuration := &config.SklikConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Token:              "token-123",
		UserID:             &userID,
	}

	err := m.AddSklikConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*sklik.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "sklik://?")
	assert.Contains(t, uri, "token=token-123")
	assert.Contains(t, uri, "user_id=456")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddSumbleConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.SumbleConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "key-123",
	}

	err := m.AddSumbleConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*sumble.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "sumble://?")
	assert.Contains(t, uri, "api_key=key-123")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddTwentyConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.TwentyConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Host:               "api.twenty.com",
		APIKey:             "eyJ123",
	}

	err := m.AddTwentyConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*twenty.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "twenty://api.twenty.com?")
	assert.Contains(t, uri, "api_key=eyJ123")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddAbraFlexiConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.AbraFlexiConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Host:               "example.flexibee.eu",
		Username:           "api-user",
		Password:           "secret",
		Company:            "acme_s_r_o_",
	}

	err := m.AddAbraFlexiConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*abraflexi.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "abra://example.flexibee.eu?")
	assert.Contains(t, uri, "company=acme_s_r_o_")
	assert.Contains(t, uri, "username=api-user")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddExchangeRatesAPIConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.ExchangeRatesAPIConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		AccessKey:          "secret-key",
		Base:               "CZK",
	}

	err := m.AddExchangeRatesAPIConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*exchangeratesapi.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "exchangeratesapi://?access_key=secret-key&base=CZK", uri)
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddFakturoidConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.FakturoidConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		ClientID:           "cid",
		ClientSecret:       "csecret",
		Slug:               "acme",
		UserAgent:          "MyCompany (billing@mycompany.com)",
	}

	err := m.AddFakturoidConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*fakturoid.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "fakturoid://?")
	assert.Contains(t, uri, "slug=acme")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddLumifyConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.LumifyConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "lmfy-secret",
		Sport:              "nba",
	}

	err := m.AddLumifyConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*lumify.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "lumify://?api_key=lmfy-secret&sport=nba", uri)
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddBambooHRConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.BambooHRConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		CompanyDomain:      "acme",
		APIKey:             "secret",
	}

	err := m.AddBambooHRConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*bamboohr.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "bamboohr://acme?api_key=secret", uri)
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddSatisMeterConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.SatisMeterConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "sm_abc123",
		ProjectID:          "proj-1",
	}

	err := m.AddSatisMeterConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*satismeter.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "satismeter://?")
	assert.Contains(t, uri, "api_key=sm_abc123")
	assert.Contains(t, uri, "project_id=proj-1")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddDeelConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.DeelConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "deel_abc123",
		Environment:        "sandbox",
	}

	err := m.AddDeelConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*deel.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "deel://?")
	assert.Contains(t, uri, "api_key=deel_abc123")
	assert.Contains(t, uri, "environment=sandbox")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddCleverTapConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.CleverTapConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		AccountID:          "test-account-id",
		Passcode:           "test-passcode",
		Region:             "in1",
		Timezone:           "Asia/Kolkata",
	}

	err := m.AddCleverTapConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*clevertap.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Contains(t, uri, "clevertap://?")
	assert.Contains(t, uri, "account_id=test-account-id")
	assert.Contains(t, uri, "passcode=test-passcode")
	assert.Contains(t, uri, "region=in1")
	assert.Contains(t, uri, "timezone=Asia%2FKolkata")
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func Test_AddOktaConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.OktaConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Domain:             "dev-123456.okta.com",
		APIKey:             "test-api-key",
	}

	err := m.AddOktaConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*okta.Client)
	require.True(t, ok)
	require.NotNil(t, res)

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "okta://dev-123456.okta.com?api_key=test-api-key", uri)
	assert.Equal(t, configuration, m.GetConnectionDetails("test"))
}

func TestNewManagerFromConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		cm     *config.Config
		env    map[string]string
		want   *Manager
		errors []error
	}{
		{
			name: "create manager from a simple config",
			cm: &config.Config{
				SelectedEnvironment: &config.Environment{
					Connections: &config.Connections{
						Personio: []config.PersonioConnection{
							{
								ConnectionMetadata: config.ConnectionMetadata{Name: "key1"},
								ClientID:           "id1",
								ClientSecret:       "secret1",
							},
							{
								ConnectionMetadata: config.ConnectionMetadata{Name: "key2"},
								ClientID:           "val1_${PERSONIO_CLIENT_ID}_val2",
								ClientSecret:       "${PERSONIO_CLIENT_SECRET}",
							},
							{
								ConnectionMetadata: config.ConnectionMetadata{Name: "key3"},
								ClientID:           "${MISSING_PERSONIO_CLIENT_ID}",
								ClientSecret:       "${MISSING_PERSONIO_CLIENT_SECRET}",
							},
						},
					},
				},
			},
			env: map[string]string{
				"PERSONIO_CLIENT_ID":     "id2",
				"PERSONIO_CLIENT_SECRET": "secret2",
			},
			want: &Manager{
				AllConnectionDetails: map[string]any{
					"key1": &config.PersonioConnection{
						ConnectionMetadata: config.ConnectionMetadata{Name: "key1"},
						ClientID:           "id1",
						ClientSecret:       "secret1",
					},
					"key2": &config.PersonioConnection{
						ConnectionMetadata: config.ConnectionMetadata{Name: "key2"},
						ClientID:           "val1_id2_val2",
						ClientSecret:       "secret2",
					},
					"key3": &config.PersonioConnection{
						ConnectionMetadata: config.ConnectionMetadata{Name: "key3"},
						ClientID:           "",
						ClientSecret:       "",
					},
				},
				availableConnections: map[string]any{
					"key1": personio.NewClient(personio.Config{
						ClientID:     "id1",
						ClientSecret: "secret1",
					}),
					"key2": personio.NewClient(personio.Config{
						ClientID:     "val1_id2_val2",
						ClientSecret: "secret2",
					}),
					"key3": personio.NewClient(personio.Config{
						ClientID:     "",
						ClientSecret: "",
					}),
				},
				connectionTypes: map[string]string{
					"key1": "personio",
					"key2": "personio",
					"key3": "personio",
				},
				Personio: map[string]*personio.Client{
					"key1": personio.NewClient(personio.Config{
						ClientID:     "id1",
						ClientSecret: "secret1",
					}),
					"key2": personio.NewClient(personio.Config{
						ClientID:     "val1_id2_val2",
						ClientSecret: "secret2",
					}),
					"key3": personio.NewClient(personio.Config{
						ClientID:     "",
						ClientSecret: "",
					}),
				},
			},
			errors: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for k, v := range tt.env {
				os.Setenv(k, v) //nolint
			}
			got, errors := NewManagerFromConfig(tt.cm)
			assert.Equalf(t, tt.want, got, "NewManagerFromConfig(%v)", tt.cm)
			assert.Equalf(t, tt.errors, errors, "NewManagerFromConfig(%v)", tt.cm)
		})
	}
}

func TestManager_GetSfConnection(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		Snowflake: map[string]*snowflake.DB{
			"existing": {},
		},
		availableConnections: map[string]any{
			"existing": &snowflake.DB{},
		},
	}

	tests := []struct {
		name           string
		connectionName string
		wantErr        bool
	}{
		{
			name:           "should return error when no connections are found",
			connectionName: "non-existing",
			wantErr:        true,
		},
		{
			name:           "should find the correct connection",
			connectionName: "existing",
			wantErr:        false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := m.GetConnection(tt.connectionName).(snowflake.SfClient)
			if tt.wantErr {
				assert.False(t, ok)
				assert.Nil(t, got)
			} else {
				assert.True(t, ok)
				assert.NotNil(t, got)
			}
		})
	}
}

func TestManager_GetSfConnectionWithWarehouse(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: map[string]any{},
	}
	require.NoError(t, m.AddSfConnectionFromConfig(&config.SnowflakeConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "sf"},
		Account:            "acc",
		Username:           "user",
		Password:           "pass",
		Region:             "eu-west1",
		Warehouse:          "DEFAULT_WH",
	}))

	base := m.Snowflake["sf"]

	t.Run("empty warehouse returns the default connection", func(t *testing.T) {
		t.Parallel()
		got, err := m.GetSfConnectionWithWarehouse("sf", "")
		require.NoError(t, err)
		assert.Same(t, base, got)
	})

	t.Run("warehouse equal to the default returns the default connection", func(t *testing.T) {
		t.Parallel()
		got, err := m.GetSfConnectionWithWarehouse("sf", "default_wh") // case-insensitive match of DEFAULT_WH
		require.NoError(t, err)
		assert.Same(t, base, got)
	})

	t.Run("override returns a distinct, cached connection", func(t *testing.T) {
		t.Parallel()
		override, err := m.GetSfConnectionWithWarehouse("sf", "BIG_WH")
		require.NoError(t, err)
		require.NotNil(t, override)
		assert.NotSame(t, base, override)

		again, err := m.GetSfConnectionWithWarehouse("sf", "BIG_WH")
		require.NoError(t, err)
		assert.Same(t, override, again, "the overridden connection should be cached and reused")
	})

	t.Run("unknown connection returns an error", func(t *testing.T) {
		t.Parallel()
		_, err := m.GetSfConnectionWithWarehouse("missing", "BIG_WH")
		require.Error(t, err)
	})
}

func TestManager_AddGenericConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}
	res := m.GetConnection("test")
	assert.Nil(t, res)

	configuration := &config.GenericConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Value:              "somevalue",
	}

	err := m.AddGenericConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*config.GenericConnection)
	assert.True(t, ok)
	assert.NotNil(t, res)
}

func TestManager_AddKafkaConnectionFromConfigIsConcurrencySafe(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	// Connections are loaded in parallel, so every writer of the shared maps has
	// to hold the mutex; a single unsynchronized writer takes the whole process
	// down with "fatal error: concurrent map writes".
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(2)

		go func() {
			defer wg.Done()
			assert.NoError(t, m.AddKafkaConnectionFromConfig(&config.KafkaConnection{
				ConnectionMetadata: config.ConnectionMetadata{Name: fmt.Sprintf("kafka-%d", i)},
				BootstrapServers:   "localhost:9092",
				GroupID:            "g1",
			}))
		}()

		go func() {
			defer wg.Done()
			assert.NoError(t, m.AddGenericConnectionFromConfig(&config.GenericConnection{
				ConnectionMetadata: config.ConnectionMetadata{Name: fmt.Sprintf("generic-%d", i)},
				Value:              "somevalue",
			}))
		}()
	}
	wg.Wait()

	assert.Len(t, m.availableConnections, 100)
	assert.Len(t, m.AllConnectionDetails, 100)
}

func TestManager_AddInfluxDBConnectionFromConfigStoresConnectionDetails(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	limit := 2
	configuration := &config.InfluxDBConnection{
		ConnectionMetadata: config.ConnectionMetadata{
			Name:                "test",
			MaxConcurrentAssets: &limit,
		},
		Host:   "localhost",
		Port:   8086,
		Token:  "token",
		Org:    "org",
		Bucket: "metrics",
		Secure: "false",
	}

	err := m.AddInfluxDBConnectionFromConfig(configuration)
	require.NoError(t, err)

	assert.NotNil(t, m.GetConnection("test"))
	assert.Same(t, configuration, m.GetConnectionDetails("test"))
}

func TestManager_AddOdooConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	assert.Nil(t, m.GetConnection("test"))

	configuration := &config.OdooConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Host:               "mycompany.odoo.com",
		Port:               8443,
		APIKey:             "key_123",
		Database:           "mycompany",
		Username:           "me@example.com",
	}

	err := m.AddOdooConnectionFromConfig(configuration)
	require.NoError(t, err)

	res := m.GetConnection("test")
	require.NotNil(t, res)
	assert.Same(t, m.Odoo["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := m.Odoo["test"].GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "odoo://mycompany.odoo.com:8443?api_key=key_123&database=mycompany&username=me%40example.com", uri)
}

func TestManager_AddBreezyHRConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.BreezyHRConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "breezy_pat_123",
		CompanyID:          "abc123",
	}

	require.NoError(t, m.AddBreezyHRConnectionFromConfig(configuration))

	res := m.GetConnection("test")
	require.NotNil(t, res)
	assert.Same(t, m.BreezyHR["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := m.BreezyHR["test"].GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "breezyhr://?api_key=breezy_pat_123&company_id=abc123", uri)
}

func TestManager_AddPeeringDBConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.PeeringDBConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "abc.123",
	}

	require.NoError(t, m.AddPeeringDBConnectionFromConfig(configuration))

	res := m.GetConnection("test")
	require.NotNil(t, res)
	assert.Same(t, m.PeeringDB["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := m.PeeringDB["test"].GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "peeringdb://?api_key=abc.123", uri)
}

func TestManager_AddBrevoConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.BrevoConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "xkeysib-abc123",
	}

	require.NoError(t, m.AddBrevoConnectionFromConfig(configuration))

	res := m.GetConnection("test")
	require.NotNil(t, res)
	assert.Same(t, m.Brevo["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := m.Brevo["test"].GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "brevo://?api_key=xkeysib-abc123", uri)
}

func TestManager_AddConcurConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.ConcurConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		ClientID:           "cid",
		ClientSecret:       "secret",
		RefreshToken:       "rt",
		Geolocation:        "emea",
	}

	require.NoError(t, m.AddConcurConnectionFromConfig(configuration))

	res := m.GetConnection("test")
	require.NotNil(t, res)
	assert.Same(t, m.Concur["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := m.Concur["test"].GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "concur://?client_id=cid&client_secret=secret&geolocation=emea&refresh_token=rt", uri)
}

func TestManager_AddTaskadeConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.TaskadeConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "tsk_abc",
	}

	require.NoError(t, m.AddTaskadeConnectionFromConfig(configuration))
	assert.Same(t, m.Taskade["test"], m.GetConnection("test"))

	uri, err := m.Taskade["test"].GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "taskade://?api_key=tsk_abc", uri)
}

func TestManager_AddIggyConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.IggyConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Host:               "localhost",
		Username:           "iggy",
		Password:           "secret",
		Stream:             "shop",
	}

	require.NoError(t, m.AddIggyConnectionFromConfig(configuration))
	assert.Same(t, m.Iggy["test"], m.GetConnection("test"))
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := m.Iggy["test"].GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "iggy://iggy:secret@localhost:8090?stream=shop", uri)
}

func TestManager_AddVitallyConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.VitallyConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "sk_live_123",
		Subdomain:          "acme",
	}

	require.NoError(t, m.AddVitallyConnectionFromConfig(configuration))

	res, ok := m.GetConnection("test").(*vitally.Client)
	require.True(t, ok)
	assert.Same(t, m.Vitally["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "vitally://?api_key=sk_live_123&subdomain=acme", uri)
}

func TestManager_AddGongConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.GongConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		AccessKey:          "gong-key",
		AccessKeySecret:    "gong-secret",
	}

	require.NoError(t, m.AddGongConnectionFromConfig(configuration))

	res, ok := m.GetConnection("test").(*gong.Client)
	require.True(t, ok)
	assert.Same(t, m.Gong["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "gong://?access_key=gong-key&access_key_secret=gong-secret", uri)
}

func TestManager_AddOutreachConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.OutreachConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		ClientID:           "cid",
		ClientSecret:       "csecret",
		RefreshToken:       "rtoken",
	}

	require.NoError(t, m.AddOutreachConnectionFromConfig(configuration))

	res, ok := m.GetConnection("test").(*outreach.Client)
	require.True(t, ok)
	assert.Same(t, m.Outreach["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "outreach://?client_id=cid&client_secret=csecret&refresh_token=rtoken", uri)
}

func TestManager_AddConfluenceConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.ConfluenceConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Domain:             "company.atlassian.net",
		Email:              "user@company.com",
		APIToken:           "conf-token",
		BodyFormat:         "storage",
	}

	require.NoError(t, m.AddConfluenceConnectionFromConfig(configuration))

	res, ok := m.GetConnection("test").(*confluence.Client)
	require.True(t, ok)
	assert.Same(t, m.Confluence["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "confluence://company.atlassian.net?api_token=conf-token&body_format=storage&email=user%40company.com", uri)
}

func TestManager_AddSageIntacctConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.SageIntacctConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		ClientID:           "abc.app.sage.com",
		ClientSecret:       "csecret",
		Username:           "api_user@acme",
		Entity:             "US-100",
	}

	require.NoError(t, m.AddSageIntacctConnectionFromConfig(configuration))

	res, ok := m.GetConnection("test").(*sageintacct.Client)
	require.True(t, ok)
	assert.Same(t, m.SageIntacct["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "sageintacct://?client_id=abc.app.sage.com&client_secret=csecret&entity=US-100&username=api_user%40acme", uri)
}

func TestManager_AddAvalaraConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.AvalaraConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		AccountID:          "1100012345",
		LicenseKey:         "lic-key",
		Environment:        "sandbox",
	}

	require.NoError(t, m.AddAvalaraConnectionFromConfig(configuration))

	res, ok := m.GetConnection("test").(*avalara.Client)
	require.True(t, ok)
	assert.Same(t, m.Avalara["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "avalara://?account_id=1100012345&environment=sandbox&license_key=lic-key", uri)
}

func TestManager_AddElevenXConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.ElevenXConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "11x-key",
		OrgID:              "org-1",
	}

	require.NoError(t, m.AddElevenXConnectionFromConfig(configuration))

	res, ok := m.GetConnection("test").(*elevenx.Client)
	require.True(t, ok)
	assert.Same(t, m.ElevenX["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "11x://?api_key=11x-key&org_id=org-1", uri)
}

func TestManager_AddPitchAPIConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.PitchAPIConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "pk_live_abc",
		League:             "l_B8x2K9",
		Season:             "2025/2026",
	}

	require.NoError(t, m.AddPitchAPIConnectionFromConfig(configuration))

	res, ok := m.GetConnection("test").(*pitchapi.Client)
	require.True(t, ok)
	assert.Same(t, m.PitchAPI["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := res.GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "pitchapi://?api_key=pk_live_abc&league=l_B8x2K9&season=2025%2F2026", uri)
}

func TestManager_AddPrivatusConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	configuration := &config.PrivatusConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		APIKey:             "pat_123",
		SiteIDs:            []string{"pa_AB12", "pa_CD34"},
	}

	require.NoError(t, m.AddPrivatusConnectionFromConfig(configuration))

	res := m.GetConnection("test")
	require.NotNil(t, res)
	assert.Same(t, m.Privatus["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := m.Privatus["test"].GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "privatus://?api_key=pat_123&site_ids=pa_AB12%2Cpa_CD34", uri)
}

func TestManager_AddCouchDBConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	assert.Nil(t, m.GetConnection("test"))

	configuration := &config.CouchDBConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		Username:           "admin",
		Password:           "password",
		Host:               "localhost",
		Port:               5984,
	}

	err := m.AddCouchDBConnectionFromConfig(configuration)
	require.NoError(t, err)

	res := m.GetConnection("test")
	require.NotNil(t, res)
	assert.Same(t, m.CouchDB["test"], res)
	assert.Same(t, configuration, m.GetConnectionDetails("test"))

	uri, err := m.CouchDB["test"].GetIngestrURI()
	require.NoError(t, err)
	assert.Equal(t, "couchdb://admin:password@localhost:5984", uri)
}

func TestManager_AddAwsConnectionFromConfig(t *testing.T) {
	t.Parallel()

	m := Manager{
		AllConnectionDetails: map[string]any{},
		availableConnections: make(map[string]any),
	}

	res := m.GetConnection("test")
	assert.Nil(t, res)

	configuration := &config.AwsConnection{
		ConnectionMetadata: config.ConnectionMetadata{Name: "test"},
		AccessKey:          "AKIAEXAMPLE",
		SecretKey:          "SECRETKEYEXAMPLE",
	}

	err := m.AddAwsConnectionFromConfig(configuration)
	require.NoError(t, err)

	res, ok := m.GetConnection("test").(*config.AwsConnection)
	assert.True(t, ok)
	assert.NotNil(t, res)

	awsConn, ok := res.(*config.AwsConnection)
	assert.True(t, ok)
	assert.Equal(t, "test", awsConn.Name)
	assert.Equal(t, "AKIAEXAMPLE", awsConn.AccessKey)
	assert.Equal(t, "SECRETKEYEXAMPLE", awsConn.SecretKey)
}

func Test_convertPKCS1ToPKCS8(t *testing.T) {
	t.Parallel()

	// Generate a test RSA private key
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	// Create PKCS#1 formatted key
	pkcs1Bytes := x509.MarshalPKCS1PrivateKey(privateKey)
	pkcs1Block := &pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: pkcs1Bytes,
	}
	pkcs1PEM := string(pem.EncodeToMemory(pkcs1Block))

	// Create PKCS#8 formatted key for comparison
	pkcs8Bytes, err := x509.MarshalPKCS8PrivateKey(privateKey)
	require.NoError(t, err)
	pkcs8Block := &pem.Block{
		Type:  "PRIVATE KEY",
		Bytes: pkcs8Bytes,
	}
	pkcs8PEM := string(pem.EncodeToMemory(pkcs8Block))

	tests := []struct {
		name     string
		input    string
		expected string
		validate func(t *testing.T, result string)
	}{
		{
			name:     "valid PKCS#1 key should be converted to PKCS#8",
			input:    pkcs1PEM,
			expected: "", // We'll validate this differently since exact output may vary
			validate: func(t *testing.T, result string) {
				// Verify the result is in PKCS#8 format
				block, _ := pem.Decode([]byte(result))
				require.NotNil(t, block)
				assert.Equal(t, "PRIVATE KEY", block.Type)

				// Verify we can parse it as PKCS#8
				parsedKey, err := x509.ParsePKCS8PrivateKey(block.Bytes)
				require.NoError(t, err)

				// Verify it's the same RSA key
				rsaKey, ok := parsedKey.(*rsa.PrivateKey)
				require.True(t, ok)
				assert.True(t, privateKey.Equal(rsaKey))
			},
		},
		{
			name:     "already PKCS#8 key should remain unchanged",
			input:    pkcs8PEM,
			expected: pkcs8PEM,
			validate: func(t *testing.T, result string) {
				assert.Equal(t, pkcs8PEM, result)
			},
		},
		{
			name:     "empty string should remain unchanged",
			input:    "",
			expected: "",
			validate: func(t *testing.T, result string) {
				assert.Empty(t, result)
			},
		},
		{
			name:     "invalid PEM should remain unchanged",
			input:    "not a valid PEM",
			expected: "not a valid PEM",
			validate: func(t *testing.T, result string) {
				assert.Equal(t, "not a valid PEM", result)
			},
		},
		{
			name: "malformed PKCS#1 key should remain unchanged",
			input: `-----BEGIN RSA PRIVATE KEY-----
invalid data here
-----END RSA PRIVATE KEY-----`,
			expected: `-----BEGIN RSA PRIVATE KEY-----
invalid data here
-----END RSA PRIVATE KEY-----`,
			validate: func(t *testing.T, result string) {
				expected := `-----BEGIN RSA PRIVATE KEY-----
invalid data here
-----END RSA PRIVATE KEY-----`
				assert.Equal(t, expected, result)
			},
		},
		{
			name: "non-RSA key type should remain unchanged",
			input: `-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg
-----END PRIVATE KEY-----`,
			expected: `-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg
-----END PRIVATE KEY-----`,
			validate: func(t *testing.T, result string) {
				expected := `-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg
-----END PRIVATE KEY-----`
				assert.Equal(t, expected, result)
			},
		},
		{
			name: "certificate (non-private key) should remain unchanged",
			input: `-----BEGIN CERTIFICATE-----
MIIB...
-----END CERTIFICATE-----`,
			expected: `-----BEGIN CERTIFICATE-----
MIIB...
-----END CERTIFICATE-----`,
			validate: func(t *testing.T, result string) {
				expected := `-----BEGIN CERTIFICATE-----
MIIB...
-----END CERTIFICATE-----`
				assert.Equal(t, expected, result)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result := convertPKCS1ToPKCS8(tt.input)

			if tt.expected != "" {
				assert.Equal(t, tt.expected, result)
			}

			if tt.validate != nil {
				tt.validate(t, result)
			}
		})
	}
}

func Test_convertPKCS1ToPKCS8_Integration(t *testing.T) {
	t.Parallel()

	// Test that demonstrates the actual conversion working end-to-end
	t.Run("full conversion flow", func(t *testing.T) {
		t.Parallel()

		// Generate a real RSA key
		privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)

		// Convert to PKCS#1 PEM
		pkcs1Bytes := x509.MarshalPKCS1PrivateKey(privateKey)
		pkcs1Block := &pem.Block{
			Type:  "RSA PRIVATE KEY",
			Bytes: pkcs1Bytes,
		}
		pkcs1PEM := string(pem.EncodeToMemory(pkcs1Block))

		// Convert using our function
		result := convertPKCS1ToPKCS8(pkcs1PEM)

		// Verify the result
		assert.NotEqual(t, pkcs1PEM, result, "Output should be different from input")
		assert.Contains(t, result, "-----BEGIN PRIVATE KEY-----")
		assert.Contains(t, result, "-----END PRIVATE KEY-----")
		assert.NotContains(t, result, "RSA PRIVATE KEY")

		// Parse the result and verify it's the same key
		block, _ := pem.Decode([]byte(result))
		require.NotNil(t, block)

		parsedKey, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		require.NoError(t, err)

		rsaKey, ok := parsedKey.(*rsa.PrivateKey)
		require.True(t, ok)
		assert.True(t, privateKey.Equal(rsaKey))
	})
}

// TestManagerMapsStayPaired: every connection in availableConnections (embedder)
// must also be in AllConnectionDetails (masker), or its credential could go unmasked.
func TestManagerMapsStayPaired(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		SelectedEnvironment: &config.Environment{
			Connections: &config.Connections{
				Adjust:    []config.AdjustConnection{{ConnectionMetadata: config.ConnectionMetadata{Name: "adjust-1"}, APIKey: "k1"}},
				Stripe:    []config.StripeConnection{{ConnectionMetadata: config.ConnectionMetadata{Name: "stripe-1"}, APIKey: "k2"}},
				Chargebee: []config.ChargebeeConnection{{ConnectionMetadata: config.ConnectionMetadata{Name: "chargebee-1"}, Site: "s", APIKey: "k3"}},
			},
		},
	}
	mgr, errs := NewManagerFromConfig(cfg)
	require.Empty(t, errs)
	m, ok := mgr.(*Manager)
	require.True(t, ok)
	require.NotEmpty(t, m.availableConnections, "no connections built; test not exercising the invariant")
	for name := range m.availableConnections {
		if _, ok := m.AllConnectionDetails[name]; !ok {
			t.Errorf("connection %q is usable by the embedder but missing from AllConnectionDetails; the masker cannot see it", name)
		}
	}
}

func TestSnowflakeCustomEndpoint(t *testing.T) {
	t.Parallel()

	listenConfig := net.ListenConfig{}
	listener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })
	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)

	db, err := newSnowflakeDBFromConnection(&config.SnowflakeConnection{
		Account:  "test-account",
		Username: "test-user",
		Password: "test-password",
		Region:   "eu-west-1",
		Host:     addr.IP.String(),
		Port:     addr.Port,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reached := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		close(reached)
		cancel()
		_ = conn.Close()
	}()

	// Stop at the TCP connection: this tests endpoint routing without needing
	// Snowflake credentials, a trusted TLS certificate, or a login response.
	require.Error(t, db.Ping(ctx))
	select {
	case <-reached:
	default:
		t.Fatal("Snowflake did not connect to the configured host and port")
	}
}

func TestSnowflakeReadOnlyConnection(t *testing.T) {
	t.Parallel()
	db, err := newSnowflakeDBFromConnection(&config.SnowflakeConnection{
		Account: "test", Username: "test", Password: "test", ReadOnly: true,
	})
	require.NoError(t, err)
	_, err = db.GetIngestrURI()
	require.ErrorContains(t, err, "read-only")
}

func TestValidateDuckDBQuack(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		conn    config.DuckDBConnection
		wantErr string
	}{
		{name: "local file", conn: config.DuckDBConnection{Path: "a.db", ReadOnly: true}},
		{name: "quack", conn: config.DuckDBConnection{Quack: true, Host: "localhost", Port: 9494, Token: "abc", DisableSSL: true}},
		{name: "host without quack", conn: config.DuckDBConnection{Path: "a.db", Host: "localhost"}, wantErr: "only be used with quack: true"},
		{name: "token without quack", conn: config.DuckDBConnection{Path: "a.db", Token: "abc"}, wantErr: "only be used with quack: true"},
		{name: "disable_ssl without quack", conn: config.DuckDBConnection{Path: "a.db", DisableSSL: true}, wantErr: "only be used with quack: true"},
		{name: "quack without host", conn: config.DuckDBConnection{Quack: true, Token: "abc"}, wantErr: "host and token are required"},
		{name: "quack without token", conn: config.DuckDBConnection{Quack: true, Host: "localhost"}, wantErr: "host and token are required"},
		{name: "quack with path", conn: config.DuckDBConnection{Quack: true, Host: "localhost", Token: "abc", Path: "a.db"}, wantErr: "cannot be used with quack: true"},
		{name: "quack with lakehouse", conn: config.DuckDBConnection{Quack: true, Host: "localhost", Token: "abc", Lakehouse: &config.LakehouseConfig{}}, wantErr: "cannot be used with quack: true"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := validateDuckDBQuack(&tt.conn)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}
