package connection

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"os"
	"strings"
	"sync"

	"github.com/bruin-data/bruin/pkg/abraflexi"
	"github.com/bruin-data/bruin/pkg/adapty"
	"github.com/bruin-data/bruin/pkg/adjust"
	"github.com/bruin-data/bruin/pkg/adls"
	"github.com/bruin-data/bruin/pkg/airtable"
	"github.com/bruin-data/bruin/pkg/allium"
	"github.com/bruin-data/bruin/pkg/amplitude"
	"github.com/bruin-data/bruin/pkg/anthropic"
	"github.com/bruin-data/bruin/pkg/apifootball"
	"github.com/bruin-data/bruin/pkg/appleads"
	"github.com/bruin-data/bruin/pkg/applovin"
	"github.com/bruin-data/bruin/pkg/applovinmax"
	"github.com/bruin-data/bruin/pkg/appsflyer"
	"github.com/bruin-data/bruin/pkg/appstore"
	"github.com/bruin-data/bruin/pkg/asana"
	"github.com/bruin-data/bruin/pkg/athena"
	"github.com/bruin-data/bruin/pkg/attio"
	"github.com/bruin-data/bruin/pkg/avalara"
	"github.com/bruin-data/bruin/pkg/azureblob"
	"github.com/bruin-data/bruin/pkg/balldontlie"
	"github.com/bruin-data/bruin/pkg/bamboohr"
	"github.com/bruin-data/bruin/pkg/bigquery"
	"github.com/bruin-data/bruin/pkg/braze"
	"github.com/bruin-data/bruin/pkg/breezyhr"
	"github.com/bruin-data/bruin/pkg/brevo"
	"github.com/bruin-data/bruin/pkg/bruincloud"
	"github.com/bruin-data/bruin/pkg/cassandra"
	"github.com/bruin-data/bruin/pkg/chargebee"
	"github.com/bruin-data/bruin/pkg/chess"
	"github.com/bruin-data/bruin/pkg/clevertap"
	"github.com/bruin-data/bruin/pkg/clickhouse"
	"github.com/bruin-data/bruin/pkg/clickup"
	"github.com/bruin-data/bruin/pkg/cloudflareradar"
	"github.com/bruin-data/bruin/pkg/concur"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/confluence"
	"github.com/bruin-data/bruin/pkg/couchbase"
	"github.com/bruin-data/bruin/pkg/couchdb"
	"github.com/bruin-data/bruin/pkg/cratedb"
	csvsource "github.com/bruin-data/bruin/pkg/csv"
	"github.com/bruin-data/bruin/pkg/cursor"
	"github.com/bruin-data/bruin/pkg/customerio"
	"github.com/bruin-data/bruin/pkg/databricks"
	dataprocserverless "github.com/bruin-data/bruin/pkg/dataproc_serverless"
	"github.com/bruin-data/bruin/pkg/db2"
	"github.com/bruin-data/bruin/pkg/deel"
	"github.com/bruin-data/bruin/pkg/docebo"
	"github.com/bruin-data/bruin/pkg/doris"
	"github.com/bruin-data/bruin/pkg/dremio"
	duck "github.com/bruin-data/bruin/pkg/duckdb"
	"github.com/bruin-data/bruin/pkg/dune"
	"github.com/bruin-data/bruin/pkg/dynamodb"
	"github.com/bruin-data/bruin/pkg/elasticsearch"
	"github.com/bruin-data/bruin/pkg/elevenx"
	"github.com/bruin-data/bruin/pkg/emr_serverless"
	"github.com/bruin-data/bruin/pkg/espn"
	"github.com/bruin-data/bruin/pkg/exchangeratesapi"
	fabric "github.com/bruin-data/bruin/pkg/fabric"
	"github.com/bruin-data/bruin/pkg/facebookads"
	"github.com/bruin-data/bruin/pkg/fakturoid"
	"github.com/bruin-data/bruin/pkg/fastspring"
	"github.com/bruin-data/bruin/pkg/fireflies"
	"github.com/bruin-data/bruin/pkg/fluxx"
	"github.com/bruin-data/bruin/pkg/footballdata"
	"github.com/bruin-data/bruin/pkg/frankfurter"
	"github.com/bruin-data/bruin/pkg/freshdesk"
	"github.com/bruin-data/bruin/pkg/fundraiseup"
	"github.com/bruin-data/bruin/pkg/g2"
	"github.com/bruin-data/bruin/pkg/gcs"
	"github.com/bruin-data/bruin/pkg/github"
	"github.com/bruin-data/bruin/pkg/gitlab"
	"github.com/bruin-data/bruin/pkg/gong"
	"github.com/bruin-data/bruin/pkg/googleads"
	"github.com/bruin-data/bruin/pkg/googleanalytics"
	"github.com/bruin-data/bruin/pkg/gorgias"
	"github.com/bruin-data/bruin/pkg/granola"
	"github.com/bruin-data/bruin/pkg/gsc"
	"github.com/bruin-data/bruin/pkg/gsheets"
	"github.com/bruin-data/bruin/pkg/hana"
	"github.com/bruin-data/bruin/pkg/hostaway"
	httpsource "github.com/bruin-data/bruin/pkg/http"
	"github.com/bruin-data/bruin/pkg/hubspot"
	"github.com/bruin-data/bruin/pkg/iceberg"
	"github.com/bruin-data/bruin/pkg/iggy"
	"github.com/bruin-data/bruin/pkg/indeed"
	"github.com/bruin-data/bruin/pkg/influxdb"
	"github.com/bruin-data/bruin/pkg/intercom"
	"github.com/bruin-data/bruin/pkg/isocpulse"
	"github.com/bruin-data/bruin/pkg/jira"
	"github.com/bruin-data/bruin/pkg/jobtread"
	"github.com/bruin-data/bruin/pkg/kafka"
	"github.com/bruin-data/bruin/pkg/kalshi"
	"github.com/bruin-data/bruin/pkg/kinesis"
	"github.com/bruin-data/bruin/pkg/klaviyo"
	"github.com/bruin-data/bruin/pkg/linear"
	"github.com/bruin-data/bruin/pkg/linkedinads"
	"github.com/bruin-data/bruin/pkg/lumify"
	"github.com/bruin-data/bruin/pkg/mailchimp"
	"github.com/bruin-data/bruin/pkg/manifold"
	"github.com/bruin-data/bruin/pkg/mask"
	"github.com/bruin-data/bruin/pkg/mixpanel"
	"github.com/bruin-data/bruin/pkg/monday"
	"github.com/bruin-data/bruin/pkg/mongo"
	mongoatlas "github.com/bruin-data/bruin/pkg/mongo_atlas"
	"github.com/bruin-data/bruin/pkg/mssql"
	"github.com/bruin-data/bruin/pkg/mysql"
	"github.com/bruin-data/bruin/pkg/notion"
	"github.com/bruin-data/bruin/pkg/odoo"
	"github.com/bruin-data/bruin/pkg/okta"
	"github.com/bruin-data/bruin/pkg/onelake"
	"github.com/bruin-data/bruin/pkg/oracle"
	"github.com/bruin-data/bruin/pkg/outreach"
	"github.com/bruin-data/bruin/pkg/paddle"
	"github.com/bruin-data/bruin/pkg/payrails"
	"github.com/bruin-data/bruin/pkg/peeringdb"
	"github.com/bruin-data/bruin/pkg/personio"
	"github.com/bruin-data/bruin/pkg/phantombuster"
	"github.com/bruin-data/bruin/pkg/pinterest"
	"github.com/bruin-data/bruin/pkg/pipedrive"
	"github.com/bruin-data/bruin/pkg/pitchapi"
	"github.com/bruin-data/bruin/pkg/planetscale"
	"github.com/bruin-data/bruin/pkg/plusvibeai"
	"github.com/bruin-data/bruin/pkg/polymarket"
	"github.com/bruin-data/bruin/pkg/postgres"
	"github.com/bruin-data/bruin/pkg/posthog"
	"github.com/bruin-data/bruin/pkg/primer"
	"github.com/bruin-data/bruin/pkg/privatus"
	"github.com/bruin-data/bruin/pkg/quickbooks"
	"github.com/bruin-data/bruin/pkg/quicksight"
	"github.com/bruin-data/bruin/pkg/rabbitmq"
	"github.com/bruin-data/bruin/pkg/recurly"
	redditads "github.com/bruin-data/bruin/pkg/redditads"
	"github.com/bruin-data/bruin/pkg/revenuecat"
	"github.com/bruin-data/bruin/pkg/s3"
	"github.com/bruin-data/bruin/pkg/sageintacct"
	"github.com/bruin-data/bruin/pkg/sail"
	"github.com/bruin-data/bruin/pkg/salesforce"
	"github.com/bruin-data/bruin/pkg/satismeter"
	"github.com/bruin-data/bruin/pkg/sendgrid"
	"github.com/bruin-data/bruin/pkg/sftp"
	"github.com/bruin-data/bruin/pkg/sharepoint"
	"github.com/bruin-data/bruin/pkg/shopify"
	"github.com/bruin-data/bruin/pkg/sklik"
	"github.com/bruin-data/bruin/pkg/slack"
	"github.com/bruin-data/bruin/pkg/smartsheet"
	"github.com/bruin-data/bruin/pkg/snapchatads"
	"github.com/bruin-data/bruin/pkg/snowflake"
	"github.com/bruin-data/bruin/pkg/socrata"
	"github.com/bruin-data/bruin/pkg/solidgate"
	"github.com/bruin-data/bruin/pkg/spanner"
	"github.com/bruin-data/bruin/pkg/spark"
	"github.com/bruin-data/bruin/pkg/sqlite"
	"github.com/bruin-data/bruin/pkg/square"
	"github.com/bruin-data/bruin/pkg/starrocks"
	"github.com/bruin-data/bruin/pkg/stripe"
	"github.com/bruin-data/bruin/pkg/sumble"
	"github.com/bruin-data/bruin/pkg/surveymonkey"
	"github.com/bruin-data/bruin/pkg/tableau"
	"github.com/bruin-data/bruin/pkg/taskade"
	"github.com/bruin-data/bruin/pkg/tiktokads"
	"github.com/bruin-data/bruin/pkg/trello"
	"github.com/bruin-data/bruin/pkg/trino"
	"github.com/bruin-data/bruin/pkg/trustpilot"
	"github.com/bruin-data/bruin/pkg/twenty"
	"github.com/bruin-data/bruin/pkg/twilio"
	"github.com/bruin-data/bruin/pkg/twocheckout"
	"github.com/bruin-data/bruin/pkg/typeform"
	"github.com/bruin-data/bruin/pkg/vertica"
	"github.com/bruin-data/bruin/pkg/vitally"
	"github.com/bruin-data/bruin/pkg/vitess"
	"github.com/bruin-data/bruin/pkg/wise"
	"github.com/bruin-data/bruin/pkg/wistia"
	"github.com/bruin-data/bruin/pkg/zendesk"
	"github.com/bruin-data/bruin/pkg/zoom"
	"github.com/pkg/errors"
	"github.com/sourcegraph/conc"
)

type Manager struct {
	AllConnectionDetails map[string]any
	connectionTypes      map[string]string
	BigQuery             map[string]*bigquery.Client
	Snowflake            map[string]*snowflake.DB
	Postgres             map[string]*postgres.Client
	MsSQL                map[string]*mssql.DB
	Databricks           map[string]*databricks.DB
	ADLS                 map[string]*adls.Client
	AzureBlob            map[string]*azureblob.Client
	Fabric               map[string]*fabric.DB
	OneLake              map[string]*onelake.Client
	Mongo                map[string]*mongo.DB
	Cassandra            map[string]*cassandra.Client
	Couchbase            map[string]*couchbase.DB
	CouchDB              map[string]*couchdb.Client
	CrateDB              map[string]*cratedb.Client
	CSV                  map[string]*csvsource.Client
	Cursor               map[string]*cursor.Client
	MongoAtlas           map[string]*mongoatlas.DB
	Mysql                map[string]*mysql.Client
	Doris                map[string]*doris.Client
	Vitess               map[string]*mysql.Client
	Planetscale          map[string]*mysql.Client
	Notion               map[string]*notion.Client
	Allium               map[string]*allium.Client
	HANA                 map[string]*hana.Client
	Hostaway             map[string]*hostaway.Client
	HTTP                 map[string]*httpsource.Client
	Shopify              map[string]*shopify.Client
	Gorgias              map[string]*gorgias.Client
	G2                   map[string]*g2.Client
	Klaviyo              map[string]*klaviyo.Client
	Adjust               map[string]*adjust.Client
	Adapty               map[string]*adapty.Client
	Anthropic            map[string]*anthropic.Client
	Intercom             map[string]*intercom.Client
	Athena               map[string]*athena.DB
	Aws                  map[string]*config.AwsConnection
	FacebookAds          map[string]*facebookads.Client
	Stripe               map[string]*stripe.Client
	Paddle               map[string]*paddle.Client
	Chargebee            map[string]*chargebee.Client
	Recurly              map[string]*recurly.Client
	GitLab               map[string]*gitlab.Client
	SurveyMonkey         map[string]*surveymonkey.Client
	Typeform             map[string]*typeform.Client
	Appsflyer            map[string]*appsflyer.Client
	Kafka                map[string]*kafka.Client
	RabbitMQ             map[string]*rabbitmq.Client
	Airtable             map[string]*airtable.Client
	DuckDB               map[string]*duck.Client
	Hubspot              map[string]*hubspot.Client
	Granola              map[string]*granola.Client
	GoogleSheets         map[string]*gsheets.Client
	Chess                map[string]*chess.Client
	S3                   map[string]*s3.Client
	SharePoint           map[string]*sharepoint.Client
	Slack                map[string]*slack.Client
	Socrata              map[string]*socrata.Client
	Asana                map[string]*asana.Client
	DynamoDB             map[string]*dynamodb.Client
	Docebo               map[string]*docebo.Client
	Zendesk              map[string]*zendesk.Client
	GoogleAds            map[string]*googleads.Client
	TikTokAds            map[string]*tiktokads.Client
	SnapchatAds          map[string]*snapchatads.Client
	GitHub               map[string]*github.Client
	AppStore             map[string]*appstore.Client
	AppleAds             map[string]*appleads.Client
	Kalshi               map[string]*kalshi.Client
	LinkedInAds          map[string]*linkedinads.Client
	RedditAds            map[string]*redditads.Client
	Cloudflare           map[string]*config.CloudflareConnection
	CloudflareRadar      map[string]*cloudflareradar.Client
	Mailchimp            map[string]*mailchimp.Client
	Manifold             map[string]*manifold.Client
	Linear               map[string]*linear.Client
	RevenueCat           map[string]*revenuecat.Client
	ClickHouse           map[string]*clickhouse.Client
	GCS                  map[string]*gcs.Client
	Iceberg              map[string]*iceberg.Client
	ApplovinMax          map[string]*applovinmax.Client
	Personio             map[string]*personio.Client
	Kinesis              map[string]*kinesis.Client
	Pipedrive            map[string]*pipedrive.Client
	Polymarket           map[string]*polymarket.Client
	Mixpanel             map[string]*mixpanel.Client
	Amplitude            map[string]*amplitude.Client
	Fastspring           map[string]*fastspring.Client
	TwoCheckout          map[string]*twocheckout.Client
	Payrails             map[string]*payrails.Client
	Clickup              map[string]*clickup.Client
	Jobtread             map[string]*jobtread.Client
	Posthog              map[string]*posthog.Client
	Pinterest            map[string]*pinterest.Client
	Trustpilot           map[string]*trustpilot.Client
	QuickBooks           map[string]*quickbooks.Client
	Wise                 map[string]*wise.Client
	Wistia               map[string]*wistia.Client
	Zoom                 map[string]*zoom.Client
	Frankfurter          map[string]*frankfurter.Client
	Fluxx                map[string]*fluxx.Client
	Freshdesk            map[string]*freshdesk.Client
	Okta                 map[string]*okta.Client
	FundraiseUp          map[string]*fundraiseup.Client
	Fireflies            map[string]*fireflies.Client
	Trello               map[string]*trello.Client
	Jira                 map[string]*jira.Client
	Monday               map[string]*monday.Client
	PlusVibeAI           map[string]*plusvibeai.Client
	BruinCloud           map[string]*bruincloud.Client
	Primer               map[string]*primer.Client
	Indeed               map[string]*indeed.Client
	EMRSeverless         map[string]*emr_serverless.Client
	DataprocServerless   map[string]*dataprocserverless.Client
	GoogleAnalytics      map[string]*googleanalytics.Client
	GSC                  map[string]*gsc.Client
	AppLovin             map[string]*applovin.Client
	Sklik                map[string]*sklik.Client
	Sumble               map[string]*sumble.Client
	Twenty               map[string]*twenty.Client
	AbraFlexi            map[string]*abraflexi.Client
	ExchangeRatesAPI     map[string]*exchangeratesapi.Client
	Fakturoid            map[string]*fakturoid.Client
	Lumify               map[string]*lumify.Client
	BambooHR             map[string]*bamboohr.Client
	SatisMeter           map[string]*satismeter.Client
	Deel                 map[string]*deel.Client
	Salesforce           map[string]*salesforce.Client
	SQLite               map[string]*sqlite.Client
	DB2                  map[string]*db2.Client
	Oracle               map[string]*oracle.Client
	Phantombuster        map[string]*phantombuster.Client
	Elasticsearch        map[string]*elasticsearch.Client
	Spanner              map[string]*spanner.Client
	Solidgate            map[string]*solidgate.Client
	Square               map[string]*square.Client
	Smartsheet           map[string]*smartsheet.Client
	Attio                map[string]*attio.Client
	Sftp                 map[string]*sftp.Client
	ISOCPulse            map[string]*isocpulse.Client
	InfluxDB             map[string]*influxdb.Client
	Tableau              map[string]*tableau.Client
	QuickSight           map[string]*quicksight.Client
	Trino                map[string]*trino.Client
	StarRocks            map[string]*starrocks.Client
	Dremio               map[string]*dremio.Client
	Sail                 map[string]*sail.Client
	Spark                map[string]*spark.Client
	Dune                 map[string]*dune.Client
	Odoo                 map[string]*odoo.Client
	Privatus             map[string]*privatus.Client
	PeeringDB            map[string]*peeringdb.Client
	BreezyHR             map[string]*breezyhr.Client
	Brevo                map[string]*brevo.Client
	Taskade              map[string]*taskade.Client
	Iggy                 map[string]*iggy.Client
	Concur               map[string]*concur.Client
	Vitally              map[string]*vitally.Client
	Gong                 map[string]*gong.Client
	Outreach             map[string]*outreach.Client
	Confluence           map[string]*confluence.Client
	SageIntacct          map[string]*sageintacct.Client
	Avalara              map[string]*avalara.Client
	ElevenX              map[string]*elevenx.Client
	PitchAPI             map[string]*pitchapi.Client
	Vertica              map[string]*vertica.DB
	CustomerIo           map[string]*customerio.Client
	CleverTap            map[string]*clevertap.Client
	Sendgrid             map[string]*sendgrid.Client
	Twilio               map[string]*twilio.Client
	Braze                map[string]*braze.Client
	Espn                 map[string]*espn.Client
	APIFootball          map[string]*apifootball.Client
	FootballData         map[string]*footballdata.Client
	BallDontLie          map[string]*balldontlie.Client
	Generic              map[string]*config.GenericConnection
	mutex                sync.Mutex
	availableConnections map[string]any
	// snowflakeWarehouseOverrides caches per-warehouse Snowflake clients, keyed
	// by "<connection name>\x00<warehouse>", so a warehouse override reuses one
	// client instead of opening a new connection pool for every asset.
	snowflakeWarehouseOverrides map[string]*snowflake.DB
}

func (m *Manager) GetConnection(name string) any {
	connection, ok := m.availableConnections[name]
	if !ok {
		return nil
	}
	return connection
}

func (m *Manager) GetConnectionDetails(name string) any {
	connection, ok := m.AllConnectionDetails[name]
	if !ok {
		return nil
	}
	return connection
}

func (m *Manager) GetConnectionType(name string) string {
	if m.connectionTypes == nil {
		return ""
	}
	return m.connectionTypes[name]
}

func convertPKCS1ToPKCS8(privateKey string) string {
	block, _ := pem.Decode([]byte(privateKey))
	if block == nil {
		return privateKey
	}

	if block.Type == "RSA PRIVATE KEY" {
		key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
		if err != nil {
			return privateKey
		}

		pkcs8Bytes, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			return privateKey
		}

		pkcs8Block := &pem.Block{
			Type:  "PRIVATE KEY",
			Bytes: pkcs8Bytes,
		}

		return string(pem.EncodeToMemory(pkcs8Block))
	}

	return privateKey
}

func (m *Manager) AddBqConnectionFromConfig(connection *config.GoogleCloudPlatformConnection) error {
	m.mutex.Lock()
	if m.BigQuery == nil {
		m.BigQuery = make(map[string]*bigquery.Client)
	}
	m.mutex.Unlock()

	// Check if we have valid credentials configuration
	hasExplicitCredentials := len(connection.ServiceAccountFile) > 0 || len(connection.ServiceAccountJSON) > 0 || len(connection.AccessToken) > 0 || connection.GetCredentials() != nil

	if !hasExplicitCredentials && !connection.UseApplicationDefaultCredentials {
		return errors.New("credentials are required: provide either service_account_file, service_account_json, access_token, or enable use_application_default_credentials")
	}

	// Validate ServiceAccountFile if provided.
	if len(connection.ServiceAccountFile) > 0 {
		if err := validateServiceAccountFile(connection.ServiceAccountFile); err != nil {
			return err
		}
	}

	// Validate ServiceAccountJSON if provided.
	if len(connection.ServiceAccountJSON) > 0 {
		if err := validateServiceAccountJSON(connection.ServiceAccountJSON); err != nil {
			return err
		}
	}

	// Note: ADC validation is deferred - it will only happen when the client is actually used.
	// This allows pipelines without BigQuery assets to run even if ADC is not configured.
	envMaxBillableBytes, err := bigquery.MaxBillableBytesFromEnv(connection.Name)
	if err != nil {
		return err
	}
	envMaxQueryCostSoft, err := bigquery.MaxQueryCostSoftFromEnv(connection.Name)
	if err != nil {
		return err
	}

	db, err := bigquery.NewDB(&bigquery.Config{
		ReadOnly:                         connection.ReadOnly,
		ProjectID:                        connection.ProjectID,
		CredentialsFilePath:              connection.ServiceAccountFile,
		CredentialsJSON:                  connection.ServiceAccountJSON,
		AccessToken:                      connection.AccessToken,
		Credentials:                      connection.GetCredentials(),
		Location:                         connection.Location,
		UseApplicationDefaultCredentials: connection.UseApplicationDefaultCredentials,
		MaxBillableBytes:                 connection.MaxBillableBytes,
		MaxQueryCost:                     connection.MaxQueryCost,
		MaxBillableBytesSoft:             connection.MaxBillableBytesSoft,
		MaxQueryCostSoft:                 bigquery.StricterLimit(connection.MaxQueryCostSoft, envMaxQueryCostSoft),
		EnvMaxBillableBytes:              envMaxBillableBytes,
		StorageURI:                       connection.StorageURI,
		ReadAPI:                          connection.ReadAPI,
	})
	if err != nil {
		return err
	}

	// Lock and store the new BigQuery client.
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.BigQuery[connection.Name] = db
	m.availableConnections[connection.Name] = db
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func newSnowflakeDBFromConnection(connection *config.SnowflakeConnection) (*snowflake.DB, error) {
	privateKey := ""

	// Prioritize the direct PrivateKey field over PrivateKeyPath
	if connection.PrivateKey != "" {
		privateKey = connection.PrivateKey
	} else if connection.PrivateKeyPath != "" {
		privateKeyBytes, err := os.ReadFile(connection.PrivateKeyPath)
		if err != nil {
			return nil, err
		}
		privateKey = string(privateKeyBytes)
	}

	// Convert PKCS#1 to PKCS#8 if needed
	if privateKey != "" {
		privateKey = convertPKCS1ToPKCS8(privateKey)
	}

	return snowflake.NewDB(&snowflake.Config{
		ReadOnly:   connection.ReadOnly,
		Account:    connection.Account,
		Host:       connection.Host,
		Port:       connection.Port,
		Username:   connection.Username,
		Password:   connection.Password,
		Region:     connection.Region,
		Role:       connection.Role,
		Database:   connection.Database,
		Schema:     connection.Schema,
		Warehouse:  connection.Warehouse,
		PrivateKey: privateKey,
		Token:      connection.Token,
	})
}

func (m *Manager) AddSfConnectionFromConfig(connection *config.SnowflakeConnection) error {
	m.mutex.Lock()
	if m.Snowflake == nil {
		m.Snowflake = make(map[string]*snowflake.DB)
	}
	m.mutex.Unlock()

	db, err := newSnowflakeDBFromConnection(connection)
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Snowflake[connection.Name] = db
	m.availableConnections[connection.Name] = db
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

// GetSfConnectionWithWarehouse returns a Snowflake client for the named
// connection whose warehouse is overridden. When warehouse is empty it returns
// the default connection unchanged; otherwise it builds a client by cloning the
// connection config with a different warehouse. The returned client is not
// pinged here; callers that need to fall back on failure should validate it.
func (m *Manager) GetSfConnectionWithWarehouse(name, warehouse string) (snowflake.SfClient, error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	base, ok := m.Snowflake[name]
	if !ok || base == nil {
		return nil, errors.Errorf("snowflake connection '%s' does not exist", name)
	}

	detail, ok := m.AllConnectionDetails[name].(*config.SnowflakeConnection)
	if !ok {
		return nil, errors.Errorf("connection '%s' is not a snowflake connection", name)
	}

	// No override, or the override matches the connection's own warehouse.
	warehouse = strings.TrimSpace(warehouse)
	if warehouse == "" || strings.EqualFold(warehouse, detail.Warehouse) {
		return base, nil
	}

	key := name + "\x00" + warehouse
	if db, ok := m.snowflakeWarehouseOverrides[key]; ok {
		return db, nil
	}

	override := *detail
	override.Warehouse = warehouse
	db, err := newSnowflakeDBFromConnection(&override)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to create snowflake connection '%s' with warehouse '%s'", name, warehouse)
	}

	if m.snowflakeWarehouseOverrides == nil {
		m.snowflakeWarehouseOverrides = make(map[string]*snowflake.DB)
	}
	m.snowflakeWarehouseOverrides[key] = db
	return db, nil
}

func (m *Manager) AddAthenaConnectionFromConfig(connection *config.AthenaConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if m.Athena == nil {
		m.Athena = make(map[string]*athena.DB)
	}

	if connection.Profile != "" {
		if connection.AccessKey != "" || connection.SecretKey != "" {
			return errors.New("access_key and secret_key cannot be provided when profile is specified, you need specify either profile or access_key and secret_key")
		}
		err := connection.LoadCredentialsFromProfile(context.Background())
		if err != nil {
			return err
		}
	}

	if err := athena.ValidateEngine(connection.Engine); err != nil {
		return errors.Wrapf(err, "invalid athena connection '%s'", connection.Name)
	}

	m.Athena[connection.Name] = athena.NewDB(&athena.Config{
		Region:          connection.Region,
		OutputBucket:    connection.QueryResultsPath,
		AccessID:        connection.AccessKey,
		SecretAccessKey: connection.SecretKey,
		SessionToken:    connection.SessionToken,
		Database:        connection.Database,
		Workgroup:       connection.Workgroup,
		Engine:          strings.ToLower(strings.TrimSpace(connection.Engine)),
		Endpoint:        connection.EndpointURL,
	})
	m.availableConnections[connection.Name] = m.Athena[connection.Name]
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAwsConnectionFromConfig(connection *config.AwsConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if m.Aws == nil {
		m.Aws = make(map[string]*config.AwsConnection)
	}

	m.Aws[connection.Name] = connection
	m.availableConnections[connection.Name] = m.Aws[connection.Name]
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAlliumConnectionFromConfig(connection *config.AlliumConnection) error {
	m.mutex.Lock()
	if m.Allium == nil {
		m.Allium = make(map[string]*allium.Client)
	}
	m.mutex.Unlock()

	client, err := allium.NewClient(&allium.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Allium[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddADLSConnectionFromConfig(connection *config.ADLSConnection) error {
	m.mutex.Lock()
	if m.ADLS == nil {
		m.ADLS = make(map[string]*adls.Client)
	}
	m.mutex.Unlock()

	client, err := adls.NewClient(adls.Config{
		AccountName:  connection.AccountName,
		TenantID:     connection.TenantID,
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		AccountKey:   connection.AccountKey,
		SASToken:     connection.SASToken,
		Layout:       connection.Layout,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.ADLS[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAzureBlobConnectionFromConfig(connection *config.AzureBlobConnection) error {
	m.mutex.Lock()
	if m.AzureBlob == nil {
		m.AzureBlob = make(map[string]*azureblob.Client)
	}
	m.mutex.Unlock()

	client, err := azureblob.NewClient(azureblob.Config{
		AccountName:      connection.AccountName,
		ConnectionString: connection.ConnectionString,
		AccountKey:       connection.AccountKey,
		SASToken:         connection.SASToken,
		TenantID:         connection.TenantID,
		ClientID:         connection.ClientID,
		ClientSecret:     connection.ClientSecret,
		ContainerName:    connection.ContainerName,
		PathToFile:       connection.PathToFile,
		Layout:           connection.Layout,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.AzureBlob[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddCassandraConnectionFromConfig(connection *config.CassandraConnection) error {
	m.mutex.Lock()
	if m.Cassandra == nil {
		m.Cassandra = make(map[string]*cassandra.Client)
	}
	m.mutex.Unlock()

	client, err := cassandra.NewClient(cassandra.Config{
		Username:                 connection.Username,
		Password:                 connection.Password,
		Host:                     connection.Host,
		Hosts:                    connection.Hosts,
		Port:                     connection.Port,
		Keyspace:                 connection.Keyspace,
		Consistency:              connection.Consistency,
		PageSize:                 connection.PageSize,
		Timeout:                  connection.Timeout,
		ConnectTimeout:           connection.ConnectTimeout,
		SSL:                      connection.SSL,
		DisableInitialHostLookup: connection.DisableInitialHostLookup,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Cassandra[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddCrateDBConnectionFromConfig(connection *config.CrateDBConnection) error {
	m.mutex.Lock()
	if m.CrateDB == nil {
		m.CrateDB = make(map[string]*cratedb.Client)
	}
	m.mutex.Unlock()

	client, err := cratedb.NewClient(cratedb.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		SslMode:  connection.SslMode,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.CrateDB[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddCSVConnectionFromConfig(connection *config.CSVConnection) error {
	m.mutex.Lock()
	if m.CSV == nil {
		m.CSV = make(map[string]*csvsource.Client)
	}
	m.mutex.Unlock()

	client, err := csvsource.NewClient(csvsource.Config{
		Path:     connection.Path,
		Encoding: connection.Encoding,
		Layout:   connection.Layout,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.CSV[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddGranolaConnectionFromConfig(connection *config.GranolaConnection) error {
	m.mutex.Lock()
	if m.Granola == nil {
		m.Granola = make(map[string]*granola.Client)
	}
	m.mutex.Unlock()

	client, err := granola.NewClient(granola.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Granola[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddHTTPConnectionFromConfig(connection *config.HTTPConnection) error {
	m.mutex.Lock()
	if m.HTTP == nil {
		m.HTTP = make(map[string]*httpsource.Client)
	}
	m.mutex.Unlock()

	client, err := httpsource.NewClient(httpsource.Config{
		URL: connection.URL,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.HTTP[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddKalshiConnectionFromConfig(connection *config.KalshiConnection) error {
	m.mutex.Lock()
	if m.Kalshi == nil {
		m.Kalshi = make(map[string]*kalshi.Client)
	}
	m.mutex.Unlock()

	client, err := kalshi.NewClient(kalshi.Config{
		QueryParams: connection.QueryParams,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Kalshi[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddManifoldConnectionFromConfig(connection *config.ManifoldConnection) error {
	m.mutex.Lock()
	if m.Manifold == nil {
		m.Manifold = make(map[string]*manifold.Client)
	}
	m.mutex.Unlock()

	client, err := manifold.NewClient(manifold.Config{
		QueryParams:     connection.QueryParams,
		QueryParamLists: connection.QueryParamLists,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Manifold[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddPolymarketConnectionFromConfig(connection *config.PolymarketConnection) error {
	m.mutex.Lock()
	if m.Polymarket == nil {
		m.Polymarket = make(map[string]*polymarket.Client)
	}
	m.mutex.Unlock()

	client, err := polymarket.NewClient(polymarket.Config{
		Order:            connection.Order,
		Ascending:        connection.Ascending,
		Slug:             connection.Slug,
		Closed:           connection.Closed,
		Live:             connection.Live,
		Active:           connection.Active,
		Archived:         connection.Archived,
		Featured:         connection.Featured,
		TagID:            connection.TagID,
		TagSlug:          connection.TagSlug,
		SeriesID:         connection.SeriesID,
		IncludeChat:      connection.IncludeChat,
		IncludeTemplate:  connection.IncludeTemplate,
		IncludeMarkets:   connection.IncludeMarkets,
		ClobTokenIDs:     connection.ClobTokenIDs,
		ConditionIDs:     connection.ConditionIDs,
		QuestionIDs:      connection.QuestionIDs,
		RelatedTags:      connection.RelatedTags,
		IncludeTag:       connection.IncludeTag,
		RFQEnabled:       connection.RFQEnabled,
		Limit:            connection.Limit,
		Offset:           connection.Offset,
		ParentEntityID:   connection.ParentEntityID,
		ParentEntityType: connection.ParentEntityType,
		Market:           connection.Market,
		User:             connection.User,
		Q:                connection.Q,
		EventsStatus:     connection.EventsStatus,
		MarketsStatus:    connection.MarketsStatus,
		TokenID:          connection.TokenID,
		Side:             connection.Side,
		Interval:         connection.Interval,
		Fidelity:         connection.Fidelity,
		TakerOnly:        connection.TakerOnly,
		FilterType:       connection.FilterType,
		FilterAmount:     connection.FilterAmount,
		EventID:          connection.EventID,
		Type:             connection.Type,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Polymarket[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddRedditAdsConnectionFromConfig(connection *config.RedditAdsConnection) error {
	m.mutex.Lock()
	if m.RedditAds == nil {
		m.RedditAds = make(map[string]*redditads.Client)
	}
	m.mutex.Unlock()

	client, err := redditads.NewClient(redditads.Config{
		AccessToken:  connection.AccessToken,
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		RefreshToken: connection.RefreshToken,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.RedditAds[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddCloudflareConnectionFromConfig(connection *config.CloudflareConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Cloudflare == nil {
		m.Cloudflare = make(map[string]*config.CloudflareConnection)
	}

	m.Cloudflare[connection.Name] = connection
	m.availableConnections[connection.Name] = connection
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddCloudflareRadarConnectionFromConfig(connection *config.CloudflareRadarConnection) error {
	m.mutex.Lock()
	if m.CloudflareRadar == nil {
		m.CloudflareRadar = make(map[string]*cloudflareradar.Client)
	}
	m.mutex.Unlock()

	client, err := cloudflareradar.NewClient(cloudflareradar.Config{
		APIToken: connection.APIToken,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.CloudflareRadar[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddWistiaConnectionFromConfig(connection *config.WistiaConnection) error {
	m.mutex.Lock()
	if m.Wistia == nil {
		m.Wistia = make(map[string]*wistia.Client)
	}
	m.mutex.Unlock()

	client, err := wistia.NewClient(wistia.Config{
		AccessToken: connection.AccessToken,
		APIKey:      connection.APIKey,
		Token:       connection.Token,
		APIVersion:  connection.APIVersion,
		BaseURL:     connection.BaseURL,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Wistia[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSharePointConnectionFromConfig(connection *config.SharePointConnection) error {
	m.mutex.Lock()
	if m.SharePoint == nil {
		m.SharePoint = make(map[string]*sharepoint.Client)
	}
	m.mutex.Unlock()

	client, err := sharepoint.NewClient(sharepoint.Config{
		TenantID:        connection.TenantID,
		ClientID:        connection.ClientID,
		ClientSecret:    connection.ClientSecret,
		Hostname:        connection.Hostname,
		Site:            connection.Site,
		Library:         connection.Library,
		MaxFileSize:     connection.MaxFileSize,
		MaxFiles:        connection.MaxFiles,
		DownloadTimeout: connection.DownloadTimeout,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.SharePoint[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddPgConnectionFromConfig(ctx context.Context, connection *config.PostgresConnection) error {
	return m.addPgLikeConnectionFromConfig(ctx, connection, false)
}

func (m *Manager) AddRedshiftConnectionFromConfig(ctx context.Context, connection *config.RedshiftConnection) error {
	return m.addRedshiftConnectionFromConfig(ctx, connection)
}

func (m *Manager) addRedshiftConnectionFromConfig(ctx context.Context, connection *config.RedshiftConnection) error {
	m.mutex.Lock()
	if m.Postgres == nil {
		m.Postgres = make(map[string]*postgres.Client)
	}
	m.mutex.Unlock()

	var client *postgres.Client
	var err error
	client, err = postgres.NewClient(ctx, postgres.RedShiftConfig{
		ReadOnly: connection.ReadOnly,
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		Database: connection.Database,
		Schema:   connection.Schema,
		SslMode:  connection.SslMode,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Postgres[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) addPgLikeConnectionFromConfig(ctx context.Context, connection *config.PostgresConnection, redshift bool) error {
	m.mutex.Lock()
	if m.Postgres == nil {
		m.Postgres = make(map[string]*postgres.Client)
	}
	m.mutex.Unlock()

	poolMaxConns := connection.PoolMaxConns
	if connection.PoolMaxConns == 0 {
		poolMaxConns = 10
	}

	var client *postgres.Client
	var err error
	if redshift {
		client, err = postgres.NewClient(ctx, postgres.RedShiftConfig{
			Username: connection.Username,
			Password: connection.Password,
			Host:     connection.Host,
			Port:     connection.Port,
			Database: connection.Database,
			Schema:   connection.Schema,
			SslMode:  connection.SslMode,
		})
	} else {
		client, err = postgres.NewClient(ctx, postgres.Config{
			ReadOnly:     connection.ReadOnly,
			Username:     connection.Username,
			Password:     connection.Password,
			Host:         connection.Host,
			Port:         connection.Port,
			Database:     connection.Database,
			Schema:       connection.Schema,
			PoolMaxConns: poolMaxConns,
			SslMode:      connection.SslMode,
		})
	}

	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Postgres[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddMsSQLConnectionFromConfig(connection *config.MsSQLConnection) error {
	m.mutex.Lock()
	if m.MsSQL == nil {
		m.MsSQL = make(map[string]*mssql.DB)
	}
	m.mutex.Unlock()

	client, err := mssql.NewDB(&mssql.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		Database: connection.Database,
		Query:    connection.Options,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.MsSQL[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSynapseSQLConnectionFromConfig(connection *config.SynapseConnection) error {
	m.mutex.Lock()
	if m.MsSQL == nil {
		m.MsSQL = make(map[string]*mssql.DB)
	}
	m.mutex.Unlock()

	client, err := mssql.NewDB(&mssql.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		Database: connection.Database,
		Query:    connection.Options,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.MsSQL[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddFabricConnectionFromConfig(connection *config.FabricConnection) error {
	m.mutex.Lock()
	if m.Fabric == nil {
		m.Fabric = make(map[string]*fabric.DB)
	}
	m.mutex.Unlock()

	client, err := fabric.NewDB(&fabric.Config{
		Username:                  connection.Username,
		Password:                  connection.Password,
		Host:                      connection.Host,
		Port:                      connection.Port,
		Database:                  connection.Database,
		Options:                   connection.Options,
		UseAzureDefaultCredential: connection.UseAzureDefaultCredential,
		ClientID:                  connection.ClientID,
		ClientSecret:              connection.ClientSecret,
		TenantID:                  connection.TenantID,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Fabric[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddOneLakeConnectionFromConfig(connection *config.OneLakeConnection) error {
	m.mutex.Lock()
	if m.OneLake == nil {
		m.OneLake = make(map[string]*onelake.Client)
	}
	m.mutex.Unlock()

	client, err := onelake.NewClient(onelake.Config{
		WorkspaceName:             connection.WorkspaceName,
		LakehouseName:             connection.LakehouseName,
		TenantID:                  connection.TenantID,
		ClientID:                  connection.ClientID,
		ClientSecret:              connection.ClientSecret,
		SASToken:                  connection.SASToken,
		UseAzureDefaultCredential: connection.UseAzureDefaultCredential,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.OneLake[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddDatabricksConnectionFromConfig(connection *config.DatabricksConnection) error {
	m.mutex.Lock()
	if m.Databricks == nil {
		m.Databricks = make(map[string]*databricks.DB)
	}
	m.mutex.Unlock()

	client, err := databricks.NewDB(&databricks.Config{
		Token:        connection.Token,
		Host:         connection.Host,
		Path:         connection.Path,
		Port:         connection.Port,
		Catalog:      connection.Catalog,
		Schema:       connection.Schema,
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Databricks[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddMongoConnectionFromConfig(connection *config.MongoConnection) error {
	m.mutex.Lock()
	if m.Mongo == nil {
		m.Mongo = make(map[string]*mongo.DB)
	}
	m.mutex.Unlock()

	client, err := mongo.NewDB(&mongo.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		Database: connection.Database,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Mongo[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddCouchbaseConnectionFromConfig(connection *config.CouchbaseConnection) error {
	m.mutex.Lock()
	if m.Couchbase == nil {
		m.Couchbase = make(map[string]*couchbase.DB)
	}
	m.mutex.Unlock()

	client, err := couchbase.NewDB(&couchbase.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Bucket:   connection.Bucket,
		SSL:      connection.SSL,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Couchbase[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddCouchDBConnectionFromConfig(connection *config.CouchDBConnection) error {
	m.mutex.Lock()
	if m.CouchDB == nil {
		m.CouchDB = make(map[string]*couchdb.Client)
	}
	m.mutex.Unlock()

	client, err := couchdb.NewClient(&couchdb.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		SSL:      connection.SSL,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.CouchDB[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddCursorConnectionFromConfig(connection *config.CursorConnection) error {
	m.mutex.Lock()
	if m.Cursor == nil {
		m.Cursor = make(map[string]*cursor.Client)
	}
	m.mutex.Unlock()

	client, err := cursor.NewClient(cursor.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Cursor[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddMongoAtlasConnectionFromConfig(connection *config.MongoAtlasConnection) error {
	m.mutex.Lock()
	if m.MongoAtlas == nil {
		m.MongoAtlas = make(map[string]*mongoatlas.DB)
	}
	m.mutex.Unlock()

	client, err := mongoatlas.NewClient(context.Background(), &mongoatlas.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Database: connection.Database,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.MongoAtlas[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddMySQLConnectionFromConfig(connection *config.MySQLConnection) error {
	m.mutex.Lock()
	if m.Mysql == nil {
		m.Mysql = make(map[string]*mysql.Client)
	}
	m.mutex.Unlock()

	client, err := mysql.NewClient(&mysql.Config{
		ReadOnly: connection.ReadOnly,
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		Database: connection.Database,
		Driver:   connection.Driver,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Mysql[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddDorisConnectionFromConfig(connection *config.DorisConnection) error {
	m.mutex.Lock()
	if m.Doris == nil {
		m.Doris = make(map[string]*doris.Client)
	}
	m.mutex.Unlock()

	client, err := doris.NewClient(&doris.Config{
		Username:    connection.Username,
		Password:    connection.Password,
		Host:        connection.Host,
		Port:        connection.Port,
		Database:    connection.Database,
		Driver:      connection.Driver,
		SslCaPath:   connection.SslCaPath,
		SslCertPath: connection.SslCertPath,
		SslKeyPath:  connection.SslKeyPath,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Doris[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

// AddVitessConnectionFromConfig registers a Vitess connection. Vitess speaks the MySQL wire
// protocol, so it reuses the shared mysql.Client for direct connectivity (e.g. `connections test`)
// while emitting ingestr's dedicated "vitess" scheme via vitess.Config.GetIngestrURI.
func (m *Manager) AddVitessConnectionFromConfig(connection *config.VitessConnection) error {
	m.mutex.Lock()
	if m.Vitess == nil {
		m.Vitess = make(map[string]*mysql.Client)
	}
	m.mutex.Unlock()

	client, err := mysql.NewClient(&vitess.Config{
		Username:    connection.Username,
		Password:    connection.Password,
		Host:        connection.Host,
		Port:        connection.Port,
		Database:    connection.Database,
		GrpcPort:    connection.GrpcPort,
		GrpcHost:    connection.GrpcHost,
		GrpcTLS:     connection.GrpcTLS,
		SslCaPath:   connection.SslCaPath,
		SslCertPath: connection.SslCertPath,
		SslKeyPath:  connection.SslKeyPath,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Vitess[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

// AddPlanetScaleConnectionFromConfig registers a PlanetScale connection. It reuses the shared
// mysql.Client for direct connectivity (TLS is always on) while emitting ingestr's dedicated
// "ps_mysql" scheme via planetscale.Config.GetIngestrURI.
func (m *Manager) AddPlanetScaleConnectionFromConfig(connection *config.PlanetScaleConnection) error {
	m.mutex.Lock()
	if m.Planetscale == nil {
		m.Planetscale = make(map[string]*mysql.Client)
	}
	m.mutex.Unlock()

	client, err := mysql.NewClient(&planetscale.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		Database: connection.Database,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Planetscale[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddNotionConnectionFromConfig(connection *config.NotionConnection) error {
	m.mutex.Lock()
	if m.Notion == nil {
		m.Notion = make(map[string]*notion.Client)
	}
	m.mutex.Unlock()

	client, err := notion.NewClient(&notion.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Notion[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddShopifyConnectionFromConfig(connection *config.ShopifyConnection) error {
	m.mutex.Lock()
	if m.Shopify == nil {
		m.Shopify = make(map[string]*shopify.Client)
	}
	m.mutex.Unlock()

	client, err := shopify.NewClient(&shopify.Config{
		APIKey:       connection.APIKey,
		URL:          connection.URL,
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Shopify[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddGorgiasConnectionFromConfig(connection *config.GorgiasConnection) error {
	m.mutex.Lock()
	if m.Gorgias == nil {
		m.Gorgias = make(map[string]*gorgias.Client)
	}
	m.mutex.Unlock()

	client, err := gorgias.NewClient(&gorgias.Config{
		APIKey: connection.APIKey,
		Domain: connection.Domain,
		Email:  connection.Email,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Gorgias[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddG2ConnectionFromConfig(connection *config.G2Connection) error {
	m.mutex.Lock()
	if m.G2 == nil {
		m.G2 = make(map[string]*g2.Client)
	}
	m.mutex.Unlock()

	client, err := g2.NewClient(g2.Config{
		APIToken: connection.APIToken,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.G2[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddKlaviyoConnectionFromConfig(connection *config.KlaviyoConnection) error {
	m.mutex.Lock()
	if m.Klaviyo == nil {
		m.Klaviyo = make(map[string]*klaviyo.Client)
	}
	m.mutex.Unlock()

	client, err := klaviyo.NewClient(klaviyo.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Klaviyo[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAdjustConnectionFromConfig(connection *config.AdjustConnection) error {
	m.mutex.Lock()
	if m.Adjust == nil {
		m.Adjust = make(map[string]*adjust.Client)
	}
	m.mutex.Unlock()

	client, err := adjust.NewClient(adjust.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Adjust[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAdaptyConnectionFromConfig(connection *config.AdaptyConnection) error {
	m.mutex.Lock()
	if m.Adapty == nil {
		m.Adapty = make(map[string]*adapty.Client)
	}
	m.mutex.Unlock()

	client, err := adapty.NewClient(adapty.Config{
		APIKey:       connection.APIKey,
		LookbackDays: connection.LookbackDays,
		Timezone:     connection.Timezone,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Adapty[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSurveyMonkeyConnectionFromConfig(connection *config.SurveyMonkeyConnection) error {
	m.mutex.Lock()
	if m.SurveyMonkey == nil {
		m.SurveyMonkey = make(map[string]*surveymonkey.Client)
	}
	m.mutex.Unlock()

	client, err := surveymonkey.NewClient(surveymonkey.Config{
		AccessToken: connection.AccessToken,
		Region:      connection.Region,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.SurveyMonkey[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddTypeformConnectionFromConfig(connection *config.TypeformConnection) error {
	m.mutex.Lock()
	if m.Typeform == nil {
		m.Typeform = make(map[string]*typeform.Client)
	}
	m.mutex.Unlock()

	client, err := typeform.NewClient(typeform.Config{
		Token:  connection.Token,
		Region: connection.Region,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Typeform[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAnthropicConnectionFromConfig(connection *config.AnthropicConnection) error {
	m.mutex.Lock()
	if m.Anthropic == nil {
		m.Anthropic = make(map[string]*anthropic.Client)
	}
	m.mutex.Unlock()

	client, err := anthropic.NewClient(anthropic.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Anthropic[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAPIKeyConnectionFromConfig(connection *config.APIKeyConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.availableConnections[connection.Name] = connection
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddIntercomConnectionFromConfig(connection *config.IntercomConnection) error {
	m.mutex.Lock()
	if m.Intercom == nil {
		m.Intercom = make(map[string]*intercom.Client)
	}
	m.mutex.Unlock()

	client, err := intercom.NewClient(intercom.Config{
		AccessToken: connection.AccessToken,
		Region:      connection.Region,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Intercom[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddHANAConnectionFromConfig(connection *config.HANAConnection) error {
	m.mutex.Lock()
	if m.HANA == nil {
		m.HANA = make(map[string]*hana.Client)
	}
	m.mutex.Unlock()

	client, err := hana.NewClient(&hana.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		Database: connection.Database,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.HANA[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddHostawayConnectionFromConfig(connection *config.HostawayConnection) error {
	m.mutex.Lock()
	if m.Hostaway == nil {
		m.Hostaway = make(map[string]*hostaway.Client)
	}
	m.mutex.Unlock()

	client, err := hostaway.NewClient(hostaway.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Hostaway[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddFacebookAdsConnectionFromConfig(connection *config.FacebookAdsConnection) error {
	m.mutex.Lock()
	if m.FacebookAds == nil {
		m.FacebookAds = make(map[string]*facebookads.Client)
	}
	m.mutex.Unlock()

	client, err := facebookads.NewClient(facebookads.Config{
		AccessToken: connection.AccessToken,
		AccountID:   connection.AccountID,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.FacebookAds[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddStripeConnectionFromConfig(connection *config.StripeConnection) error {
	m.mutex.Lock()
	if m.Stripe == nil {
		m.Stripe = make(map[string]*stripe.Client)
	}
	m.mutex.Unlock()

	client, err := stripe.NewClient(&stripe.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Stripe[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddPaddleConnectionFromConfig(connection *config.PaddleConnection) error {
	m.mutex.Lock()
	if m.Paddle == nil {
		m.Paddle = make(map[string]*paddle.Client)
	}
	m.mutex.Unlock()

	client, err := paddle.NewClient(&paddle.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Paddle[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddChargebeeConnectionFromConfig(connection *config.ChargebeeConnection) error {
	m.mutex.Lock()
	if m.Chargebee == nil {
		m.Chargebee = make(map[string]*chargebee.Client)
	}
	m.mutex.Unlock()

	client, err := chargebee.NewClient(&chargebee.Config{
		Site:   connection.Site,
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Chargebee[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddRecurlyConnectionFromConfig(connection *config.RecurlyConnection) error {
	m.mutex.Lock()
	if m.Recurly == nil {
		m.Recurly = make(map[string]*recurly.Client)
	}
	m.mutex.Unlock()

	client, err := recurly.NewClient(&recurly.Config{
		APIKey: connection.APIKey,
		Region: connection.Region,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Recurly[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddGitLabConnectionFromConfig(connection *config.GitLabConnection) error {
	m.mutex.Lock()
	if m.GitLab == nil {
		m.GitLab = make(map[string]*gitlab.Client)
	}
	m.mutex.Unlock()

	client, err := gitlab.NewClient(&gitlab.Config{
		AccessToken: connection.AccessToken,
		BaseURL:     connection.BaseURL,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.GitLab[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAppsflyerConnectionFromConfig(connection *config.AppsflyerConnection) error {
	m.mutex.Lock()
	if m.Appsflyer == nil {
		m.Appsflyer = make(map[string]*appsflyer.Client)
	}
	m.mutex.Unlock()

	client, err := appsflyer.NewClient(appsflyer.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Appsflyer[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddGoogleSheetsConnectionFromConfig(connection *config.GoogleSheetsConnection) error {
	m.mutex.Lock()
	if m.GoogleSheets == nil {
		m.GoogleSheets = make(map[string]*gsheets.Client)
	}
	m.mutex.Unlock()
	if len(connection.ServiceAccountFile) == 0 && len(connection.ServiceAccountJSON) == 0 {
		return errors.New("credentials are required: provide either service_account_file or service_account_json")
	}

	// Validate ServiceAccountFile if provided.
	if len(connection.ServiceAccountFile) > 0 {
		if err := validateServiceAccountFile(connection.ServiceAccountFile); err != nil {
			return err
		}
	}

	// Validate ServiceAccountJSON if provided.
	if len(connection.ServiceAccountJSON) > 0 {
		if err := validateServiceAccountJSON(connection.ServiceAccountJSON); err != nil {
			return err
		}
	}
	client, err := gsheets.NewClient(gsheets.Config{
		ServiceAccountFile: connection.ServiceAccountFile,
		ServiceAccountJSON: connection.ServiceAccountJSON,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.GoogleSheets[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddSpannerConnectionFromConfig(connection *config.SpannerConnection) error {
	m.mutex.Lock()
	if m.Spanner == nil {
		m.Spanner = make(map[string]*spanner.Client)
	}
	m.mutex.Unlock()

	if len(connection.ServiceAccountJSON) == 0 && len(connection.ServiceAccountFile) == 0 {
		return errors.New("credentials are required: provide either service account file or service account json")
	}

	client, err := spanner.NewClient(spanner.Config{
		ProjectID:          connection.ProjectID,
		InstanceID:         connection.InstanceID,
		Database:           connection.Database,
		ServiceAccountJSON: connection.ServiceAccountJSON,
		ServiceAccountFile: connection.ServiceAccountFile,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Spanner[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSolidgateConnectionFromConfig(connection *config.SolidgateConnection) error {
	m.mutex.Lock()
	if m.Solidgate == nil {
		m.Solidgate = make(map[string]*solidgate.Client)
	}
	m.mutex.Unlock()

	client, err := solidgate.NewClient(solidgate.Config{
		SecretKey: connection.SecretKey,
		PublicKey: connection.PublicKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Solidgate[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSquareConnectionFromConfig(connection *config.SquareConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Square == nil {
		m.Square = make(map[string]*square.Client)
	}

	client, err := square.NewClient(square.Config{
		AccessToken: connection.AccessToken,
		Environment: connection.Environment,
	})
	if err != nil {
		return err
	}
	m.Square[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddSmartsheetConnectionFromConfig(connection *config.SmartsheetConnection) error {
	m.mutex.Lock()
	if m.Smartsheet == nil {
		m.Smartsheet = make(map[string]*smartsheet.Client)
	}
	m.mutex.Unlock()

	client, err := smartsheet.NewClient(smartsheet.Config{
		AccessToken:  connection.AccessToken,
		SmartsheetID: connection.SmartsheetID,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Smartsheet[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSftpConnectionFromConfig(connection *config.SFTPConnection) error {
	m.mutex.Lock()
	if m.Sftp == nil {
		m.Sftp = make(map[string]*sftp.Client)
	}
	m.mutex.Unlock()

	client, err := sftp.NewClient(sftp.Config{
		Host:     connection.Host,
		Port:     connection.Port,
		Username: connection.Username,
		Password: connection.Password,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Sftp[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddKafkaConnectionFromConfig(connection *config.KafkaConnection) error {
	m.mutex.Lock()
	if m.Kafka == nil {
		m.Kafka = make(map[string]*kafka.Client)
	}
	m.mutex.Unlock()

	client, err := kafka.NewClient(kafka.Config{
		BootstrapServers: connection.BootstrapServers,
		GroupID:          connection.GroupID,
		BatchSize:        connection.BatchSize,
		SaslMechanisms:   connection.SaslMechanisms,
		SaslUsername:     connection.SaslUsername,
		SaslPassword:     connection.SaslPassword,
		BatchTimeout:     connection.BatchTimeout,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.Kafka[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddRabbitMQConnectionFromConfig(connection *config.RabbitMQConnection) error {
	m.mutex.Lock()
	if m.RabbitMQ == nil {
		m.RabbitMQ = make(map[string]*rabbitmq.Client)
	}
	m.mutex.Unlock()

	client, err := rabbitmq.NewClient(rabbitmq.Config{
		Host:     connection.Host,
		Port:     connection.Port,
		Username: connection.Username,
		Password: connection.Password,
		Vhost:    connection.Vhost,
		TLS:      connection.TLS,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.RabbitMQ[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func validateDuckDBQuack(connection *config.DuckDBConnection) error {
	if !connection.Quack {
		if connection.Host != "" || connection.Port != 0 || connection.Token != "" || connection.DisableSSL {
			return errors.New("host, port, token and disable_ssl can only be used with quack: true")
		}
		return nil
	}
	if connection.Host == "" || connection.Token == "" {
		return errors.New("host and token are required when quack is true")
	}
	if connection.Path != "" || connection.ReadOnly || connection.Lakehouse != nil {
		return errors.New("path, read_only and lakehouse cannot be used with quack: true")
	}
	return nil
}

func (m *Manager) AddDuckDBConnectionFromConfig(connection *config.DuckDBConnection) error {
	if err := validateDuckDBQuack(connection); err != nil {
		return err
	}

	m.mutex.Lock()
	if m.DuckDB == nil {
		m.DuckDB = make(map[string]*duck.Client)
	}
	m.mutex.Unlock()

	client, err := duck.NewClient(duck.Config{
		Path:       connection.Path,
		ReadOnly:   connection.ReadOnly,
		Lakehouse:  connection.Lakehouse,
		Quack:      connection.Quack,
		Host:       connection.Host,
		Port:       connection.Port,
		Token:      connection.Token,
		DisableSSL: connection.DisableSSL,

		MemoryLimit:            connection.MemoryLimit,
		Threads:                connection.Threads,
		TempDirectory:          connection.TempDirectory,
		MaxTempDirectorySize:   connection.MaxTempDirectorySize,
		PreserveInsertionOrder: connection.PreserveInsertionOrder,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.DuckDB[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddMotherduckConnectionFromConfig(connection *config.MotherduckConnection) error {
	m.mutex.Lock()
	if m.DuckDB == nil {
		m.DuckDB = make(map[string]*duck.Client)
	}
	m.mutex.Unlock()

	client, err := duck.NewClient(duck.MotherDuckConfig{
		Token:    connection.Token,
		Database: connection.Database,
		ReadOnly: connection.ReadOnly,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.DuckDB[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddClickHouseConnectionFromConfig(connection *config.ClickHouseConnection) error {
	m.mutex.Lock()
	if m.ClickHouse == nil {
		m.ClickHouse = make(map[string]*clickhouse.Client)
	}
	m.mutex.Unlock()

	client, err := clickhouse.NewClient(&clickhouse.Config{
		ReadOnly: connection.ReadOnly,
		Settings: connection.Settings,
		Host:     connection.Host,
		Port:     connection.Port,
		Username: connection.Username,
		Password: connection.Password,
		Database: connection.Database,
		Cluster:  connection.Cluster,
		HTTPPort: connection.HTTPPort,
		Secure:   connection.Secure,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()

	m.ClickHouse[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddChessConnectionFromConfig(connection *config.ChessConnection) error {
	m.mutex.Lock()
	if m.Chess == nil {
		m.Chess = make(map[string]*chess.Client)
	}
	m.mutex.Unlock()
	client, err := chess.NewClient(chess.Config{
		Players: connection.Players,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Chess[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddHubspotConnectionFromConfig(connection *config.HubspotConnection) error {
	m.mutex.Lock()
	if m.Hubspot == nil {
		m.Hubspot = make(map[string]*hubspot.Client)
	}
	m.mutex.Unlock()

	client, err := hubspot.NewClient(hubspot.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Hubspot[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAirtableConnectionFromConfig(connection *config.AirtableConnection) error {
	m.mutex.Lock()
	if m.Airtable == nil {
		m.Airtable = make(map[string]*airtable.Client)
	}
	m.mutex.Unlock()
	client, err := airtable.NewClient(airtable.Config{
		BaseID:      connection.BaseID,
		AccessToken: connection.AccessToken,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Airtable[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddS3ConnectionFromConfig(connection *config.S3Connection) error {
	m.mutex.Lock()
	if m.S3 == nil {
		m.S3 = make(map[string]*s3.Client)
	}
	m.mutex.Unlock()
	client, err := s3.NewClient(s3.Config{
		BucketName:      connection.BucketName,
		PathToFile:      connection.PathToFile,
		AccessKeyID:     connection.AccessKeyID,
		SecretAccessKey: connection.SecretAccessKey,
		EndpointURL:     connection.EndpointURL,
		Layout:          connection.Layout,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.S3[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddSlackConnectionFromConfig(connection *config.SlackConnection) error {
	m.mutex.Lock()
	if m.Slack == nil {
		m.Slack = make(map[string]*slack.Client)
	}
	m.mutex.Unlock()
	client, err := slack.NewClient(slack.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Slack[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddSocrataConnectionFromConfig(connection *config.SocrataConnection) error {
	m.mutex.Lock()
	if m.Socrata == nil {
		m.Socrata = make(map[string]*socrata.Client)
	}
	m.mutex.Unlock()
	client, err := socrata.NewClient(&socrata.Config{
		Domain:   connection.Domain,
		AppToken: connection.AppToken,
		Username: connection.Username,
		Password: connection.Password,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Socrata[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddAsanaConnectionFromConfig(connection *config.AsanaConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Asana == nil {
		m.Asana = make(map[string]*asana.Client)
	}

	client, err := asana.NewClient(asana.Config{
		WorkspaceID: connection.WorkspaceID,
		AccessToken: connection.AccessToken,
	})
	if err != nil {
		return err
	}
	m.Asana[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddDynamoDBConnectionFromConfig(connection *config.DynamoDBConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.DynamoDB == nil {
		m.DynamoDB = make(map[string]*dynamodb.Client)
	}

	client, err := dynamodb.NewClient(dynamodb.Config{
		AccessKeyID:     connection.AccessKeyID,
		SecretAccessKey: connection.SecretAccessKey,
		Region:          connection.Region,
	})
	if err != nil {
		return err
	}
	m.DynamoDB[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddDoceboConnectionFromConfig(connection *config.DoceboConnection) error {
	m.mutex.Lock()
	if m.Docebo == nil {
		m.Docebo = make(map[string]*docebo.Client)
	}
	m.mutex.Unlock()

	client, err := docebo.NewClient(docebo.Config{
		BaseURL:      connection.BaseURL,
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		Username:     connection.Username,
		Password:     connection.Password,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Docebo[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddGoogleAdsConnectionFromConfig(connection *config.GoogleAdsConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.GoogleAds == nil {
		m.GoogleAds = make(map[string]*googleads.Client)
	}

	client, err := googleads.NewClient(googleads.Config{
		CustomerID:         connection.CustomerID,
		DeveloperToken:     connection.DeveloperToken,
		ServiceAccountFile: connection.ServiceAccountFile,
		ServiceAccountJSON: connection.ServiceAccountJSON,
		LoginCustomerID:    connection.LoginCustomerID,
	})
	if err != nil {
		return err
	}
	m.GoogleAds[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddZendeskConnectionFromConfig(connection *config.ZendeskConnection) error {
	m.mutex.Lock()
	if m.Zendesk == nil {
		m.Zendesk = make(map[string]*zendesk.Client)
	}
	m.mutex.Unlock()
	client, err := zendesk.NewClient(zendesk.Config{
		APIToken:   connection.APIToken,
		Email:      connection.Email,
		OAuthToken: connection.OAuthToken,
		Subdomain:  connection.Subdomain,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Zendesk[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddTikTokAdsConnectionFromConfig(connection *config.TikTokAdsConnection) error {
	m.mutex.Lock()
	if m.TikTokAds == nil {
		m.TikTokAds = make(map[string]*tiktokads.Client)
	}
	m.mutex.Unlock()
	client, err := tiktokads.NewClient(tiktokads.Config{
		AccessToken:   connection.AccessToken,
		AdvertiserIDs: connection.AdvertiserIDs,
		Timezone:      connection.Timezone,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.TikTokAds[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSnapchatAdsConnectionFromConfig(connection *config.SnapchatAdsConnection) error {
	m.mutex.Lock()
	if m.SnapchatAds == nil {
		m.SnapchatAds = make(map[string]*snapchatads.Client)
	}
	m.mutex.Unlock()
	client, err := snapchatads.NewClient(snapchatads.Config{
		RefreshToken:   connection.RefreshToken,
		ClientID:       connection.ClientID,
		ClientSecret:   connection.ClientSecret,
		OrganizationID: connection.OrganizationID,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.SnapchatAds[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddGitHubConnectionFromConfig(connection *config.GitHubConnection) error {
	m.mutex.Lock()
	if m.GitHub == nil {
		m.GitHub = make(map[string]*github.Client)
	}
	m.mutex.Unlock()

	client, err := github.NewClient(github.Config{
		AccessToken: connection.AccessToken,
		Owner:       connection.Owner,
		Repo:        connection.Repo,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.GitHub[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAppStoreConnectionFromConfig(connection *config.AppStoreConnection) error {
	m.mutex.Lock()
	if m.AppStore == nil {
		m.AppStore = make(map[string]*appstore.Client)
	}
	m.mutex.Unlock()

	client, err := appstore.NewClient(appstore.Config{
		IssuerID: connection.IssuerID,
		KeyID:    connection.KeyID,
		KeyPath:  connection.KeyPath,
		Key:      connection.Key,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.AppStore[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAppleAdsConnectionFromConfig(connection *config.AppleAdsConnection) error {
	m.mutex.Lock()
	if m.AppleAds == nil {
		m.AppleAds = make(map[string]*appleads.Client)
	}
	m.mutex.Unlock()

	client, err := appleads.NewClient(appleads.Config{
		ClientID:  connection.ClientID,
		TeamID:    connection.TeamID,
		KeyID:     connection.KeyID,
		OrgID:     connection.OrgID,
		KeyPath:   connection.KeyPath,
		KeyBase64: connection.KeyBase64,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.AppleAds[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddLinkedInAdsConnectionFromConfig(connection *config.LinkedInAdsConnection) error {
	m.mutex.Lock()
	if m.LinkedInAds == nil {
		m.LinkedInAds = make(map[string]*linkedinads.Client)
	}
	m.mutex.Unlock()
	client, err := linkedinads.NewClient(linkedinads.Config{
		AccessToken: connection.AccessToken,
		AccountIds:  connection.AccountIds,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.LinkedInAds[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddMailchimpConnectionFromConfig(connection *config.MailchimpConnection) error {
	m.mutex.Lock()
	if m.Mailchimp == nil {
		m.Mailchimp = make(map[string]*mailchimp.Client)
	}
	m.mutex.Unlock()
	client, err := mailchimp.NewClient(mailchimp.Config{
		APIKey: connection.APIKey,
		Server: connection.Server,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Mailchimp[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddRevenueCatConnectionFromConfig(connection *config.RevenueCatConnection) error {
	m.mutex.Lock()
	if m.RevenueCat == nil {
		m.RevenueCat = make(map[string]*revenuecat.Client)
	}
	m.mutex.Unlock()
	client, err := revenuecat.NewClient(revenuecat.Config{
		APIKey:    connection.APIKey,
		ProjectID: connection.ProjectID,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.RevenueCat[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddLinearConnectionFromConfig(connection *config.LinearConnection) error {
	m.mutex.Lock()
	if m.Linear == nil {
		m.Linear = make(map[string]*linear.Client)
	}
	m.mutex.Unlock()

	client, err := linear.NewClient(linear.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Linear[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddGCSConnectionFromConfig(connection *config.GCSConnection) error {
	m.mutex.Lock()
	if m.GCS == nil {
		m.GCS = make(map[string]*gcs.Client)
	}
	m.mutex.Unlock()

	client, err := gcs.NewClient(gcs.Config{
		ServiceAccountFile:               connection.ServiceAccountFile,
		ServiceAccountJSON:               connection.ServiceAccountJSON,
		UseApplicationDefaultCredentials: connection.UseApplicationDefaultCredentials,
		BucketName:                       connection.BucketName,
		PathToFile:                       connection.PathToFile,
		Layout:                           connection.Layout,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.GCS[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddIcebergConnectionFromConfig(connection *config.IcebergConnection) error {
	m.mutex.Lock()
	if m.Iceberg == nil {
		m.Iceberg = make(map[string]*iceberg.Client)
	}
	m.mutex.Unlock()

	client, err := iceberg.NewClient(iceberg.Config{
		CatalogName:     connection.CatalogName,
		Catalog:         connection.Catalog,
		Storage:         connection.Storage,
		CreateNamespace: connection.CreateNamespace,
		TableLocation:   connection.TableLocation,
		TablePath:       connection.TablePath,
		TableProperties: connection.TableProperties,
		Properties:      connection.Properties,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Iceberg[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddPersonioConnectionFromConfig(connection *config.PersonioConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Personio == nil {
		m.Personio = make(map[string]*personio.Client)
	}

	m.Personio[connection.Name] = personio.NewClient(personio.Config{
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
	})
	m.availableConnections[connection.Name] = m.Personio[connection.Name]
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddApplovinMaxConnectionFromConfig(connection *config.ApplovinMaxConnection) error {
	m.mutex.Lock()
	if m.ApplovinMax == nil {
		m.ApplovinMax = make(map[string]*applovinmax.Client)
	}
	m.mutex.Unlock()

	client, err := applovinmax.NewClient(applovinmax.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.ApplovinMax[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAppLovinConnectionFromConfig(connection *config.AppLovinConnection) error {
	m.mutex.Lock()
	if m.AppLovin == nil {
		m.AppLovin = make(map[string]*applovin.Client)
	}
	m.mutex.Unlock()

	client, err := applovin.NewClient(applovin.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.AppLovin[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSklikConnectionFromConfig(connection *config.SklikConnection) error {
	m.mutex.Lock()
	if m.Sklik == nil {
		m.Sklik = make(map[string]*sklik.Client)
	}
	m.mutex.Unlock()

	client, err := sklik.NewClient(sklik.Config{
		Token:  connection.Token,
		UserID: connection.UserID,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Sklik[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSumbleConnectionFromConfig(connection *config.SumbleConnection) error {
	m.mutex.Lock()
	if m.Sumble == nil {
		m.Sumble = make(map[string]*sumble.Client)
	}
	m.mutex.Unlock()

	client, err := sumble.NewClient(sumble.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Sumble[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddTwentyConnectionFromConfig(connection *config.TwentyConnection) error {
	m.mutex.Lock()
	if m.Twenty == nil {
		m.Twenty = make(map[string]*twenty.Client)
	}
	m.mutex.Unlock()

	client, err := twenty.NewClient(twenty.Config{
		Host:           connection.Host,
		APIKey:         connection.APIKey,
		Scheme:         connection.Scheme,
		BasePath:       connection.BasePath,
		PageSize:       connection.PageSize,
		RateLimit:      connection.RateLimit,
		IncludeDeleted: connection.IncludeDeleted,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Twenty[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAbraFlexiConnectionFromConfig(connection *config.AbraFlexiConnection) error {
	m.mutex.Lock()
	if m.AbraFlexi == nil {
		m.AbraFlexi = make(map[string]*abraflexi.Client)
	}
	m.mutex.Unlock()

	client, err := abraflexi.NewClient(abraflexi.Config{
		Host:             connection.Host,
		Path:             connection.Path,
		Username:         connection.Username,
		Password:         connection.Password,
		Company:          connection.Company,
		Scheme:           connection.Scheme,
		PageSize:         connection.PageSize,
		RateLimit:        connection.RateLimit,
		IncludeExpensive: connection.IncludeExpensive,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.AbraFlexi[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddExchangeRatesAPIConnectionFromConfig(connection *config.ExchangeRatesAPIConnection) error {
	m.mutex.Lock()
	if m.ExchangeRatesAPI == nil {
		m.ExchangeRatesAPI = make(map[string]*exchangeratesapi.Client)
	}
	m.mutex.Unlock()

	client, err := exchangeratesapi.NewClient(exchangeratesapi.Config{
		AccessKey: connection.AccessKey,
		Base:      connection.Base,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.ExchangeRatesAPI[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddFakturoidConnectionFromConfig(connection *config.FakturoidConnection) error {
	m.mutex.Lock()
	if m.Fakturoid == nil {
		m.Fakturoid = make(map[string]*fakturoid.Client)
	}
	m.mutex.Unlock()

	client, err := fakturoid.NewClient(fakturoid.Config{
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		Slug:         connection.Slug,
		UserAgent:    connection.UserAgent,
		RateLimit:    connection.RateLimit,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Fakturoid[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddLumifyConnectionFromConfig(connection *config.LumifyConnection) error {
	m.mutex.Lock()
	if m.Lumify == nil {
		m.Lumify = make(map[string]*lumify.Client)
	}
	m.mutex.Unlock()

	client, err := lumify.NewClient(lumify.Config{
		APIKey:  connection.APIKey,
		Sport:   connection.Sport,
		League:  connection.League,
		BaseURL: connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Lumify[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddBambooHRConnectionFromConfig(connection *config.BambooHRConnection) error {
	m.mutex.Lock()
	if m.BambooHR == nil {
		m.BambooHR = make(map[string]*bamboohr.Client)
	}
	m.mutex.Unlock()

	client, err := bamboohr.NewClient(bamboohr.Config{
		CompanyDomain: connection.CompanyDomain,
		APIKey:        connection.APIKey,
		AccessToken:   connection.AccessToken,
		Timezone:      connection.Timezone,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.BambooHR[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSatisMeterConnectionFromConfig(connection *config.SatisMeterConnection) error {
	m.mutex.Lock()
	if m.SatisMeter == nil {
		m.SatisMeter = make(map[string]*satismeter.Client)
	}
	m.mutex.Unlock()

	client, err := satismeter.NewClient(satismeter.Config{
		APIKey:    connection.APIKey,
		ProjectID: connection.ProjectID,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.SatisMeter[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddDeelConnectionFromConfig(connection *config.DeelConnection) error {
	m.mutex.Lock()
	if m.Deel == nil {
		m.Deel = make(map[string]*deel.Client)
	}
	m.mutex.Unlock()

	client, err := deel.NewClient(deel.Config{
		APIKey:      connection.APIKey,
		Environment: connection.Environment,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Deel[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddPipedriveConnectionFromConfig(connection *config.PipedriveConnection) error {
	m.mutex.Lock()
	if m.Pipedrive == nil {
		m.Pipedrive = make(map[string]*pipedrive.Client)
	}
	m.mutex.Unlock()

	client, err := pipedrive.NewClient(pipedrive.Config{
		APIToken: connection.APIToken,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Pipedrive[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddClickupConnectionFromConfig(connection *config.ClickupConnection) error {
	m.mutex.Lock()
	if m.Clickup == nil {
		m.Clickup = make(map[string]*clickup.Client)
	}
	m.mutex.Unlock()

	client, err := clickup.NewClient(clickup.Config{
		APIToken: connection.APIToken,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Clickup[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddJobtreadConnectionFromConfig(connection *config.JobtreadConnection) error {
	m.mutex.Lock()
	if m.Jobtread == nil {
		m.Jobtread = make(map[string]*jobtread.Client)
	}
	m.mutex.Unlock()

	client, err := jobtread.NewClient(jobtread.Config{
		GrantKey:       connection.GrantKey,
		OrganizationID: connection.OrganizationID,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Jobtread[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddPosthogConnectionFromConfig(connection *config.PosthogConnection) error {
	m.mutex.Lock()
	if m.Posthog == nil {
		m.Posthog = make(map[string]*posthog.Client)
	}
	m.mutex.Unlock()

	client, err := posthog.NewClient(posthog.Config{
		PersonalAPIKey: connection.PersonalAPIKey,
		ProjectID:      connection.ProjectID,
		BaseURL:        connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Posthog[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddQuickBooksConnectionFromConfig(connection *config.QuickBooksConnection) error {
	m.mutex.Lock()
	if m.QuickBooks == nil {
		m.QuickBooks = make(map[string]*quickbooks.Client)
	}
	m.mutex.Unlock()

	client, err := quickbooks.NewClient(quickbooks.Config{
		CompanyID:    connection.CompanyID,
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		RefreshToken: connection.RefreshToken,
		Environment:  connection.Environment,
		MinorVersion: connection.MinorVersion,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.QuickBooks[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddPinterestConnectionFromConfig(connection *config.PinterestConnection) error {
	m.mutex.Lock()
	if m.Pinterest == nil {
		m.Pinterest = make(map[string]*pinterest.Client)
	}
	m.mutex.Unlock()

	client, err := pinterest.NewClient(pinterest.Config{
		AccessToken: connection.AccessToken,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Pinterest[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddTrustpilotConnectionFromConfig(connection *config.TrustpilotConnection) error {
	m.mutex.Lock()
	if m.Trustpilot == nil {
		m.Trustpilot = make(map[string]*trustpilot.Client)
	}
	m.mutex.Unlock()

	client, err := trustpilot.NewClient(trustpilot.Config{
		BusinessUnitID: connection.BusinessUnitID,
		APIKey:         connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Trustpilot[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddISOCPulseConnectionFromConfig(connection *config.ISOCPulseConnection) error {
	m.mutex.Lock()
	if m.ISOCPulse == nil {
		m.ISOCPulse = make(map[string]*isocpulse.Client)
	}
	m.mutex.Unlock()

	client, err := isocpulse.NewClient(isocpulse.Config{
		Token: connection.Token,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.ISOCPulse[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddInfluxDBConnectionFromConfig(connection *config.InfluxDBConnection) error {
	m.mutex.Lock()
	if m.InfluxDB == nil {
		m.InfluxDB = make(map[string]*influxdb.Client)
	}
	m.mutex.Unlock()

	client, err := influxdb.NewClient(influxdb.Config{
		Host:   connection.Host,
		Port:   connection.Port,
		Token:  connection.Token,
		Org:    connection.Org,
		Bucket: connection.Bucket,
		Secure: connection.Secure,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.InfluxDB[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddWiseConnectionFromConfig(connection *config.WiseConnection) error {
	m.mutex.Lock()
	if m.Wise == nil {
		m.Wise = make(map[string]*wise.Client)
	}
	m.mutex.Unlock()

	client, err := wise.NewClient(wise.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Wise[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddZoomConnectionFromConfig(connection *config.ZoomConnection) error {
	m.mutex.Lock()
	if m.Zoom == nil {
		m.Zoom = make(map[string]*zoom.Client)
	}
	m.mutex.Unlock()

	client, err := zoom.NewClient(zoom.Config{
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		AccountID:    connection.AccountID,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Zoom[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddMixpanelConnectionFromConfig(connection *config.MixpanelConnection) error {
	m.mutex.Lock()
	if m.Mixpanel == nil {
		m.Mixpanel = make(map[string]*mixpanel.Client)
	}
	m.mutex.Unlock()

	client, err := mixpanel.NewClient(mixpanel.Config{
		Username:  connection.Username,
		Password:  connection.Password,
		APISecret: connection.APISecret,
		ProjectID: connection.ProjectID,
		Server:    connection.Server,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Mixpanel[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddAmplitudeConnectionFromConfig(connection *config.AmplitudeConnection) error {
	m.mutex.Lock()
	if m.Amplitude == nil {
		m.Amplitude = make(map[string]*amplitude.Client)
	}
	m.mutex.Unlock()

	client, err := amplitude.NewClient(amplitude.Config{
		APIKey:    connection.APIKey,
		SecretKey: connection.SecretKey,
		Region:    connection.Region,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Amplitude[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddFastspringConnectionFromConfig(connection *config.FastspringConnection) error {
	m.mutex.Lock()
	if m.Fastspring == nil {
		m.Fastspring = make(map[string]*fastspring.Client)
	}
	m.mutex.Unlock()

	client, err := fastspring.NewClient(fastspring.Config{
		Username: connection.Username,
		Password: connection.Password,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Fastspring[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddTwoCheckoutConnectionFromConfig(connection *config.TwoCheckoutConnection) error {
	m.mutex.Lock()
	if m.TwoCheckout == nil {
		m.TwoCheckout = make(map[string]*twocheckout.Client)
	}
	m.mutex.Unlock()

	client, err := twocheckout.NewClient(twocheckout.Config{
		MerchantCode: connection.MerchantCode,
		SecretKey:    connection.SecretKey,
		BaseURL:      connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.TwoCheckout[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddPayrailsConnectionFromConfig(connection *config.PayrailsConnection) error {
	m.mutex.Lock()
	if m.Payrails == nil {
		m.Payrails = make(map[string]*payrails.Client)
	}
	m.mutex.Unlock()

	client, err := payrails.NewClient(payrails.Config{
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		CertPath:     connection.CertPath,
		KeyPath:      connection.KeyPath,
		Cert:         connection.Cert,
		Key:          connection.Key,
		Environment:  connection.Environment,
		BaseURL:      connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Payrails[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddGoogleAnalyticsConnectionFromConfig(connection *config.GoogleAnalyticsConnection) error {
	m.mutex.Lock()
	if m.GoogleAnalytics == nil {
		m.GoogleAnalytics = make(map[string]*googleanalytics.Client)
	}
	m.mutex.Unlock()

	client, err := googleanalytics.NewClient(googleanalytics.Config{
		ServiceAccountFile: connection.ServiceAccountFile,
		ServiceAccountJSON: connection.ServiceAccountJSON,
		PropertyID:         connection.PropertyID,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.GoogleAnalytics[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddGSCConnectionFromConfig(connection *config.GSCConnection) error {
	m.mutex.Lock()
	if m.GSC == nil {
		m.GSC = make(map[string]*gsc.Client)
	}
	m.mutex.Unlock()

	client, err := gsc.NewClient(&gsc.Config{
		ServiceAccountFile: connection.ServiceAccountFile,
		ServiceAccountJSON: connection.ServiceAccountJSON,
		SiteURL:            connection.SiteURL,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.GSC[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddSalesforceConnectionFromConfig(connection *config.SalesforceConnection) error {
	m.mutex.Lock()
	if m.Salesforce == nil {
		m.Salesforce = make(map[string]*salesforce.Client)
	}
	m.mutex.Unlock()

	client, err := salesforce.NewClient(salesforce.Config{
		Username:     connection.Username,
		Password:     connection.Password,
		Token:        connection.Token,
		AccessToken:  connection.AccessToken,
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		Domain:       connection.Domain,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Salesforce[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddSQLiteConnectionFromConfig(connection *config.SQLiteConnection) error {
	m.mutex.Lock()
	if m.SQLite == nil {
		m.SQLite = make(map[string]*sqlite.Client)
	}
	m.mutex.Unlock()

	client, err := sqlite.NewClient(sqlite.Config{
		Path: connection.Path,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.SQLite[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddOracleConnectionFromConfig(connection *config.OracleConnection) error {
	m.mutex.Lock()
	if m.Oracle == nil {
		m.Oracle = make(map[string]*oracle.Client)
	}
	m.mutex.Unlock()

	client, err := oracle.NewClient(oracle.Config{
		Username:     connection.Username,
		Password:     connection.Password,
		Host:         connection.Host,
		Port:         connection.Port,
		ServiceName:  connection.ServiceName,
		SID:          connection.SID,
		Role:         connection.Role,
		SSL:          connection.SSL,
		SSLVerify:    connection.SSLVerify,
		PrefetchRows: connection.PrefetchRows,
		TraceFile:    connection.TraceFile,
		Wallet:       connection.Wallet,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Oracle[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddKinesisConnectionFromConfig(connection *config.KinesisConnection) error {
	m.mutex.Lock()
	if m.Kinesis == nil {
		m.Kinesis = make(map[string]*kinesis.Client)
	}
	m.mutex.Unlock()

	client, err := kinesis.NewClient(kinesis.Config{
		AccessKeyID:     connection.AccessKeyID,
		SecretAccessKey: connection.SecretAccessKey,
		Region:          connection.Region,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Kinesis[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddDB2ConnectionFromConfig(connection *config.DB2Connection) error {
	m.mutex.Lock()
	if m.DB2 == nil {
		m.DB2 = make(map[string]*db2.Client)
	}
	m.mutex.Unlock()

	client, err := db2.NewClient(db2.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		Database: connection.Database,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.DB2[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddPhantombusterConnectionFromConfig(connection *config.PhantombusterConnection) error {
	m.mutex.Lock()
	if m.Phantombuster == nil {
		m.Phantombuster = make(map[string]*phantombuster.Client)
	}
	m.mutex.Unlock()

	client, err := phantombuster.NewClient(phantombuster.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Phantombuster[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddAttioConnectionFromConfig(connection *config.AttioConnection) error {
	m.mutex.Lock()
	if m.Attio == nil {
		m.Attio = make(map[string]*attio.Client)
	}
	m.mutex.Unlock()

	client, err := attio.NewClient(attio.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Attio[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddElasticsearchConnectionFromConfig(connection *config.ElasticsearchConnection) error {
	m.mutex.Lock()
	if m.Elasticsearch == nil {
		m.Elasticsearch = make(map[string]*elasticsearch.Client)
	}
	m.mutex.Unlock()

	client, err := elasticsearch.NewClient(elasticsearch.Config{
		Username:    connection.Username,
		Password:    connection.Password,
		Host:        connection.Host,
		Port:        connection.Port,
		Secure:      connection.Secure,
		VerifyCerts: connection.VerifyCerts,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Elasticsearch[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddFrankfurterConnectionFromConfig(connection *config.FrankfurterConnection) error {
	m.mutex.Lock()
	if m.Frankfurter == nil {
		m.Frankfurter = make(map[string]*frankfurter.Client)
	}
	m.mutex.Unlock()

	client, err := frankfurter.NewClient(frankfurter.Config{})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Frankfurter[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddFluxxConnectionFromConfig(connection *config.FluxxConnection) error {
	m.mutex.Lock()
	if m.Fluxx == nil {
		m.Fluxx = make(map[string]*fluxx.Client)
	}
	m.mutex.Unlock()

	client, err := fluxx.NewClient(&fluxx.Config{
		Instance:     connection.Instance,
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Fluxx[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddFreshdeskConnectionFromConfig(connection *config.FreshdeskConnection) error {
	m.mutex.Lock()
	if m.Freshdesk == nil {
		m.Freshdesk = make(map[string]*freshdesk.Client)
	}
	m.mutex.Unlock()

	client, err := freshdesk.NewClient(freshdesk.Config{
		Domain: connection.Domain,
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Freshdesk[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddOktaConnectionFromConfig(connection *config.OktaConnection) error {
	m.mutex.Lock()
	if m.Okta == nil {
		m.Okta = make(map[string]*okta.Client)
	}
	m.mutex.Unlock()

	client, err := okta.NewClient(okta.Config{
		Domain: connection.Domain,
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Okta[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddFundraiseUpConnectionFromConfig(connection *config.FundraiseUpConnection) error {
	m.mutex.Lock()
	if m.FundraiseUp == nil {
		m.FundraiseUp = make(map[string]*fundraiseup.Client)
	}
	m.mutex.Unlock()

	client, err := fundraiseup.NewClient(fundraiseup.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.FundraiseUp[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddFirefliesConnectionFromConfig(connection *config.FirefliesConnection) error {
	m.mutex.Lock()
	if m.Fireflies == nil {
		m.Fireflies = make(map[string]*fireflies.Client)
	}
	m.mutex.Unlock()

	client, err := fireflies.NewClient(fireflies.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Fireflies[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddTrelloConnectionFromConfig(connection *config.TrelloConnection) error {
	m.mutex.Lock()
	if m.Trello == nil {
		m.Trello = make(map[string]*trello.Client)
	}
	m.mutex.Unlock()

	client, err := trello.NewClient(trello.Config{
		APIKey: connection.APIKey,
		Token:  connection.Token,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Trello[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddJiraConnectionFromConfig(connection *config.JiraConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Jira == nil {
		m.Jira = make(map[string]*jira.Client)
	}

	client, err := jira.NewClient(jira.Config{
		Domain:   connection.Domain,
		Email:    connection.Email,
		APIToken: connection.APIToken,
		CloudID:  connection.CloudID,
		BaseURL:  connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.Jira[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddMondayConnectionFromConfig(connection *config.MondayConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Monday == nil {
		m.Monday = make(map[string]*monday.Client)
	}

	client, err := monday.NewClient(monday.Config{
		APIToken: connection.APIToken,
	})
	if err != nil {
		return err
	}
	m.Monday[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddPlusVibeAIConnectionFromConfig(connection *config.PlusVibeAIConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.PlusVibeAI == nil {
		m.PlusVibeAI = make(map[string]*plusvibeai.Client)
	}

	client, err := plusvibeai.NewClient(plusvibeai.Config{
		APIKey:      connection.APIKey,
		WorkspaceID: connection.WorkspaceID,
	})
	if err != nil {
		return err
	}
	m.PlusVibeAI[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddBruinCloudConnectionFromConfig(connection *config.BruinCloudConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.BruinCloud == nil {
		m.BruinCloud = make(map[string]*bruincloud.Client)
	}

	client, err := bruincloud.NewClient(bruincloud.Config{
		APIToken: connection.APIToken,
	})
	if err != nil {
		return err
	}
	m.BruinCloud[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddPrimerConnectionFromConfig(connection *config.PrimerConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Primer == nil {
		m.Primer = make(map[string]*primer.Client)
	}

	client, err := primer.NewClient(primer.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}
	m.Primer[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddIndeedConnectionFromConfig(connection *config.IndeedConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Indeed == nil {
		m.Indeed = make(map[string]*indeed.Client)
	}

	client, err := indeed.NewClient(indeed.Config{
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		EmployerID:   connection.EmployerID,
	})
	if err != nil {
		return err
	}
	m.Indeed[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddCustomerIoConnectionFromConfig(connection *config.CustomerIoConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.CustomerIo == nil {
		m.CustomerIo = make(map[string]*customerio.Client)
	}

	client, err := customerio.NewClient(customerio.Config{
		APIKey: connection.APIKey,
		Region: connection.Region,
	})
	if err != nil {
		return err
	}
	m.CustomerIo[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddCleverTapConnectionFromConfig(connection *config.CleverTapConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.CleverTap == nil {
		m.CleverTap = make(map[string]*clevertap.Client)
	}

	client, err := clevertap.NewClient(clevertap.Config{
		AccountID: connection.AccountID,
		Passcode:  connection.Passcode,
		Region:    connection.Region,
		Timezone:  connection.Timezone,
	})
	if err != nil {
		return err
	}
	m.CleverTap[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddSendgridConnectionFromConfig(connection *config.SendgridConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Sendgrid == nil {
		m.Sendgrid = make(map[string]*sendgrid.Client)
	}

	client, err := sendgrid.NewClient(sendgrid.Config{
		APIKey:     connection.APIKey,
		OnBehalfOf: connection.OnBehalfOf,
	})
	if err != nil {
		return err
	}
	m.Sendgrid[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddTwilioConnectionFromConfig(connection *config.TwilioConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Twilio == nil {
		m.Twilio = make(map[string]*twilio.Client)
	}

	client, err := twilio.NewClient(twilio.Config{
		AccountSID: connection.AccountSID,
		AuthToken:  connection.AuthToken,
		APIKey:     connection.APIKey,
		APISecret:  connection.APISecret,
	})
	if err != nil {
		return err
	}
	m.Twilio[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddBrazeConnectionFromConfig(connection *config.BrazeConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Braze == nil {
		m.Braze = make(map[string]*braze.Client)
	}

	client, err := braze.NewClient(braze.Config{
		APIKey:   connection.APIKey,
		Endpoint: connection.Endpoint,
	})
	if err != nil {
		return err
	}
	m.Braze[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddEspnConnectionFromConfig(connection *config.EspnConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Espn == nil {
		m.Espn = make(map[string]*espn.Client)
	}

	client, err := espn.NewClient(espn.Config{
		Sport:   connection.Sport,
		League:  connection.League,
		Season:  connection.Season,
		Limit:   connection.Limit,
		BaseURL: connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.Espn[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddAPIFootballConnectionFromConfig(connection *config.APIFootballConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.APIFootball == nil {
		m.APIFootball = make(map[string]*apifootball.Client)
	}

	client, err := apifootball.NewClient(apifootball.Config{
		APIKey:   connection.APIKey,
		League:   connection.League,
		Season:   connection.Season,
		Timezone: connection.Timezone,
		BaseURL:  connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.APIFootball[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddFootballDataConnectionFromConfig(connection *config.FootballDataConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.FootballData == nil {
		m.FootballData = make(map[string]*footballdata.Client)
	}

	client, err := footballdata.NewClient(footballdata.Config{
		APIKey:         connection.APIKey,
		Competition:    connection.Competition,
		Season:         connection.Season,
		BaseURL:        connection.BaseURL,
		Matchday:       connection.Matchday,
		Status:         connection.Status,
		Stage:          connection.Stage,
		Group:          connection.Group,
		UnfoldGoals:    connection.UnfoldGoals,
		UnfoldBookings: connection.UnfoldBookings,
		UnfoldSubs:     connection.UnfoldSubs,
		UnfoldLineups:  connection.UnfoldLineups,
	})
	if err != nil {
		return err
	}
	m.FootballData[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddBallDontLieConnectionFromConfig(connection *config.BallDontLieConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.BallDontLie == nil {
		m.BallDontLie = make(map[string]*balldontlie.Client)
	}

	client, err := balldontlie.NewClient(balldontlie.Config{
		APIKey:  connection.APIKey,
		Season:  connection.Season,
		BaseURL: connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.BallDontLie[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddDuneConnectionFromConfig(connection *config.DuneConnection) error {
	m.mutex.Lock()
	if m.Dune == nil {
		m.Dune = make(map[string]*dune.Client)
	}
	m.mutex.Unlock()

	client, err := dune.NewClient(&dune.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Dune[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddOdooConnectionFromConfig(connection *config.OdooConnection) error {
	m.mutex.Lock()
	if m.Odoo == nil {
		m.Odoo = make(map[string]*odoo.Client)
	}
	m.mutex.Unlock()

	client, err := odoo.NewClient(&odoo.Config{
		Host:     connection.Host,
		Port:     connection.Port,
		APIKey:   connection.APIKey,
		Database: connection.Database,
		Username: connection.Username,
		Scheme:   connection.Scheme,
		API:      connection.API,
		PageSize: connection.PageSize,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Odoo[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddBreezyHRConnectionFromConfig(connection *config.BreezyHRConnection) error {
	m.mutex.Lock()
	if m.BreezyHR == nil {
		m.BreezyHR = make(map[string]*breezyhr.Client)
	}
	m.mutex.Unlock()

	client, err := breezyhr.NewClient(&breezyhr.Config{
		APIKey:    connection.APIKey,
		CompanyID: connection.CompanyID,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.BreezyHR[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddPeeringDBConnectionFromConfig(connection *config.PeeringDBConnection) error {
	m.mutex.Lock()
	if m.PeeringDB == nil {
		m.PeeringDB = make(map[string]*peeringdb.Client)
	}
	m.mutex.Unlock()

	client, err := peeringdb.NewClient(&peeringdb.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.PeeringDB[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddBrevoConnectionFromConfig(connection *config.BrevoConnection) error {
	m.mutex.Lock()
	if m.Brevo == nil {
		m.Brevo = make(map[string]*brevo.Client)
	}
	m.mutex.Unlock()

	client, err := brevo.NewClient(&brevo.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Brevo[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddIggyConnectionFromConfig(connection *config.IggyConnection) error {
	m.mutex.Lock()
	if m.Iggy == nil {
		m.Iggy = make(map[string]*iggy.Client)
	}
	m.mutex.Unlock()

	client, err := iggy.NewClient(&iggy.Config{
		Host:     connection.Host,
		Port:     connection.Port,
		Username: connection.Username,
		Password: connection.Password,
		Stream:   connection.Stream,
		GroupID:  connection.GroupID,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Iggy[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddTaskadeConnectionFromConfig(connection *config.TaskadeConnection) error {
	m.mutex.Lock()
	if m.Taskade == nil {
		m.Taskade = make(map[string]*taskade.Client)
	}
	m.mutex.Unlock()

	client, err := taskade.NewClient(&taskade.Config{
		APIKey: connection.APIKey,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Taskade[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddConcurConnectionFromConfig(connection *config.ConcurConnection) error {
	m.mutex.Lock()
	if m.Concur == nil {
		m.Concur = make(map[string]*concur.Client)
	}
	m.mutex.Unlock()

	client, err := concur.NewClient(&concur.Config{
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		RefreshToken: connection.RefreshToken,
		AccessToken:  connection.AccessToken,
		Geolocation:  connection.Geolocation,
		Lang:         connection.Lang,
		BaseURL:      connection.BaseURL,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Concur[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddVitallyConnectionFromConfig(connection *config.VitallyConnection) error {
	m.mutex.Lock()
	if m.Vitally == nil {
		m.Vitally = make(map[string]*vitally.Client)
	}
	m.mutex.Unlock()

	client, err := vitally.NewClient(vitally.Config{
		APIKey:    connection.APIKey,
		Subdomain: connection.Subdomain,
		Region:    connection.Region,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Vitally[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddGongConnectionFromConfig(connection *config.GongConnection) error {
	m.mutex.Lock()
	if m.Gong == nil {
		m.Gong = make(map[string]*gong.Client)
	}
	m.mutex.Unlock()

	client, err := gong.NewClient(gong.Config{
		AccessKey:       connection.AccessKey,
		AccessKeySecret: connection.AccessKeySecret,
		AccessToken:     connection.AccessToken,
		BaseURL:         connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Gong[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddOutreachConnectionFromConfig(connection *config.OutreachConnection) error {
	m.mutex.Lock()
	if m.Outreach == nil {
		m.Outreach = make(map[string]*outreach.Client)
	}
	m.mutex.Unlock()

	client, err := outreach.NewClient(outreach.Config{
		S2SAppID:     connection.S2SAppID,
		InstallID:    connection.InstallID,
		PrivateKey:   connection.PrivateKey,
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		RefreshToken: connection.RefreshToken,
		AccessToken:  connection.AccessToken,
		BaseURL:      connection.BaseURL,
		TokenURL:     connection.TokenURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Outreach[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddConfluenceConnectionFromConfig(connection *config.ConfluenceConnection) error {
	m.mutex.Lock()
	if m.Confluence == nil {
		m.Confluence = make(map[string]*confluence.Client)
	}
	m.mutex.Unlock()

	client, err := confluence.NewClient(confluence.Config{
		Domain:     connection.Domain,
		Email:      connection.Email,
		APIToken:   connection.APIToken,
		BodyFormat: connection.BodyFormat,
		CloudID:    connection.CloudID,
		BaseURL:    connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Confluence[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSageIntacctConnectionFromConfig(connection *config.SageIntacctConnection) error {
	m.mutex.Lock()
	if m.SageIntacct == nil {
		m.SageIntacct = make(map[string]*sageintacct.Client)
	}
	m.mutex.Unlock()

	client, err := sageintacct.NewClient(sageintacct.Config{
		ClientID:     connection.ClientID,
		ClientSecret: connection.ClientSecret,
		Username:     connection.Username,
		RefreshToken: connection.RefreshToken,
		AccessToken:  connection.AccessToken,
		Entity:       connection.Entity,
		BaseURL:      connection.BaseURL,
		TokenURL:     connection.TokenURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.SageIntacct[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddAvalaraConnectionFromConfig(connection *config.AvalaraConnection) error {
	m.mutex.Lock()
	if m.Avalara == nil {
		m.Avalara = make(map[string]*avalara.Client)
	}
	m.mutex.Unlock()

	client, err := avalara.NewClient(avalara.Config{
		AccountID:    connection.AccountID,
		LicenseKey:   connection.LicenseKey,
		Environment:  connection.Environment,
		HistoryStart: connection.HistoryStart,
		BaseURL:      connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Avalara[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddElevenXConnectionFromConfig(connection *config.ElevenXConnection) error {
	m.mutex.Lock()
	if m.ElevenX == nil {
		m.ElevenX = make(map[string]*elevenx.Client)
	}
	m.mutex.Unlock()

	client, err := elevenx.NewClient(elevenx.Config{
		APIKey:  connection.APIKey,
		OrgID:   connection.OrgID,
		BaseURL: connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.ElevenX[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddPitchAPIConnectionFromConfig(connection *config.PitchAPIConnection) error {
	m.mutex.Lock()
	if m.PitchAPI == nil {
		m.PitchAPI = make(map[string]*pitchapi.Client)
	}
	m.mutex.Unlock()

	client, err := pitchapi.NewClient(pitchapi.Config{
		APIKey:  connection.APIKey,
		Days:    connection.Days,
		League:  connection.League,
		Season:  connection.Season,
		BaseURL: connection.BaseURL,
	})
	if err != nil {
		return err
	}
	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.PitchAPI[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddPrivatusConnectionFromConfig(connection *config.PrivatusConnection) error {
	m.mutex.Lock()
	if m.Privatus == nil {
		m.Privatus = make(map[string]*privatus.Client)
	}
	m.mutex.Unlock()

	client, err := privatus.NewClient(&privatus.Config{
		APIKey:  connection.APIKey,
		SiteIDs: connection.SiteIDs,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Privatus[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddEMRServerlessConnectionFromConfig(connection *config.EMRServerlessConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.EMRSeverless == nil {
		m.EMRSeverless = make(map[string]*emr_serverless.Client)
	}
	client, err := emr_serverless.NewClient(emr_serverless.Config{
		AccessKey:     connection.AccessKey,
		SecretKey:     connection.SecretKey,
		ApplicationID: connection.ApplicationID,
		ExecutionRole: connection.ExecutionRole,
		Region:        connection.Region,
		Workspace:     connection.Workspace,
	})
	if err != nil {
		return err
	}
	m.EMRSeverless[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddDataprocServerlessConnectionFromConfig(connection *config.DataprocServerlessConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.DataprocServerless == nil {
		m.DataprocServerless = make(map[string]*dataprocserverless.Client)
	}
	client, err := dataprocserverless.NewClient(dataprocserverless.Config{
		ServiceAccountJSON:               connection.ServiceAccountJSON,
		ServiceAccountFile:               connection.ServiceAccountFile,
		UseApplicationDefaultCredentials: connection.UseApplicationDefaultCredentials,
		ProjectID:                        connection.ProjectID,
		Workspace:                        connection.Workspace,
		Region:                           connection.Region,
		ExecutionRole:                    connection.ExecutionRole,
		SubnetworkURI:                    connection.SubnetworkURI,
		NetworkTags:                      connection.NetworkTags,
		KmsKey:                           connection.KmsKey,
		StagingBucket:                    connection.StagingBucket,
		MetastoreService:                 connection.MetastoreService,
	})
	if err != nil {
		return err
	}
	m.DataprocServerless[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddGenericConnectionFromConfig(connection *config.GenericConnection) error {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.Generic == nil {
		m.Generic = make(map[string]*config.GenericConnection)
	}

	m.Generic[connection.Name] = connection
	m.availableConnections[connection.Name] = connection
	m.AllConnectionDetails[connection.Name] = connection
	return nil
}

func (m *Manager) AddTableauConnectionFromConfig(connection *config.TableauConnection) error {
	m.mutex.Lock()
	if m.Tableau == nil {
		m.Tableau = make(map[string]*tableau.Client)
	}
	m.mutex.Unlock()

	client, err := tableau.NewClient(tableau.Config{
		Name:                      connection.Name,
		Host:                      connection.Host,
		Username:                  connection.Username,
		Password:                  connection.Password,
		PersonalAccessTokenName:   connection.PersonalAccessTokenName,
		PersonalAccessTokenSecret: connection.PersonalAccessTokenSecret,
		SiteID:                    connection.SiteID,
		APIVersion:                connection.APIVersion,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Tableau[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddQuickSightConnectionFromConfig(connection *config.QuickSightConnection) error {
	m.mutex.Lock()
	if m.QuickSight == nil {
		m.QuickSight = make(map[string]*quicksight.Client)
	}
	m.mutex.Unlock()

	client, err := quicksight.NewClient(quicksight.Config{
		Name:               connection.Name,
		AwsAccessKeyID:     connection.AwsAccessKeyID,
		AwsSecretAccessKey: connection.AwsSecretAccessKey,
		AwsSessionToken:    connection.AwsSessionToken,
		AwsRegion:          connection.AwsRegion,
		AwsAccountID:       connection.AwsAccountID,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.QuickSight[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddTrinoConnectionFromConfig(connection *config.TrinoConnection) error {
	m.mutex.Lock()
	if m.Trino == nil {
		m.Trino = make(map[string]*trino.Client)
	}
	m.mutex.Unlock()

	config := trino.Config{
		Username: connection.Username,
		Password: connection.Password,
		Host:     connection.Host,
		Port:     connection.Port,
		Catalog:  connection.Catalog,
		Schema:   connection.Schema,
	}

	client, err := trino.NewClient(config)
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Trino[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddStarRocksConnectionFromConfig(connection *config.StarRocksConnection) error {
	m.mutex.Lock()
	if m.StarRocks == nil {
		m.StarRocks = make(map[string]*starrocks.Client)
	}
	m.mutex.Unlock()

	client, err := starrocks.NewClient(starrocks.Config{
		Username:       connection.Username,
		Password:       connection.Password,
		Host:           connection.Host,
		Port:           connection.Port,
		Database:       connection.Database,
		Catalog:        connection.Catalog,
		SSL:            connection.SSL,
		HTTPPort:       connection.HTTPPort,
		HTTPScheme:     connection.HTTPScheme,
		ReplicationNum: connection.ReplicationNum,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.StarRocks[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddDremioConnectionFromConfig(connection *config.DremioConnection) error {
	m.mutex.Lock()
	if m.Dremio == nil {
		m.Dremio = make(map[string]*dremio.Client)
	}
	m.mutex.Unlock()

	client, err := dremio.NewClient(dremio.Config{
		Host:          connection.Host,
		Port:          connection.Port,
		Username:      connection.Username,
		Password:      connection.Password,
		Token:         connection.Token,
		Database:      connection.Database,
		TLS:           connection.TLS,
		TLSSkipVerify: connection.TLSSkipVerify,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Dremio[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSailConnectionFromConfig(connection *config.SailConnection) error {
	m.mutex.Lock()
	if m.Sail == nil {
		m.Sail = make(map[string]*sail.Client)
	}
	m.mutex.Unlock()

	client, err := sail.NewClient(sail.Config{
		Host:          connection.Host,
		Port:          connection.Port,
		Username:      connection.Username,
		Password:      connection.Password,
		Token:         connection.Token,
		Database:      connection.Database,
		TLS:           connection.TLS,
		TLSSkipVerify: connection.TLSSkipVerify,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Sail[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddSparkConnectionFromConfig(ctx context.Context, connection *config.SparkConnection) error {
	m.mutex.Lock()
	if m.Spark == nil {
		m.Spark = make(map[string]*spark.Client)
	}
	m.mutex.Unlock()

	client, err := spark.NewClient(ctx, spark.Config{
		URI:               connection.URI,
		Catalog:           connection.Catalog,
		IngestLocation:    connection.IngestLocation,
		IngestStagingArea: connection.IngestStagingArea,
		Options:           connection.Options,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Spark[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func (m *Manager) AddVerticaConnectionFromConfig(connection *config.VerticaConnection) error {
	m.mutex.Lock()
	if m.Vertica == nil {
		m.Vertica = make(map[string]*vertica.DB)
	}
	m.mutex.Unlock()

	client, err := vertica.NewDB(&vertica.Config{
		Username:              connection.Username,
		Password:              connection.Password,
		Host:                  connection.Host,
		Port:                  connection.Port,
		Database:              connection.Database,
		Schema:                connection.Schema,
		TLSMode:               connection.TLSMode,
		ConnectionLoadBalance: connection.ConnectionLoadBalance,
		BackupServerNode:      connection.BackupServerNode,
	})
	if err != nil {
		return err
	}

	m.mutex.Lock()
	defer m.mutex.Unlock()
	m.Vertica[connection.Name] = client
	m.availableConnections[connection.Name] = client
	m.AllConnectionDetails[connection.Name] = connection

	return nil
}

func processConnections[T config.Named](connections []T, adder func(*T) error, wg *conc.WaitGroup, errList *[]error, mu *sync.Mutex) {
	if connections == nil {
		return
	}
	for i := range connections {
		conn := &connections[i]
		wg.Go(func() {
			err := adder(conn)
			if err != nil {
				mu.Lock()
				*errList = append(*errList, errors.Wrapf(err, "failed to add connection %q", (*conn).GetName()))
				mu.Unlock()
			}
		})
	}
}

// NewManagerFromConfig creates a connection Manager using a background context.
// Prefer NewManagerFromConfigWithContext to propagate cancellation and deadlines.
func NewManagerFromConfig(cm *config.Config) (config.ConnectionAndDetailsGetter, []error) {
	return NewManagerFromConfigWithContext(context.Background(), cm)
}

// NewManagerFromConfigWithContext creates a connection Manager using the provided context
// for any connection initializations that support context (e.g., Postgres/Redshift).
func NewManagerFromConfigWithContext(ctx context.Context, cm *config.Config) (config.ConnectionAndDetailsGetter, []error) {
	if cm.HasExternalVaultConnections() {
		return newExternalVaultManager(ctx, cm)
	}

	cm.SelectedEnvironment.Connections.ExpandEnvVarPlaceholders()
	return buildManager(ctx, cm)
}

// buildManager builds the selected environment's connections with their settings used as they are.
func buildManager(ctx context.Context, cm *config.Config) (config.ConnectionAndDetailsGetter, []error) {
	// Drivers echo DSNs, secrets included, in their errors; registering the
	// secrets lets the CLI hide them wherever such an error is printed.
	mask.Register(mask.InlineSensitiveValues(cm.SelectedEnvironment.Connections)...)

	connectionManager := &Manager{}
	connectionManager.availableConnections = make(map[string]any)
	connectionManager.AllConnectionDetails = make(map[string]any)
	connectionManager.connectionTypes = cm.SelectedEnvironment.Connections.ConnectionsSummaryList()

	var wg conc.WaitGroup
	var errList []error
	var mu sync.Mutex

	processConnections(cm.SelectedEnvironment.Connections.AthenaConnection, connectionManager.AddAthenaConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.AwsConnection, connectionManager.AddAwsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.GoogleCloudPlatform, connectionManager.AddBqConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Snowflake, connectionManager.AddSfConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Postgres, func(conn *config.PostgresConnection) error {
		return connectionManager.AddPgConnectionFromConfig(ctx, conn)
	}, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.RedShift, func(conn *config.RedshiftConnection) error {
		return connectionManager.AddRedshiftConnectionFromConfig(ctx, conn)
	}, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.MsSQL, connectionManager.AddMsSQLConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.ADLS, connectionManager.AddADLSConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.AzureBlob, connectionManager.AddAzureBlobConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Synapse, connectionManager.AddSynapseSQLConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Fabric, connectionManager.AddFabricConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.OneLake, connectionManager.AddOneLakeConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Databricks, connectionManager.AddDatabricksConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Mongo, connectionManager.AddMongoConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Cassandra, connectionManager.AddCassandraConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Couchbase, connectionManager.AddCouchbaseConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.CouchDB, connectionManager.AddCouchDBConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.CrateDB, connectionManager.AddCrateDBConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.CSV, connectionManager.AddCSVConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Cursor, connectionManager.AddCursorConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.MongoAtlas, connectionManager.AddMongoAtlasConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.MySQL, connectionManager.AddMySQLConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Doris, connectionManager.AddDorisConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Vitess, connectionManager.AddVitessConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Planetscale, connectionManager.AddPlanetScaleConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Notion, connectionManager.AddNotionConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Allium, connectionManager.AddAlliumConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.HANA, connectionManager.AddHANAConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Hostaway, connectionManager.AddHostawayConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.HTTP, connectionManager.AddHTTPConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Shopify, connectionManager.AddShopifyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Gorgias, connectionManager.AddGorgiasConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.G2, connectionManager.AddG2ConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Klaviyo, connectionManager.AddKlaviyoConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Adjust, connectionManager.AddAdjustConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Adapty, connectionManager.AddAdaptyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.SurveyMonkey, connectionManager.AddSurveyMonkeyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Typeform, connectionManager.AddTypeformConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Anthropic, connectionManager.AddAnthropicConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.OpenAI, connectionManager.AddAPIKeyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.OpenCode, connectionManager.AddAPIKeyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.OpenRouter, connectionManager.AddAPIKeyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Google, connectionManager.AddAPIKeyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Typesafe, connectionManager.AddAPIKeyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Intercom, connectionManager.AddIntercomConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.FacebookAds, connectionManager.AddFacebookAdsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Stripe, connectionManager.AddStripeConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Paddle, connectionManager.AddPaddleConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Chargebee, connectionManager.AddChargebeeConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Recurly, connectionManager.AddRecurlyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.GitLab, connectionManager.AddGitLabConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Appsflyer, connectionManager.AddAppsflyerConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Kafka, connectionManager.AddKafkaConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.RabbitMQ, connectionManager.AddRabbitMQConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.GoogleSheets, connectionManager.AddGoogleSheetsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.DuckDB, connectionManager.AddDuckDBConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.MotherDuck, connectionManager.AddMotherduckConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.ClickHouse, connectionManager.AddClickHouseConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Hubspot, connectionManager.AddHubspotConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Chess, connectionManager.AddChessConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Airtable, connectionManager.AddAirtableConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Granola, connectionManager.AddGranolaConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.S3, connectionManager.AddS3ConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Slack, connectionManager.AddSlackConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Socrata, connectionManager.AddSocrataConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Asana, connectionManager.AddAsanaConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.DynamoDB, connectionManager.AddDynamoDBConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Docebo, connectionManager.AddDoceboConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Zendesk, connectionManager.AddZendeskConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.GoogleAds, connectionManager.AddGoogleAdsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.TikTokAds, connectionManager.AddTikTokAdsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.SnapchatAds, connectionManager.AddSnapchatAdsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.GitHub, connectionManager.AddGitHubConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.AppStore, connectionManager.AddAppStoreConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.AppleAds, connectionManager.AddAppleAdsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Kalshi, connectionManager.AddKalshiConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.LinkedInAds, connectionManager.AddLinkedInAdsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.RedditAds, connectionManager.AddRedditAdsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Cloudflare, connectionManager.AddCloudflareConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.CloudflareRadar, connectionManager.AddCloudflareRadarConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Mailchimp, connectionManager.AddMailchimpConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Manifold, connectionManager.AddManifoldConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.RevenueCat, connectionManager.AddRevenueCatConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Linear, connectionManager.AddLinearConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.GCS, connectionManager.AddGCSConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Iceberg, connectionManager.AddIcebergConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Personio, connectionManager.AddPersonioConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.ApplovinMax, connectionManager.AddApplovinMaxConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Kinesis, connectionManager.AddKinesisConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Pipedrive, connectionManager.AddPipedriveConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Polymarket, connectionManager.AddPolymarketConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Clickup, connectionManager.AddClickupConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Jobtread, connectionManager.AddJobtreadConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Posthog, connectionManager.AddPosthogConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Mixpanel, connectionManager.AddMixpanelConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Amplitude, connectionManager.AddAmplitudeConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Fastspring, connectionManager.AddFastspringConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.TwoCheckout, connectionManager.AddTwoCheckoutConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Payrails, connectionManager.AddPayrailsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Pinterest, connectionManager.AddPinterestConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Trustpilot, connectionManager.AddTrustpilotConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.QuickBooks, connectionManager.AddQuickBooksConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Wise, connectionManager.AddWiseConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Wistia, connectionManager.AddWistiaConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.SharePoint, connectionManager.AddSharePointConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Zoom, connectionManager.AddZoomConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.EMRServerless, connectionManager.AddEMRServerlessConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.DataprocServerless, connectionManager.AddDataprocServerlessConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.GoogleAnalytics, connectionManager.AddGoogleAnalyticsConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.GSC, connectionManager.AddGSCConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.AppLovin, connectionManager.AddAppLovinConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Sklik, connectionManager.AddSklikConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Sumble, connectionManager.AddSumbleConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Twenty, connectionManager.AddTwentyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.AbraFlexi, connectionManager.AddAbraFlexiConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.ExchangeRatesAPI, connectionManager.AddExchangeRatesAPIConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Fakturoid, connectionManager.AddFakturoidConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Lumify, connectionManager.AddLumifyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.BambooHR, connectionManager.AddBambooHRConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.SatisMeter, connectionManager.AddSatisMeterConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Deel, connectionManager.AddDeelConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Frankfurter, connectionManager.AddFrankfurterConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Fluxx, connectionManager.AddFluxxConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Freshdesk, connectionManager.AddFreshdeskConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Okta, connectionManager.AddOktaConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.FundraiseUp, connectionManager.AddFundraiseUpConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Fireflies, connectionManager.AddFirefliesConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Trello, connectionManager.AddTrelloConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Jira, connectionManager.AddJiraConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Monday, connectionManager.AddMondayConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.PlusVibeAI, connectionManager.AddPlusVibeAIConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.BruinCloud, connectionManager.AddBruinCloudConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Primer, connectionManager.AddPrimerConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Indeed, connectionManager.AddIndeedConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Salesforce, connectionManager.AddSalesforceConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.SQLite, connectionManager.AddSQLiteConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Oracle, connectionManager.AddOracleConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.DB2, connectionManager.AddDB2ConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Phantombuster, connectionManager.AddPhantombusterConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Elasticsearch, connectionManager.AddElasticsearchConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Spanner, connectionManager.AddSpannerConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Solidgate, connectionManager.AddSolidgateConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Square, connectionManager.AddSquareConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Smartsheet, connectionManager.AddSmartsheetConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Attio, connectionManager.AddAttioConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Sftp, connectionManager.AddSftpConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.ISOCPulse, connectionManager.AddISOCPulseConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.InfluxDB, connectionManager.AddInfluxDBConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Tableau, connectionManager.AddTableauConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.QuickSight, connectionManager.AddQuickSightConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Generic, connectionManager.AddGenericConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Trino, connectionManager.AddTrinoConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.StarRocks, connectionManager.AddStarRocksConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Dremio, connectionManager.AddDremioConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Sail, connectionManager.AddSailConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Spark, func(conn *config.SparkConnection) error {
		return connectionManager.AddSparkConnectionFromConfig(ctx, conn)
	}, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Vertica, connectionManager.AddVerticaConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.CustomerIo, connectionManager.AddCustomerIoConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.CleverTap, connectionManager.AddCleverTapConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Sendgrid, connectionManager.AddSendgridConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Twilio, connectionManager.AddTwilioConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Braze, connectionManager.AddBrazeConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Espn, connectionManager.AddEspnConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.APIFootball, connectionManager.AddAPIFootballConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.FootballData, connectionManager.AddFootballDataConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.BallDontLie, connectionManager.AddBallDontLieConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Dune, connectionManager.AddDuneConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Odoo, connectionManager.AddOdooConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Privatus, connectionManager.AddPrivatusConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.PeeringDB, connectionManager.AddPeeringDBConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.BreezyHR, connectionManager.AddBreezyHRConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Brevo, connectionManager.AddBrevoConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Taskade, connectionManager.AddTaskadeConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Iggy, connectionManager.AddIggyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Concur, connectionManager.AddConcurConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Vitally, connectionManager.AddVitallyConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Gong, connectionManager.AddGongConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Outreach, connectionManager.AddOutreachConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Confluence, connectionManager.AddConfluenceConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.SageIntacct, connectionManager.AddSageIntacctConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.Avalara, connectionManager.AddAvalaraConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.ElevenX, connectionManager.AddElevenXConnectionFromConfig, &wg, &errList, &mu)
	processConnections(cm.SelectedEnvironment.Connections.PitchAPI, connectionManager.AddPitchAPIConnectionFromConfig, &wg, &errList, &mu)
	wg.Wait()
	return connectionManager, errList
}
