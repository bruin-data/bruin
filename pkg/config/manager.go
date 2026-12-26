package config

import (
	"encoding/json"
	"errors"
	"fmt"
	fs2 "io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"

	"github.com/bruin-data/bruin/pkg/git"
	path2 "github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/scheduler"
	"github.com/go-viper/mapstructure/v2"
	"github.com/invopop/jsonschema"
	errors2 "github.com/pkg/errors"
	"github.com/spf13/afero"
	"gopkg.in/yaml.v3"
)

type Connections struct {
	AwsConnection       []AwsConnection                 `yaml:"aws,omitempty" json:"aws,omitempty" mapstructure:"aws"`
	AthenaConnection    []AthenaConnection              `yaml:"athena,omitempty" json:"athena,omitempty" mapstructure:"athena"`
	GoogleCloudPlatform []GoogleCloudPlatformConnection `yaml:"google_cloud_platform,omitempty" json:"google_cloud_platform,omitempty" mapstructure:"google_cloud_platform"`
	Snowflake           []SnowflakeConnection           `yaml:"snowflake,omitempty" json:"snowflake,omitempty" mapstructure:"snowflake"`
	Postgres            []PostgresConnection            `yaml:"postgres,omitempty" json:"postgres,omitempty" mapstructure:"postgres"`
	RedShift            []RedshiftConnection            `yaml:"redshift,omitempty" json:"redshift,omitempty" mapstructure:"redshift"`
	MsSQL               []MsSQLConnection               `yaml:"mssql,omitempty" json:"mssql,omitempty" mapstructure:"mssql"`
	Databricks          []DatabricksConnection          `yaml:"databricks,omitempty" json:"databricks,omitempty" mapstructure:"databricks"`
	ADLS                []ADLSConnection                `yaml:"adls,omitempty" json:"adls,omitempty" mapstructure:"adls"`
	AzureBlob           []AzureBlobConnection           `yaml:"azure_blob,omitempty" json:"azure_blob,omitempty" mapstructure:"azure_blob"`
	Synapse             []SynapseConnection             `yaml:"synapse,omitempty" json:"synapse,omitempty" mapstructure:"synapse"`
	Fabric              []FabricConnection              `yaml:"fabric,omitempty" json:"fabric,omitempty" mapstructure:"fabric"`
	OneLake             []OneLakeConnection             `yaml:"onelake,omitempty" json:"onelake,omitempty" mapstructure:"onelake"`
	Mongo               []MongoConnection               `yaml:"mongo,omitempty" json:"mongo,omitempty" mapstructure:"mongo"`
	Cassandra           []CassandraConnection           `yaml:"cassandra,omitempty" json:"cassandra,omitempty" mapstructure:"cassandra"`
	Couchbase           []CouchbaseConnection           `yaml:"couchbase,omitempty" json:"couchbase,omitempty" mapstructure:"couchbase"`
	CouchDB             []CouchDBConnection             `yaml:"couchdb,omitempty" json:"couchdb,omitempty" mapstructure:"couchdb"`
	CrateDB             []CrateDBConnection             `yaml:"cratedb,omitempty" json:"cratedb,omitempty" mapstructure:"cratedb"`
	CSV                 []CSVConnection                 `yaml:"csv,omitempty" json:"csv,omitempty" mapstructure:"csv"`
	Cursor              []CursorConnection              `yaml:"cursor,omitempty" json:"cursor,omitempty" mapstructure:"cursor"`
	MongoAtlas          []MongoAtlasConnection          `yaml:"mongo_atlas,omitempty" json:"mongo_atlas,omitempty" mapstructure:"mongo_atlas"`
	MySQL               []MySQLConnection               `yaml:"mysql,omitempty" json:"mysql,omitempty" mapstructure:"mysql"`
	Doris               []DorisConnection               `yaml:"doris,omitempty" json:"doris,omitempty" mapstructure:"doris"`
	Vitess              []VitessConnection              `yaml:"vitess,omitempty" json:"vitess,omitempty" mapstructure:"vitess"`
	Planetscale         []PlanetScaleConnection         `yaml:"planetscale_mysql,omitempty" json:"planetscale_mysql,omitempty" mapstructure:"planetscale_mysql"`
	Notion              []NotionConnection              `yaml:"notion,omitempty" json:"notion,omitempty" mapstructure:"notion"`
	Allium              []AlliumConnection              `yaml:"allium,omitempty" json:"allium,omitempty" mapstructure:"allium"`
	HANA                []HANAConnection                `yaml:"hana,omitempty" json:"hana,omitempty" mapstructure:"hana"`
	Hostaway            []HostawayConnection            `yaml:"hostaway,omitempty" json:"hostaway,omitempty" mapstructure:"hostaway"`
	HTTP                []HTTPConnection                `yaml:"http,omitempty" json:"http,omitempty" mapstructure:"http"`
	Shopify             []ShopifyConnection             `yaml:"shopify,omitempty" json:"shopify,omitempty" mapstructure:"shopify"`
	Gorgias             []GorgiasConnection             `yaml:"gorgias,omitempty" json:"gorgias,omitempty" mapstructure:"gorgias"`
	G2                  []G2Connection                  `yaml:"g2,omitempty" json:"g2,omitempty" mapstructure:"g2"`
	Klaviyo             []KlaviyoConnection             `yaml:"klaviyo,omitempty" json:"klaviyo,omitempty" mapstructure:"klaviyo"`
	Adjust              []AdjustConnection              `yaml:"adjust,omitempty" json:"adjust,omitempty" mapstructure:"adjust"`
	Adapty              []AdaptyConnection              `yaml:"adapty,omitempty" json:"adapty,omitempty" mapstructure:"adapty"`
	Anthropic           []AnthropicConnection           `yaml:"anthropic,omitempty" json:"anthropic,omitempty" mapstructure:"anthropic"`
	OpenAI              []APIKeyConnection              `yaml:"openai,omitempty" json:"openai,omitempty" mapstructure:"openai"`
	OpenCode            []APIKeyConnection              `yaml:"opencode,omitempty" json:"opencode,omitempty" mapstructure:"opencode"`
	OpenRouter          []APIKeyConnection              `yaml:"openrouter,omitempty" json:"openrouter,omitempty" mapstructure:"openrouter"`
	Google              []APIKeyConnection              `yaml:"google,omitempty" json:"google,omitempty" mapstructure:"google"`
	Typesafe            []APIKeyConnection              `yaml:"typesafe,omitempty" json:"typesafe,omitempty" mapstructure:"typesafe"`
	Generic             []GenericConnection             `yaml:"generic,omitempty" json:"generic,omitempty" mapstructure:"generic"`
	FacebookAds         []FacebookAdsConnection         `yaml:"facebookads,omitempty" json:"facebookads,omitempty" mapstructure:"facebookads"`
	Stripe              []StripeConnection              `yaml:"stripe,omitempty" json:"stripe,omitempty" mapstructure:"stripe"`
	Paddle              []PaddleConnection              `yaml:"paddle,omitempty" json:"paddle,omitempty" mapstructure:"paddle"`
	Chargebee           []ChargebeeConnection           `yaml:"chargebee,omitempty" json:"chargebee,omitempty" mapstructure:"chargebee"`
	Recurly             []RecurlyConnection             `yaml:"recurly,omitempty" json:"recurly,omitempty" mapstructure:"recurly"`
	GitLab              []GitLabConnection              `yaml:"gitlab,omitempty" json:"gitlab,omitempty" mapstructure:"gitlab"`
	Appsflyer           []AppsflyerConnection           `yaml:"appsflyer,omitempty" json:"appsflyer,omitempty" mapstructure:"appsflyer"`
	Kafka               []KafkaConnection               `yaml:"kafka,omitempty" json:"kafka,omitempty" mapstructure:"kafka"`
	RabbitMQ            []RabbitMQConnection            `yaml:"rabbitmq,omitempty" json:"rabbitmq,omitempty" mapstructure:"rabbitmq"`
	DuckDB              []DuckDBConnection              `yaml:"duckdb,omitempty" json:"duckdb,omitempty" mapstructure:"duckdb"`
	MotherDuck          []MotherduckConnection          `yaml:"motherduck,omitempty" json:"motherduck,omitempty" mapstructure:"motherduck"`
	ClickHouse          []ClickHouseConnection          `yaml:"clickhouse,omitempty" json:"clickhouse,omitempty" mapstructure:"clickhouse"`
	Hubspot             []HubspotConnection             `yaml:"hubspot,omitempty" json:"hubspot,omitempty" mapstructure:"hubspot"`
	Intercom            []IntercomConnection            `yaml:"intercom,omitempty" json:"intercom,omitempty" mapstructure:"intercom"`
	GitHub              []GitHubConnection              `yaml:"github,omitempty" json:"github,omitempty" mapstructure:"github"`
	GoogleSheets        []GoogleSheetsConnection        `yaml:"google_sheets,omitempty" json:"google_sheets,omitempty" mapstructure:"google_sheets"`
	Chess               []ChessConnection               `yaml:"chess,omitempty" json:"chess,omitempty" mapstructure:"chess"`
	Airtable            []AirtableConnection            `yaml:"airtable,omitempty" json:"airtable,omitempty" mapstructure:"airtable"`
	Granola             []GranolaConnection             `yaml:"granola,omitempty" json:"granola,omitempty" mapstructure:"granola"`
	Zendesk             []ZendeskConnection             `yaml:"zendesk,omitempty" json:"zendesk,omitempty" mapstructure:"zendesk"`
	Kalshi              []KalshiConnection              `yaml:"kalshi,omitempty" json:"kalshi,omitempty" mapstructure:"kalshi"`
	TikTokAds           []TikTokAdsConnection           `yaml:"tiktokads,omitempty" json:"tiktokads,omitempty" mapstructure:"tiktokads"`
	SnapchatAds         []SnapchatAdsConnection         `yaml:"snapchatads,omitempty" json:"snapchatads,omitempty" mapstructure:"snapchatads"`
	S3                  []S3Connection                  `yaml:"s3,omitempty" json:"s3,omitempty" mapstructure:"s3"`
	Slack               []SlackConnection               `yaml:"slack,omitempty" json:"slack,omitempty" mapstructure:"slack"`
	Socrata             []SocrataConnection             `yaml:"socrata,omitempty" json:"socrata,omitempty" mapstructure:"socrata"`
	Asana               []AsanaConnection               `yaml:"asana,omitempty" json:"asana,omitempty" mapstructure:"asana"`
	DynamoDB            []DynamoDBConnection            `yaml:"dynamodb,omitempty" json:"dynamodb,omitempty" mapstructure:"dynamodb"`
	Docebo              []DoceboConnection              `yaml:"docebo,omitempty" json:"docebo,omitempty" mapstructure:"docebo"`
	GoogleAds           []GoogleAdsConnection           `yaml:"googleads,omitempty" json:"googleads,omitempty" mapstructure:"googleads"`
	AppStore            []AppStoreConnection            `yaml:"appstore,omitempty" json:"appstore,omitempty" mapstructure:"appstore"`
	AppleAds            []AppleAdsConnection            `yaml:"appleads,omitempty" json:"appleads,omitempty" mapstructure:"appleads"`
	LinkedInAds         []LinkedInAdsConnection         `yaml:"linkedinads,omitempty" json:"linkedinads,omitempty" mapstructure:"linkedinads"`
	RedditAds           []RedditAdsConnection           `yaml:"reddit_ads,omitempty" json:"reddit_ads,omitempty" mapstructure:"reddit_ads"`
	Cloudflare          []CloudflareConnection          `yaml:"cloudflare,omitempty" json:"cloudflare,omitempty" mapstructure:"cloudflare"`
	CloudflareRadar     []CloudflareRadarConnection     `yaml:"cloudflare_radar,omitempty" json:"cloudflare_radar,omitempty" mapstructure:"cloudflare_radar"`
	Mailchimp           []MailchimpConnection           `yaml:"mailchimp,omitempty" json:"mailchimp,omitempty" mapstructure:"mailchimp"`
	Manifold            []ManifoldConnection            `yaml:"manifold,omitempty" json:"manifold,omitempty" mapstructure:"manifold"`
	RevenueCat          []RevenueCatConnection          `yaml:"revenuecat,omitempty" json:"revenuecat,omitempty" mapstructure:"revenuecat"`
	Linear              []LinearConnection              `yaml:"linear,omitempty" json:"linear,omitempty" mapstructure:"linear"`
	GCS                 []GCSConnection                 `yaml:"gcs,omitempty" json:"gcs,omitempty" mapstructure:"gcs"`
	Iceberg             []IcebergConnection             `yaml:"iceberg,omitempty" json:"iceberg,omitempty" mapstructure:"iceberg"`
	SharePoint          []SharePointConnection          `yaml:"sharepoint,omitempty" json:"sharepoint,omitempty" mapstructure:"sharepoint"`
	ApplovinMax         []ApplovinMaxConnection         `yaml:"applovinmax,omitempty" json:"applovinmax,omitempty" mapstructure:"applovinmax"`
	Personio            []PersonioConnection            `yaml:"personio,omitempty" json:"personio,omitempty" mapstructure:"personio"`
	Kinesis             []KinesisConnection             `yaml:"kinesis,omitempty" json:"kinesis,omitempty" mapstructure:"kinesis"`
	Pipedrive           []PipedriveConnection           `yaml:"pipedrive,omitempty" json:"pipedrive,omitempty" mapstructure:"pipedrive"`
	Polymarket          []PolymarketConnection          `yaml:"polymarket,omitempty" json:"polymarket,omitempty" mapstructure:"polymarket"`
	Mixpanel            []MixpanelConnection            `yaml:"mixpanel,omitempty" json:"mixpanel,omitempty" mapstructure:"mixpanel"`
	Amplitude           []AmplitudeConnection           `yaml:"amplitude,omitempty" json:"amplitude,omitempty" mapstructure:"amplitude"`
	Fastspring          []FastspringConnection          `yaml:"fastspring,omitempty" json:"fastspring,omitempty" mapstructure:"fastspring"`
	TwoCheckout         []TwoCheckoutConnection         `yaml:"twocheckout,omitempty" json:"twocheckout,omitempty" mapstructure:"twocheckout"`
	Payrails            []PayrailsConnection            `yaml:"payrails,omitempty" json:"payrails,omitempty" mapstructure:"payrails"`
	Clickup             []ClickupConnection             `yaml:"clickup,omitempty" json:"clickup,omitempty" mapstructure:"clickup"`
	Jobtread            []JobtreadConnection            `yaml:"jobtread,omitempty" json:"jobtread,omitempty" mapstructure:"jobtread"`
	Posthog             []PosthogConnection             `yaml:"posthog,omitempty" json:"posthog,omitempty" mapstructure:"posthog"`
	Pinterest           []PinterestConnection           `yaml:"pinterest,omitempty" json:"pinterest,omitempty" mapstructure:"pinterest"`
	Trustpilot          []TrustpilotConnection          `yaml:"trustpilot,omitempty" json:"trustpilot,omitempty" mapstructure:"trustpilot"`
	QuickBooks          []QuickBooksConnection          `yaml:"quickbooks,omitempty" json:"quickbooks,omitempty" mapstructure:"quickbooks"`
	Wise                []WiseConnection                `yaml:"wise,omitempty" json:"wise,omitempty" mapstructure:"wise"`
	Wistia              []WistiaConnection              `yaml:"wistia,omitempty" json:"wistia,omitempty" mapstructure:"wistia"`
	Zoom                []ZoomConnection                `yaml:"zoom,omitempty" json:"zoom,omitempty" mapstructure:"zoom"`
	EMRServerless       []EMRServerlessConnection       `yaml:"emr_serverless,omitempty" json:"emr_serverless,omitempty" mapstructure:"emr_serverless"`
	DataprocServerless  []DataprocServerlessConnection  `yaml:"dataproc_serverless,omitempty" json:"dataproc_serverless,omitempty" mapstructure:"dataproc_serverless"`
	GoogleAnalytics     []GoogleAnalyticsConnection     `yaml:"googleanalytics,omitempty" json:"googleanalytics,omitempty" mapstructure:"googleanalytics"`
	GSC                 []GSCConnection                 `yaml:"gsc,omitempty" json:"gsc,omitempty" mapstructure:"gsc"`
	AppLovin            []AppLovinConnection            `yaml:"applovin,omitempty" json:"applovin,omitempty" mapstructure:"applovin"`
	Sklik               []SklikConnection               `yaml:"sklik,omitempty" json:"sklik,omitempty" mapstructure:"sklik"`
	Sumble              []SumbleConnection              `yaml:"sumble,omitempty" json:"sumble,omitempty" mapstructure:"sumble"`
	Twenty              []TwentyConnection              `yaml:"twenty,omitempty" json:"twenty,omitempty" mapstructure:"twenty"`
	AbraFlexi           []AbraFlexiConnection           `yaml:"abraflexi,omitempty" json:"abraflexi,omitempty" mapstructure:"abraflexi"`
	ExchangeRatesAPI    []ExchangeRatesAPIConnection    `yaml:"exchangeratesapi,omitempty" json:"exchangeratesapi,omitempty" mapstructure:"exchangeratesapi"`
	Fakturoid           []FakturoidConnection           `yaml:"fakturoid,omitempty" json:"fakturoid,omitempty" mapstructure:"fakturoid"`
	Lumify              []LumifyConnection              `yaml:"lumify,omitempty" json:"lumify,omitempty" mapstructure:"lumify"`
	BambooHR            []BambooHRConnection            `yaml:"bamboohr,omitempty" json:"bamboohr,omitempty" mapstructure:"bamboohr"`
	SatisMeter          []SatisMeterConnection          `yaml:"satismeter,omitempty" json:"satismeter,omitempty" mapstructure:"satismeter"`
	Deel                []DeelConnection                `yaml:"deel,omitempty" json:"deel,omitempty" mapstructure:"deel"`
	Frankfurter         []FrankfurterConnection         `yaml:"frankfurter,omitempty" json:"frankfurter,omitempty" mapstructure:"frankfurter"`
	Salesforce          []SalesforceConnection          `yaml:"salesforce,omitempty" json:"salesforce,omitempty" mapstructure:"salesforce"`
	SQLite              []SQLiteConnection              `yaml:"sqlite,omitempty" json:"sqlite,omitempty" mapstructure:"sqlite"`
	DB2                 []DB2Connection                 `yaml:"db2,omitempty" json:"db2,omitempty" mapstructure:"db2"`
	Oracle              []OracleConnection              `yaml:"oracle,omitempty" json:"oracle,omitempty" mapstructure:"oracle"`
	Phantombuster       []PhantombusterConnection       `yaml:"phantombuster,omitempty" json:"phantombuster,omitempty" mapstructure:"phantombuster"`
	Elasticsearch       []ElasticsearchConnection       `yaml:"elasticsearch,omitempty" json:"elasticsearch,omitempty" mapstructure:"elasticsearch"`
	Solidgate           []SolidgateConnection           `yaml:"solidgate,omitempty" json:"solidgate,omitempty" mapstructure:"solidgate"`
	Square              []SquareConnection              `yaml:"square,omitempty" json:"square,omitempty" mapstructure:"square"`
	Spanner             []SpannerConnection             `yaml:"spanner,omitempty" json:"spanner,omitempty" mapstructure:"spanner"`
	Smartsheet          []SmartsheetConnection          `yaml:"smartsheet,omitempty" json:"smartsheet,omitempty" mapstructure:"smartsheet"`
	Attio               []AttioConnection               `yaml:"attio,omitempty" json:"attio,omitempty" mapstructure:"attio"`
	Sftp                []SFTPConnection                `yaml:"sftp,omitempty" json:"sftp,omitempty" mapstructure:"sftp"`
	ISOCPulse           []ISOCPulseConnection           `yaml:"isoc_pulse,omitempty" json:"isoc_pulse,omitempty" mapstructure:"isoc_pulse"`
	InfluxDB            []InfluxDBConnection            `yaml:"influxdb,omitempty" json:"influxdb,omitempty" mapstructure:"influxdb"`
	Tableau             []TableauConnection             `yaml:"tableau,omitempty" json:"tableau,omitempty" mapstructure:"tableau"`
	QuickSight          []QuickSightConnection          `yaml:"quicksight,omitempty" json:"quicksight,omitempty" mapstructure:"quicksight"`
	Trino               []TrinoConnection               `yaml:"trino,omitempty" json:"trino,omitempty" mapstructure:"trino"`
	StarRocks           []StarRocksConnection           `yaml:"starrocks,omitempty" json:"starrocks,omitempty" mapstructure:"starrocks"`
	Dremio              []DremioConnection              `yaml:"dremio,omitempty" json:"dremio,omitempty" mapstructure:"dremio"`
	Sail                []SailConnection                `yaml:"sail,omitempty" json:"sail,omitempty" mapstructure:"sail"`
	Spark               []SparkConnection               `yaml:"spark,omitempty" json:"spark,omitempty" mapstructure:"spark"`
	Fluxx               []FluxxConnection               `yaml:"fluxx,omitempty" json:"fluxx,omitempty" mapstructure:"fluxx"`
	Freshdesk           []FreshdeskConnection           `yaml:"freshdesk,omitempty" json:"freshdesk,omitempty" mapstructure:"freshdesk"`
	Okta                []OktaConnection                `yaml:"okta,omitempty" json:"okta,omitempty" mapstructure:"okta"`
	FundraiseUp         []FundraiseUpConnection         `yaml:"fundraiseup,omitempty" json:"fundraiseup,omitempty" mapstructure:"fundraiseup"`
	Fireflies           []FirefliesConnection           `yaml:"fireflies,omitempty" json:"fireflies,omitempty" mapstructure:"fireflies"`
	Trello              []TrelloConnection              `yaml:"trello,omitempty" json:"trello,omitempty" mapstructure:"trello"`
	Jira                []JiraConnection                `yaml:"jira,omitempty" json:"jira,omitempty" mapstructure:"jira"`
	Monday              []MondayConnection              `yaml:"monday,omitempty" json:"monday,omitempty" mapstructure:"monday"`
	PlusVibeAI          []PlusVibeAIConnection          `yaml:"plusvibeai,omitempty" json:"plusvibeai,omitempty" mapstructure:"plusvibeai"`
	BruinCloud          []BruinCloudConnection          `yaml:"bruin,omitempty" json:"bruin,omitempty" mapstructure:"bruin"`
	Primer              []PrimerConnection              `yaml:"primer,omitempty" json:"primer,omitempty" mapstructure:"primer"`
	Indeed              []IndeedConnection              `yaml:"indeed,omitempty" json:"indeed,omitempty" mapstructure:"indeed"`
	CustomerIo          []CustomerIoConnection          `yaml:"customerio,omitempty" json:"customerio,omitempty" mapstructure:"customerio"`
	CleverTap           []CleverTapConnection           `yaml:"clevertap,omitempty" json:"clevertap,omitempty" mapstructure:"clevertap"`
	Sendgrid            []SendgridConnection            `yaml:"sendgrid,omitempty" json:"sendgrid,omitempty" mapstructure:"sendgrid"`
	Twilio              []TwilioConnection              `yaml:"twilio,omitempty" json:"twilio,omitempty" mapstructure:"twilio"`
	Braze               []BrazeConnection               `yaml:"braze,omitempty" json:"braze,omitempty" mapstructure:"braze"`
	Espn                []EspnConnection                `yaml:"espn,omitempty" json:"espn,omitempty" mapstructure:"espn"`
	APIFootball         []APIFootballConnection         `yaml:"apifootball,omitempty" json:"apifootball,omitempty" mapstructure:"apifootball"`
	FootballData        []FootballDataConnection        `yaml:"footballdata,omitempty" json:"footballdata,omitempty" mapstructure:"footballdata"`
	BallDontLie         []BallDontLieConnection         `yaml:"balldontlie,omitempty" json:"balldontlie,omitempty" mapstructure:"balldontlie"`
	Vertica             []VerticaConnection             `yaml:"vertica,omitempty" json:"vertica,omitempty" mapstructure:"vertica"`
	SurveyMonkey        []SurveyMonkeyConnection        `yaml:"surveymonkey,omitempty" json:"surveymonkey,omitempty" mapstructure:"surveymonkey"`
	Typeform            []TypeformConnection            `yaml:"typeform,omitempty" json:"typeform,omitempty" mapstructure:"typeform"`
	Dune                []DuneConnection                `yaml:"dune,omitempty" json:"dune,omitempty" mapstructure:"dune"`
	Odoo                []OdooConnection                `yaml:"odoo,omitempty" json:"odoo,omitempty" mapstructure:"odoo"`
	Privatus            []PrivatusConnection            `yaml:"privatus,omitempty" json:"privatus,omitempty" mapstructure:"privatus"`
	PeeringDB           []PeeringDBConnection           `yaml:"peeringdb,omitempty" json:"peeringdb,omitempty" mapstructure:"peeringdb"`
	BreezyHR            []BreezyHRConnection            `yaml:"breezyhr,omitempty" json:"breezyhr,omitempty" mapstructure:"breezyhr"`
	Brevo               []BrevoConnection               `yaml:"brevo,omitempty" json:"brevo,omitempty" mapstructure:"brevo"`
	Taskade             []TaskadeConnection             `yaml:"taskade,omitempty" json:"taskade,omitempty" mapstructure:"taskade"`
	Iggy                []IggyConnection                `yaml:"iggy,omitempty" json:"iggy,omitempty" mapstructure:"iggy"`
	Concur              []ConcurConnection              `yaml:"concur,omitempty" json:"concur,omitempty" mapstructure:"concur"`
	Vitally             []VitallyConnection             `yaml:"vitally,omitempty" json:"vitally,omitempty" mapstructure:"vitally"`
	Gong                []GongConnection                `yaml:"gong,omitempty" json:"gong,omitempty" mapstructure:"gong"`
	Outreach            []OutreachConnection            `yaml:"outreach,omitempty" json:"outreach,omitempty" mapstructure:"outreach"`
	Confluence          []ConfluenceConnection          `yaml:"confluence,omitempty" json:"confluence,omitempty" mapstructure:"confluence"`
	SageIntacct         []SageIntacctConnection         `yaml:"sageintacct,omitempty" json:"sageintacct,omitempty" mapstructure:"sageintacct"`
	Avalara             []AvalaraConnection             `yaml:"avalara,omitempty" json:"avalara,omitempty" mapstructure:"avalara"`
	ElevenX             []ElevenXConnection             `yaml:"11x,omitempty" json:"11x,omitempty" mapstructure:"11x"`
	PitchAPI            []PitchAPIConnection            `yaml:"pitchapi,omitempty" json:"pitchapi,omitempty" mapstructure:"pitchapi"`
	byKey               map[string]any
	typeNameMap         map[string]string
}

type ConnectionGetter interface {
	GetConnection(name string) any
}

type ConnectionDetailsGetter interface {
	GetConnectionDetails(name string) any
	GetConnectionType(name string) string
}

type ConnectionAndDetailsGetter interface {
	ConnectionGetter
	ConnectionDetailsGetter
}

// ConnectionResolver is an optional counterpart to ConnectionGetter for
// implementations that can explain why a lookup failed. GetConnection returns a
// bare nil, which cannot distinguish "no such connection" from "the secrets
// backend rejected our credentials".
//
// A nil connection with a nil error means the connection does not exist.
type ConnectionResolver interface {
	ResolveConnection(name string) (any, error)
}

// ConnectionLister is implemented by secrets backends that can enumerate the connection names they hold.
type ConnectionLister interface {
	ListConnections() ([]string, error)
}

// ConnectionsConfigGetter is implemented by secrets backends that can return their full set of connections.
type ConnectionsConfigGetter interface {
	GetConnectionsConfig() (*Connections, error)
}

func (c *Connections) ConnectionsSummaryList() map[string]string {
	if c.typeNameMap == nil {
		c.buildConnectionKeyMap()
	}

	return c.typeNameMap
}

func GetConnectionsSchema() (string, error) {
	schema := jsonschema.Reflect(&Connections{})
	jsonStringSchema, err := json.Marshal(schema)
	if err != nil {
		return "", err
	}

	return string(jsonStringSchema), nil
}

// linkableDefinitions are the schema definitions of the connection types that can use bruin_external_vault: all but
// the ones checkExternalVaultLink refuses.
func linkableDefinitions() map[string]bool {
	names := map[string]bool{}
	connections := reflect.TypeOf(Connections{})
	for i := range connections.NumField() {
		field := connections.Field(i)
		if field.Type.Kind() != reflect.Slice {
			continue
		}
		connType, _ := yamlTagName(field)
		if checkExternalVaultLink(connType, "op://vault/item") == nil {
			names[dereferenceType(field.Type.Elem()).Name()] = true
		}
	}
	return names
}

// requireSettingsUnlessLinked relaxes a connection definition's settings checks for a connection that uses
// bruin_external_vault, whose settings can come from the vault item: only its name stays required, and the other
// required settings and the "one of these" rules apply only without a link.
func requireSettingsUnlessLinked(def *jsonschema.Schema) *jsonschema.Schema {
	if def == nil || def.Properties == nil {
		return def
	}
	if _, linkable := def.Properties.Get(externalVaultKey); !linkable {
		return def
	}
	always := []string{}
	unlinked := []string{}
	for _, key := range def.Required {
		if key == "name" {
			always = append(always, key)
		} else {
			unlinked = append(unlinked, key)
		}
	}
	if len(unlinked) == 0 && len(def.AnyOf) == 0 && len(def.OneOf) == 0 {
		return def
	}
	relaxed := *def
	relaxed.Required = always
	relaxed.AnyOf, relaxed.OneOf = nil, nil
	// An empty link is no link, so it keeps the settings checks.
	linkSet := jsonschema.NewProperties()
	linkSet.Set(externalVaultKey, &jsonschema.Schema{Type: "string", MinLength: ptr(uint64(1))})
	relaxed.If = &jsonschema.Schema{Required: []string{externalVaultKey}, Properties: linkSet}
	relaxed.Else = &jsonschema.Schema{Required: unlinked, AnyOf: def.AnyOf, OneOf: def.OneOf}
	return &relaxed
}

func ptr[T any](v T) *T {
	return &v
}

// GetConfigSchema returns the JSON schema of a .bruin.yml file.
func GetConfigSchema() (string, error) {
	schema := (&jsonschema.Reflector{FieldNameTag: "yaml"}).Reflect(&Config{})
	// Connection definitions come from the json-tag reflection so they keep the same
	// required fields as GetConnectionsSchema; most yaml tags are omitempty.
	for name, def := range jsonschema.Reflect(&Connections{}).Definitions {
		if linkableDefinitions()[name] {
			def = requireSettingsUnlessLinked(def)
		}
		schema.Definitions[name] = def
	}
	// default_environment falls back to "default" when omitted.
	schema.Definitions["Config"].Required = []string{"environments"}

	jsonStringSchema, err := json.Marshal(schema)
	if err != nil {
		return "", err
	}

	return string(jsonStringSchema), nil
}

func (c *Connections) Exists(name string) bool {
	if c.byKey == nil {
		c.buildConnectionKeyMap()
	}

	_, ok := c.typeNameMap[name]
	return ok
}

// GetConnection returns the connection object registered under the given name,
// or nil if it does not exist. The returned value is a pointer to the typed
// connection struct (e.g. *PostgresConnection).
func (c *Connections) GetConnection(name string) any {
	if c.byKey == nil {
		c.buildConnectionKeyMap()
	}

	return c.byKey[name]
}

func (c *Connections) buildConnectionKeyMap() {
	c.byKey = make(map[string]any)
	c.typeNameMap = make(map[string]string)

	connections := reflect.ValueOf(c).Elem()
	connectionsType := connections.Type()
	for i := range connectionsType.NumField() {
		field := connections.Field(i)
		if field.Type().Kind() != reflect.Slice {
			continue
		}

		yamlTag := connectionsType.Field(i).Tag.Get("yaml")
		if len(yamlTag) == 0 {
			// this is meant to be caught by our tests
			// this shouldn't happen during runtime.
			msg := fmt.Sprintf(
				"Expected field %s.%s to have a non-empty `yaml` tag",
				connectionsType.Name(),
				connectionsType.Field(i).Name,
			)
			panic(msg)
		}
		sep := strings.Index(yamlTag, ",")
		if sep > 0 {
			yamlTag = yamlTag[:sep]
		}

		for i := range field.Len() {
			fieldItem := field.Index(i)
			connection := fieldItem.Interface().(Named)
			c.byKey[connection.GetName()] = fieldItem.Addr().Interface()
			c.typeNameMap[connection.GetName()] = yamlTag
		}
	}
}

type Environment struct {
	Connections  *Connections       `yaml:"connections" json:"connections" mapstructure:"connections"`
	SchemaPrefix string             `yaml:"schema_prefix,omitempty" json:"schema_prefix" mapstructure:"schema_prefix"`
	TablePrefix  string             `yaml:"table_prefix,omitempty" json:"table_prefix,omitempty" mapstructure:"table_prefix"`
	Config       *EnvironmentConfig `yaml:"config,omitempty" json:"config,omitempty" mapstructure:"config"`
}

// NamePrefix returns the schema and table prefixes of the environment, which
// may be nil.
func (e *Environment) NamePrefix() pipeline.NamePrefix {
	if e == nil {
		return pipeline.NamePrefix{}
	}
	return pipeline.NamePrefix{Schema: e.SchemaPrefix, Table: e.TablePrefix}
}

type EnvironmentConfig struct {
	RefreshRestricted bool `yaml:"full_refresh_restricted,omitempty" json:"full_refresh_restricted,omitempty" mapstructure:"full_refresh_restricted"`
}

type EnvContextKey string

const (
	EnvironmentContextKey     EnvContextKey = "environment"
	SecretsBackendContextKey  EnvContextKey = "secrets_backend"
	EnvironmentNameContextKey EnvContextKey = "environment_name"
	ConfigFilePathContextKey  EnvContextKey = "config_file_path"
	// ConnectionLookupErrorsContextKey holds a ConnectionLookupErrors, so a connection reported
	// missing can say that its secrets backend couldn't be read instead.
	ConnectionLookupErrorsContextKey EnvContextKey = "connection_lookup_errors"
)

type Config struct {
	fs   afero.Fs
	path string

	vaultFetcher secretItemFetcher
	previewCache *previewCache

	// rawYAML is the config file as written and loadedYAML the config as loaded from it, so saving rewrites
	// only what changed.
	rawYAML        []byte
	loadedYAML     []byte
	fromEnvContent bool
	edits          configEdits

	DefaultEnvironmentName  string                 `yaml:"default_environment" json:"default_environment_name" mapstructure:"default_environment_name"`
	SelectedEnvironmentName string                 `yaml:"-" json:"selected_environment_name" mapstructure:"selected_environment_name"`
	SelectedEnvironment     *Environment           `yaml:"-" json:"selected_environment" mapstructure:"selected_environment"`
	Environments            map[string]Environment `yaml:"environments" json:"environments" mapstructure:"environments"`
	Cloud                   *CloudConfig           `yaml:"cloud,omitempty" json:"cloud,omitempty" mapstructure:"cloud"`
}

// CloudConfig holds client-side Bruin Cloud settings. It lives at the top level
// of the config, alongside the stored token, rather than inside any single
// environment, so it applies to every cloud command run against this config.
type CloudConfig struct {
	// DefaultTeam is the team company_prefix the CLI sends as the X-Bruin-Team
	// header when a cloud command omits --team. Empty means no default is set.
	DefaultTeam string `yaml:"default_team,omitempty" json:"default_team,omitempty" mapstructure:"default_team"`
}

// GetDefaultTeam returns the configured default team company_prefix, or an empty
// string when none is set. Writes go through UpsertDefaultTeam, which edits the
// config file in place instead of persisting a decoded Config.
func (c *Config) GetDefaultTeam() string {
	if c.Cloud == nil {
		return ""
	}
	return c.Cloud.DefaultTeam
}

var configEnvVarRegex = regexp.MustCompile(`\${([^}]+)}`)

func (c *Config) Path() string {
	return c.path
}

func (c *Config) CanRunTaskInstances(p *pipeline.Pipeline, tasks []scheduler.TaskInstance) error {
	for _, task := range tasks {
		asset := task.GetAsset()
		connNames, err := scheduler.ResolveConnectionNamesForTask(p, task)
		if err != nil {
			return errors2.Wrap(err, "Could not find connection name for asset "+asset.Name)
		}

		for _, connName := range connNames {
			if !c.SelectedEnvironment.Connections.Exists(connName) {
				return &MissingConnectionError{
					Name:            connName,
					ConfigFilePath:  c.path,
					EnvironmentName: c.SelectedEnvironmentName,
				}
			}
		}
	}

	return nil
}

func (c *Config) GetEnvironmentNames() []string {
	envs := make([]string, len(c.Environments))
	i := 0
	for name := range c.Environments {
		envs[i] = name
		i++
	}

	return envs
}

func (c *Config) Persist() error {
	return c.PersistToFs(c.fs)
}

func (c *Config) PersistToFs(fs afero.Fs) error {
	out, err := c.ToYAML()
	if err != nil {
		return err
	}
	if err := path2.WriteSecretFile(fs, c.path, out); err != nil {
		return errors2.Wrapf(err, "failed to write YAML file to %s", c.path)
	}
	return nil
}

// ToYAML renders the config file as saving writes it: entries that didn't change keep the file's own text.
func (c *Config) ToYAML() ([]byte, error) {
	if c.fromEnvContent {
		return nil, errConfigFromEnvironment
	}
	current, err := yaml.Marshal(c)
	if err != nil {
		return nil, errors2.Wrapf(err, "failed to marshal object to yaml")
	}
	if c.rawYAML == nil {
		return current, nil
	}
	return keepUnchangedYAML(c.rawYAML, c.loadedYAML, current, c.edits)
}

func (c *Config) rememberFile(raw []byte) {
	loaded, err := yaml.Marshal(c)
	if err != nil {
		return
	}
	c.rawYAML, c.loadedYAML = raw, loaded
}

func (c *Config) SelectEnvironment(name string) error {
	e, ok := c.Environments[name]
	if !ok {
		return fmt.Errorf("environment '%s' not found in the configuration file", name)
	}

	c.SelectedEnvironment = &e
	c.SelectedEnvironmentName = name
	c.SelectedEnvironment.Connections.buildConnectionKeyMap()
	if c.SelectedEnvironment.SchemaPrefix != "" && !strings.HasSuffix(c.SelectedEnvironment.SchemaPrefix, "_") {
		c.SelectedEnvironment.SchemaPrefix += "_"
	}
	if c.SelectedEnvironment.TablePrefix != "" && !strings.HasSuffix(c.SelectedEnvironment.TablePrefix, "_") {
		c.SelectedEnvironment.TablePrefix += "_"
	}
	return nil
}

// hasURIScheme reports whether a path carries a scheme like s3://, gs:// or
// file://, in which case it is a location rather than a path on this machine.
func hasURIScheme(path string) bool {
	i := strings.Index(path, "://")

	return i > 0
}

func isAnchoredLocalPath(path string) bool {
	return hasAnchoredLocalPathPrefix(path) || filepath.IsAbs(path)
}

func hasAnchoredLocalPathPrefix(path string) bool {
	if path == "" {
		return false
	}
	if path[0] == '/' || path[0] == '\\' {
		return true
	}
	if len(path) < 3 {
		return false
	}

	drive := path[0]
	return ((drive >= 'A' && drive <= 'Z') || (drive >= 'a' && drive <= 'z')) &&
		path[1] == ':' &&
		(path[2] == '\\' || path[2] == '/')
}

func LoadFromFileOrEnv(fs afero.Fs, path string) (*Config, error) {
	var config Config
	var fileYAML []byte
	envConfig := os.Getenv("BRUIN_CONFIG_FILE_CONTENT")
	if envConfig != "" {
		if err := decodeConfigYAML([]byte(envConfig), &config); err != nil {
			return nil, err
		}
		config.fromEnvContent = true
	} else {
		buf, err := readConfigYAML(fs, path)
		if err != nil {
			return nil, err
		}
		if err := decodeConfigYAML(buf, &config); err != nil {
			return nil, err
		}
		fileYAML = buf
	}

	config.fs = fs
	config.path = path

	if config.DefaultEnvironmentName == "" {
		config.DefaultEnvironmentName = "default"
	}

	absoluteConfigPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("failed to get absolute path: %w", err)
	}
	configLocation := filepath.Dir(absoluteConfigPath)

	for envName, env := range config.Environments {
		// Check if Connections is nil and return an error
		if env.Connections == nil {
			return nil, fmt.Errorf("environment '%s' has no connections defined", envName)
		}

		// Make duckdb paths absolute
		for i, conn := range env.Connections.DuckDB {
			// A linked connection without a path may get quack and host from its vault item instead.
			if conn.Quack || filepath.IsAbs(conn.Path) || (conn.Path == "" && conn.ExternalVault != "") {
				continue
			}
			env.Connections.DuckDB[i].Path = filepath.Join(configLocation, conn.Path)
		}
		// Make GoogleCloudPlatform service account file paths absolute
		for i, conn := range env.Connections.GoogleCloudPlatform {
			if conn.ServiceAccountFile == "" {
				continue
			}

			if isAnchoredLocalPath(conn.ServiceAccountFile) {
				continue
			}
			env.Connections.GoogleCloudPlatform[i].ServiceAccountFile = filepath.Join(configLocation, conn.ServiceAccountFile)
		}
		// Make GoogleSheets service account file paths absolute (bruin reads and
		// embeds these into the ingestr URI, so masking must find the same file).
		for i, conn := range env.Connections.GoogleSheets {
			if conn.ServiceAccountFile == "" || isAnchoredLocalPath(conn.ServiceAccountFile) {
				continue
			}
			env.Connections.GoogleSheets[i].ServiceAccountFile = filepath.Join(configLocation, conn.ServiceAccountFile)
		}
		// Make MySQL SSL file paths absolute
		for i, conn := range env.Connections.MySQL {
			if conn.SslCaPath != "" && !isAnchoredLocalPath(conn.SslCaPath) {
				env.Connections.MySQL[i].SslCaPath = filepath.Join(configLocation, conn.SslCaPath)
			}

			if conn.SslCertPath != "" && !isAnchoredLocalPath(conn.SslCertPath) {
				env.Connections.MySQL[i].SslCertPath = filepath.Join(configLocation, conn.SslCertPath)
			}

			if conn.SslKeyPath != "" && !isAnchoredLocalPath(conn.SslKeyPath) {
				env.Connections.MySQL[i].SslKeyPath = filepath.Join(configLocation, conn.SslKeyPath)
			}
		}

		// Make Doris SSL file paths absolute
		for i, conn := range env.Connections.Doris {
			if conn.SslCaPath != "" && !isAnchoredLocalPath(conn.SslCaPath) {
				env.Connections.Doris[i].SslCaPath = filepath.Join(configLocation, conn.SslCaPath)
			}

			if conn.SslCertPath != "" && !isAnchoredLocalPath(conn.SslCertPath) {
				env.Connections.Doris[i].SslCertPath = filepath.Join(configLocation, conn.SslCertPath)
			}

			if conn.SslKeyPath != "" && !isAnchoredLocalPath(conn.SslKeyPath) {
				env.Connections.Doris[i].SslKeyPath = filepath.Join(configLocation, conn.SslKeyPath)
			}
		}

		// Make Vitess SSL file paths absolute
		for i, conn := range env.Connections.Vitess {
			if conn.SslCaPath != "" && !isAnchoredLocalPath(conn.SslCaPath) {
				env.Connections.Vitess[i].SslCaPath = filepath.Join(configLocation, conn.SslCaPath)
			}

			if conn.SslCertPath != "" && !isAnchoredLocalPath(conn.SslCertPath) {
				env.Connections.Vitess[i].SslCertPath = filepath.Join(configLocation, conn.SslCertPath)
			}

			if conn.SslKeyPath != "" && !isAnchoredLocalPath(conn.SslKeyPath) {
				env.Connections.Vitess[i].SslKeyPath = filepath.Join(configLocation, conn.SslKeyPath)
			}
		}

		// Make Iceberg local file paths absolute: a sqlite catalog is a file, a
		// hadoop catalog without a scheme is a directory, and both are read by the
		// ingestr subprocess, which does not run from the config's directory.
		for i, conn := range env.Connections.Iceberg {
			if conn.Catalog.Path != "" && !isAnchoredLocalPath(conn.Catalog.Path) && !hasURIScheme(conn.Catalog.Path) {
				env.Connections.Iceberg[i].Catalog.Path = filepath.Join(configLocation, conn.Catalog.Path)
			}
			if conn.Storage.Path != "" && !isAnchoredLocalPath(conn.Storage.Path) && !hasURIScheme(conn.Storage.Path) {
				env.Connections.Iceberg[i].Storage.Path = filepath.Join(configLocation, conn.Storage.Path)
			}
			if conn.Storage.KeyFile != "" && !isAnchoredLocalPath(conn.Storage.KeyFile) {
				env.Connections.Iceberg[i].Storage.KeyFile = filepath.Join(configLocation, conn.Storage.KeyFile)
			}
		}

		// Make Snowflake private key path absolute
		for i, conn := range env.Connections.Snowflake {
			if conn.PrivateKeyPath == "" {
				continue
			}

			if isAnchoredLocalPath(conn.PrivateKeyPath) {
				continue
			}

			env.Connections.Snowflake[i].PrivateKeyPath = filepath.Join(configLocation, conn.PrivateKeyPath)
		}
	}

	err = config.SelectEnvironment(config.DefaultEnvironmentName)
	if err != nil {
		return nil, fmt.Errorf("failed to select default environment: %w", err)
	}

	if fileYAML != nil {
		config.rememberFile(fileYAML)
	}

	return &config, nil
}

func readConfigYAML(fs afero.Fs, path string) ([]byte, error) {
	buf, err := afero.ReadFile(fs, path)
	if err != nil {
		return nil, errors2.Wrapf(err, "failed to read file %s", path)
	}

	return buf, nil
}

func decodeConfigYAML(buf []byte, config *Config) error {
	var node yaml.Node
	if err := yaml.Unmarshal(buf, &node); err != nil {
		return err
	}

	if err := expandEnvVarsInYAMLValues(&node, reflect.TypeOf(*config)); err != nil {
		return err
	}

	if err := node.Decode(config); err != nil {
		return err
	}

	return checkExternalVaultLinks(config)
}

func expandEnvVarsInYAMLValues(node *yaml.Node, targetType reflect.Type) error {
	if node == nil {
		return nil
	}
	targetType = dereferenceType(targetType)

	switch node.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		elementType := sequenceElementType(targetType)
		for _, child := range node.Content {
			if err := expandEnvVarsInYAMLValues(child, elementType); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		for i := 1; i < len(node.Content); i += 2 {
			if err := expandEnvVarsInYAMLValues(node.Content[i], mappingValueType(targetType, node.Content[i-1].Value)); err != nil {
				return err
			}
		}
	case yaml.AliasNode:
		if err := expandEnvVarsInYAMLValues(node.Alias, targetType); err != nil {
			return err
		}
	case yaml.ScalarNode:
		expanded, ok := expandEnvVarReferences(node.Value)
		if !ok {
			return nil
		}

		node.Value = expanded
		if targetType != nil && targetType.Kind() == reflect.String {
			node.Tag = "!!str"
		} else {
			node.Tag = ""
			node.Style = 0
		}
	}

	return nil
}

func dereferenceType(targetType reflect.Type) reflect.Type {
	for targetType != nil && targetType.Kind() == reflect.Ptr {
		targetType = targetType.Elem()
	}

	return targetType
}

func sequenceElementType(targetType reflect.Type) reflect.Type {
	if targetType == nil {
		return nil
	}

	switch targetType.Kind() {
	case reflect.Slice, reflect.Array:
		return targetType.Elem()
	default:
		return targetType
	}
}

func mappingValueType(targetType reflect.Type, key string) reflect.Type {
	if targetType == nil {
		return nil
	}

	switch targetType.Kind() {
	case reflect.Map:
		return targetType.Elem()
	case reflect.Struct:
		fieldType, ok := yamlFieldType(targetType, key)
		if !ok {
			return nil
		}
		return fieldType
	default:
		return nil
	}
}

func yamlFieldType(targetType reflect.Type, key string) (reflect.Type, bool) {
	field, ok := yamlStructField(targetType, key)
	return field.Type, ok
}

func yamlStructField(targetType reflect.Type, key string) (reflect.StructField, bool) {
	for i := range targetType.NumField() {
		field := targetType.Field(i)
		if !field.IsExported() {
			continue
		}

		tagName, inline := yamlTagName(field)
		if tagName == "-" {
			continue
		}

		if tagName == key {
			return field, true
		}

		if inline {
			if found, ok := yamlStructField(dereferenceType(field.Type), key); ok {
				return found, true
			}
		}
	}

	return reflect.StructField{}, false
}

func yamlTagName(field reflect.StructField) (string, bool) {
	tag := field.Tag.Get("yaml")
	if tag == "-" {
		return "-", false
	}

	parts := strings.Split(tag, ",")
	name := parts[0]
	inline := false
	for _, option := range parts[1:] {
		if option == "inline" {
			inline = true
			break
		}
	}

	if name == "" && !inline {
		name = strings.ToLower(field.Name)
	}

	return name, inline
}

func expandEnvVarReferences(value string) (string, bool) {
	matched := false
	expanded := configEnvVarRegex.ReplaceAllStringFunc(value, func(match string) string {
		matches := configEnvVarRegex.FindStringSubmatch(match)
		if len(matches) != 2 {
			return match
		}

		envValue, ok := os.LookupEnv(matches[1])
		if !ok {
			return match
		}

		matched = true
		return envValue
	})

	return expanded, matched
}

func Load(fs afero.Fs, path string) (*Config, error) {
	config, err := LoadFromFileOrEnv(fs, path)
	if err != nil {
		return nil, err
	}

	return config, ensureConfigIsInGitignore(fs, path)
}

func LoadOrCreate(fs afero.Fs, path string) (*Config, error) {
	config, err := LoadFromFileOrEnv(fs, path)
	if err != nil && !errors.Is(err, fs2.ErrNotExist) {
		return nil, err
	}

	if err == nil {
		return config, ensureConfigIsInGitignore(fs, path)
	}

	defaultEnv := Environment{
		Connections: &Connections{},
	}
	config = &Config{
		fs:   fs,
		path: path,

		DefaultEnvironmentName:  "default",
		SelectedEnvironment:     &defaultEnv,
		SelectedEnvironmentName: "default",
		Environments: map[string]Environment{
			"default": defaultEnv,
		},
	}

	err = config.Persist()
	if err != nil {
		return nil, fmt.Errorf("failed to persist config: %w", err)
	}

	config.SelectedEnvironment.Connections.buildConnectionKeyMap()

	return config, ensureConfigIsInGitignore(fs, path)
}

func ensureConfigIsInGitignore(fs afero.Fs, filePath string) error {
	return git.EnsureGivenPatternIsInGitignore(fs, filepath.Dir(filePath), filepath.Base(filePath))
}

func LoadOrCreateWithoutPathAbsolutization(fs afero.Fs, path string) (*Config, error) {
	var config Config

	buf, err := readConfigYAML(fs, path)
	if err == nil {
		err = decodeConfigYAML(buf, &config)
	}
	if err != nil && !errors.Is(err, fs2.ErrNotExist) {
		return nil, err
	}

	if err == nil {
		config.fs = fs
		config.path = path

		if config.DefaultEnvironmentName == "" {
			config.DefaultEnvironmentName = "default"
		}

		err = config.SelectEnvironment(config.DefaultEnvironmentName)
		if err != nil {
			return nil, fmt.Errorf("failed to select default environment: %w", err)
		}
		config.rememberFile(buf)

		return &config, ensureConfigIsInGitignore(fs, path)
	}

	defaultEnv := Environment{
		Connections: &Connections{},
	}
	config = Config{
		fs:   fs,
		path: path,

		DefaultEnvironmentName:  "default",
		SelectedEnvironment:     &defaultEnv,
		SelectedEnvironmentName: "default",
		Environments: map[string]Environment{
			"default": defaultEnv,
		},
	}

	err = config.Persist()
	if err != nil {
		return nil, fmt.Errorf("failed to persist config: %w", err)
	}

	config.SelectedEnvironment.Connections.buildConnectionKeyMap()

	return &config, ensureConfigIsInGitignore(fs, path)
}

//nolint:maintidx
func (c *Config) AddConnection(environmentName, name, connType string, creds map[string]interface{}) error {
	// Check if the environment exists
	env, exists := c.Environments[environmentName]
	if !exists {
		return fmt.Errorf("environment '%s' does not exist", environmentName)
	}
	if err := validateExternalVaultCredential(connType, creds); err != nil {
		return err
	}
	if err := validateMaxConcurrentAssetsCredential(creds); err != nil {
		return err
	}

	// todo(turtledev): refactor this. It's full of unnecessary repetition
	switch connType {
	case "aws":
		var conn AwsConnection
		creds = populateAwsConfigAliases(creds)
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.AwsConnection = append(env.Connections.AwsConnection, conn)
	case "google_cloud_platform":
		var conn GoogleCloudPlatformConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.GoogleCloudPlatform = append(env.Connections.GoogleCloudPlatform, conn)
	case "athena":
		var conn AthenaConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.AthenaConnection = append(env.Connections.AthenaConnection, conn)
	case "snowflake":
		var conn SnowflakeConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Snowflake = append(env.Connections.Snowflake, conn)
	case "postgres":
		var conn PostgresConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Postgres = append(env.Connections.Postgres, conn)
	case "redshift":
		var conn RedshiftConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.RedShift = append(env.Connections.RedShift, conn)
	case "mssql":
		var conn MsSQLConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.MsSQL = append(env.Connections.MsSQL, conn)
	case "databricks":
		var conn DatabricksConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Databricks = append(env.Connections.Databricks, conn)
	case "adls":
		var conn ADLSConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.ADLS = append(env.Connections.ADLS, conn)
	case "azure_blob":
		var conn AzureBlobConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.AzureBlob = append(env.Connections.AzureBlob, conn)
	case "synapse":
		var conn SynapseConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Synapse = append(env.Connections.Synapse, conn)
	case "fabric":
		var conn FabricConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Fabric = append(env.Connections.Fabric, conn)
	case "onelake":
		var conn OneLakeConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.OneLake = append(env.Connections.OneLake, conn)
	case "mongo":
		var conn MongoConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Mongo = append(env.Connections.Mongo, conn)
	case "cassandra":
		var conn CassandraConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Cassandra = append(env.Connections.Cassandra, conn)
	case "couchdb":
		var conn CouchDBConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.CouchDB = append(env.Connections.CouchDB, conn)
	case "mongo_atlas":
		var conn MongoAtlasConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.MongoAtlas = append(env.Connections.MongoAtlas, conn)
	case "cratedb":
		var conn CrateDBConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.CrateDB = append(env.Connections.CrateDB, conn)
	case "csv":
		var conn CSVConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.CSV = append(env.Connections.CSV, conn)
	case "monday":
		var conn MondayConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Monday = append(env.Connections.Monday, conn)
	case "mysql":
		var conn MySQLConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.MySQL = append(env.Connections.MySQL, conn)
	case "doris":
		var conn DorisConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Doris = append(env.Connections.Doris, conn)
	case "vitess":
		var conn VitessConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Vitess = append(env.Connections.Vitess, conn)
	case "planetscale_mysql":
		var conn PlanetScaleConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Planetscale = append(env.Connections.Planetscale, conn)
	case "notion":
		var conn NotionConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Notion = append(env.Connections.Notion, conn)
	case "hana":
		var conn HANAConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.HANA = append(env.Connections.HANA, conn)
	case "hostaway":
		var conn HostawayConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Hostaway = append(env.Connections.Hostaway, conn)
	case "http":
		var conn HTTPConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.HTTP = append(env.Connections.HTTP, conn)
	case "shopify":
		var conn ShopifyConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Shopify = append(env.Connections.Shopify, conn)
	case "gorgias":
		var conn GorgiasConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Gorgias = append(env.Connections.Gorgias, conn)
	case "g2":
		var conn G2Connection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.G2 = append(env.Connections.G2, conn)
	case "klaviyo":
		var conn KlaviyoConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Klaviyo = append(env.Connections.Klaviyo, conn)
	case "adjust":
		var conn AdjustConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Adjust = append(env.Connections.Adjust, conn)
	case "adapty":
		var conn AdaptyConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Adapty = append(env.Connections.Adapty, conn)
	case "anthropic":
		var conn AnthropicConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Anthropic = append(env.Connections.Anthropic, conn)
	case "openai", "opencode", "openrouter", "google", "typesafe":
		var conn APIKeyConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		switch connType {
		case "openai":
			env.Connections.OpenAI = append(env.Connections.OpenAI, conn)
		case "opencode":
			env.Connections.OpenCode = append(env.Connections.OpenCode, conn)
		case "openrouter":
			env.Connections.OpenRouter = append(env.Connections.OpenRouter, conn)
		case "google":
			env.Connections.Google = append(env.Connections.Google, conn)
		case "typesafe":
			env.Connections.Typesafe = append(env.Connections.Typesafe, conn)
		}
	case "intercom":
		var conn IntercomConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Intercom = append(env.Connections.Intercom, conn)
	case "stripe":
		var conn StripeConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Stripe = append(env.Connections.Stripe, conn)
	case "paddle":
		var conn PaddleConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Paddle = append(env.Connections.Paddle, conn)
	case "chargebee":
		var conn ChargebeeConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Chargebee = append(env.Connections.Chargebee, conn)
	case "recurly":
		var conn RecurlyConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Recurly = append(env.Connections.Recurly, conn)
	case "gitlab":
		var conn GitLabConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.GitLab = append(env.Connections.GitLab, conn)
	case "generic":
		var conn GenericConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Generic = append(env.Connections.Generic, conn)
	case "facebookads":
		var conn FacebookAdsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.FacebookAds = append(env.Connections.FacebookAds, conn)
	case "appsflyer":
		var conn AppsflyerConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Appsflyer = append(env.Connections.Appsflyer, conn)
	case "jira":
		var conn JiraConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Jira = append(env.Connections.Jira, conn)
	case "kafka":
		var conn KafkaConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Kafka = append(env.Connections.Kafka, conn)
	case "rabbitmq":
		var conn RabbitMQConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.RabbitMQ = append(env.Connections.RabbitMQ, conn)
	case "hubspot":
		var conn HubspotConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Hubspot = append(env.Connections.Hubspot, conn)
	case "google_sheets":
		var conn GoogleSheetsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.GoogleSheets = append(env.Connections.GoogleSheets, conn)
	case "chess":
		var conn ChessConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Chess = append(env.Connections.Chess, conn)
	case "airtable":
		var conn AirtableConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Airtable = append(env.Connections.Airtable, conn)
	case "granola":
		var conn GranolaConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Granola = append(env.Connections.Granola, conn)
	case "zendesk":
		var conn ZendeskConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Zendesk = append(env.Connections.Zendesk, conn)
	case "kalshi":
		var conn KalshiConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Kalshi = append(env.Connections.Kalshi, conn)
	case "s3":
		var conn S3Connection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.S3 = append(env.Connections.S3, conn)
	case "slack":
		var conn SlackConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Slack = append(env.Connections.Slack, conn)
	case "duckdb":
		var conn DuckDBConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.DuckDB = append(env.Connections.DuckDB, conn)
	case "motherduck":
		var conn MotherduckConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.MotherDuck = append(env.Connections.MotherDuck, conn)
	case "asana":
		var conn AsanaConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Asana = append(env.Connections.Asana, conn)
	case "dynamodb":
		var conn DynamoDBConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.DynamoDB = append(env.Connections.DynamoDB, conn)
	case "docebo":
		var conn DoceboConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Docebo = append(env.Connections.Docebo, conn)
	case "googleads":
		var conn GoogleAdsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.GoogleAds = append(env.Connections.GoogleAds, conn)
	case "tiktokads":
		var conn TikTokAdsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.TikTokAds = append(env.Connections.TikTokAds, conn)
	case "snapchatads":
		var conn SnapchatAdsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.SnapchatAds = append(env.Connections.SnapchatAds, conn)
	case "github":
		var conn GitHubConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.GitHub = append(env.Connections.GitHub, conn)
	case "appstore":
		var conn AppStoreConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.AppStore = append(env.Connections.AppStore, conn)
	case "appleads":
		var conn AppleAdsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.AppleAds = append(env.Connections.AppleAds, conn)
	case "linkedinads":
		var conn LinkedInAdsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.LinkedInAds = append(env.Connections.LinkedInAds, conn)
	case "reddit_ads":
		var conn RedditAdsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.RedditAds = append(env.Connections.RedditAds, conn)
	case "cloudflare":
		var conn CloudflareConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Cloudflare = append(env.Connections.Cloudflare, conn)
	case "cloudflare_radar":
		var conn CloudflareRadarConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.CloudflareRadar = append(env.Connections.CloudflareRadar, conn)
	case "revenuecat":
		var conn RevenueCatConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.RevenueCat = append(env.Connections.RevenueCat, conn)
	case "linear":
		var conn LinearConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Linear = append(env.Connections.Linear, conn)
	case "gcs":
		var conn GCSConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.GCS = append(env.Connections.GCS, conn)
	case "iceberg":
		var conn IcebergConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Iceberg = append(env.Connections.Iceberg, conn)
	case "sharepoint":
		var conn SharePointConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.SharePoint = append(env.Connections.SharePoint, conn)
	case "clickhouse":
		var conn ClickHouseConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.ClickHouse = append(env.Connections.ClickHouse, conn)
	case "applovinmax":
		var conn ApplovinMaxConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.ApplovinMax = append(env.Connections.ApplovinMax, conn)
	case "personio":
		var conn PersonioConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Personio = append(env.Connections.Personio, conn)
	case "kinesis":
		var conn KinesisConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Kinesis = append(env.Connections.Kinesis, conn)
	case "pipedrive":
		var conn PipedriveConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Pipedrive = append(env.Connections.Pipedrive, conn)
	case "polymarket":
		var conn PolymarketConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Polymarket = append(env.Connections.Polymarket, conn)
	case "clickup":
		var conn ClickupConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Clickup = append(env.Connections.Clickup, conn)
	case "jobtread":
		var conn JobtreadConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Jobtread = append(env.Connections.Jobtread, conn)
	case "posthog":
		var conn PosthogConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Posthog = append(env.Connections.Posthog, conn)
	case "mailchimp":
		var conn MailchimpConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Mailchimp = append(env.Connections.Mailchimp, conn)
	case "manifold":
		var conn ManifoldConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Manifold = append(env.Connections.Manifold, conn)
	case "mixpanel":
		var conn MixpanelConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Mixpanel = append(env.Connections.Mixpanel, conn)
	case "amplitude":
		var conn AmplitudeConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Amplitude = append(env.Connections.Amplitude, conn)
	case "fastspring":
		var conn FastspringConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Fastspring = append(env.Connections.Fastspring, conn)
	case "twocheckout":
		var conn TwoCheckoutConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.TwoCheckout = append(env.Connections.TwoCheckout, conn)
	case "payrails":
		var conn PayrailsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Payrails = append(env.Connections.Payrails, conn)
	case "wise":
		var conn WiseConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Wise = append(env.Connections.Wise, conn)
	case "wistia":
		var conn WistiaConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Wistia = append(env.Connections.Wistia, conn)
	case "pinterest":
		var conn PinterestConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Pinterest = append(env.Connections.Pinterest, conn)
	case "trino":
		var conn TrinoConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Trino = append(env.Connections.Trino, conn)
	case "starrocks":
		var conn StarRocksConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.StarRocks = append(env.Connections.StarRocks, conn)
	case "dremio":
		var conn DremioConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Dremio = append(env.Connections.Dremio, conn)
	case "sail":
		var conn SailConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Sail = append(env.Connections.Sail, conn)
	case "spark":
		var conn SparkConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Spark = append(env.Connections.Spark, conn)
	case "trustpilot":
		var conn TrustpilotConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Trustpilot = append(env.Connections.Trustpilot, conn)
	case "quickbooks":
		var conn QuickBooksConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.QuickBooks = append(env.Connections.QuickBooks, conn)
	case "zoom":
		var conn ZoomConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Zoom = append(env.Connections.Zoom, conn)
	case "emr_serverless":
		var conn EMRServerlessConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.EMRServerless = append(env.Connections.EMRServerless, conn)
	case "dataproc_serverless":
		var conn DataprocServerlessConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.DataprocServerless = append(env.Connections.DataprocServerless, conn)

	case "googleanalytics":
		var conn GoogleAnalyticsConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.GoogleAnalytics = append(env.Connections.GoogleAnalytics, conn)
	case "gsc":
		var conn GSCConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.GSC = append(env.Connections.GSC, conn)
	case "freshdesk":
		var conn FreshdeskConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Freshdesk = append(env.Connections.Freshdesk, conn)
	case "okta":
		var conn OktaConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Okta = append(env.Connections.Okta, conn)
	case "frankfurter":
		var conn FrankfurterConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Frankfurter = append(env.Connections.Frankfurter, conn)
	case "applovin":
		var conn AppLovinConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.AppLovin = append(env.Connections.AppLovin, conn)
	case "sklik":
		var conn SklikConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Sklik = append(env.Connections.Sklik, conn)
	case "sumble":
		var conn SumbleConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Sumble = append(env.Connections.Sumble, conn)
	case "twenty":
		var conn TwentyConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Twenty = append(env.Connections.Twenty, conn)
	case "abraflexi":
		var conn AbraFlexiConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.AbraFlexi = append(env.Connections.AbraFlexi, conn)
	case "exchangeratesapi":
		var conn ExchangeRatesAPIConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.ExchangeRatesAPI = append(env.Connections.ExchangeRatesAPI, conn)
	case "fakturoid":
		var conn FakturoidConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Fakturoid = append(env.Connections.Fakturoid, conn)
	case "lumify":
		var conn LumifyConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Lumify = append(env.Connections.Lumify, conn)
	case "bamboohr":
		var conn BambooHRConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.BambooHR = append(env.Connections.BambooHR, conn)
	case "satismeter":
		var conn SatisMeterConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.SatisMeter = append(env.Connections.SatisMeter, conn)
	case "deel":
		var conn DeelConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Deel = append(env.Connections.Deel, conn)
	case "salesforce":
		var conn SalesforceConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Salesforce = append(env.Connections.Salesforce, conn)
	case "sqlite":
		var conn SQLiteConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.SQLite = append(env.Connections.SQLite, conn)
	case "db2":
		var conn DB2Connection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.DB2 = append(env.Connections.DB2, conn)
	case "oracle":
		var conn OracleConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Oracle = append(env.Connections.Oracle, conn)
	case "phantombuster":
		var conn PhantombusterConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Phantombuster = append(env.Connections.Phantombuster, conn)
	case "elasticsearch":
		var conn ElasticsearchConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Elasticsearch = append(env.Connections.Elasticsearch, conn)
	case "spanner":
		var conn SpannerConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Spanner = append(env.Connections.Spanner, conn)
	case "solidgate":
		var conn SolidgateConnection
		err := mapstructure.Decode(creds, &conn)
		if err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Solidgate = append(env.Connections.Solidgate, conn)
	case "square":
		var conn SquareConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Square = append(env.Connections.Square, conn)
	case "smartsheet":
		var conn SmartsheetConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Smartsheet = append(env.Connections.Smartsheet, conn)
	case "attio":
		var conn AttioConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Attio = append(env.Connections.Attio, conn)
	case "sftp":
		var conn SFTPConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Sftp = append(env.Connections.Sftp, conn)
	case "isoc_pulse":
		var conn ISOCPulseConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.ISOCPulse = append(env.Connections.ISOCPulse, conn)
	case "influxdb":
		var conn InfluxDBConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.InfluxDB = append(env.Connections.InfluxDB, conn)
	case "tableau":
		var conn TableauConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Tableau = append(env.Connections.Tableau, conn)
	case "quicksight":
		var conn QuickSightConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.QuickSight = append(env.Connections.QuickSight, conn)
	case "fluxx":
		var conn FluxxConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Fluxx = append(env.Connections.Fluxx, conn)
	case "fundraiseup":
		var conn FundraiseUpConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.FundraiseUp = append(env.Connections.FundraiseUp, conn)
	case "fireflies":
		var conn FirefliesConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Fireflies = append(env.Connections.Fireflies, conn)
	case "trello":
		var conn TrelloConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Trello = append(env.Connections.Trello, conn)
	case "plusvibeai":
		var conn PlusVibeAIConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.PlusVibeAI = append(env.Connections.PlusVibeAI, conn)
	case "bruin":
		var conn BruinCloudConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.BruinCloud = append(env.Connections.BruinCloud, conn)
	case "primer":
		var conn PrimerConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Primer = append(env.Connections.Primer, conn)
	case "indeed":
		var conn IndeedConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Indeed = append(env.Connections.Indeed, conn)
	case "customerio":
		var conn CustomerIoConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.CustomerIo = append(env.Connections.CustomerIo, conn)
	case "clevertap":
		var conn CleverTapConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.CleverTap = append(env.Connections.CleverTap, conn)
	case "sendgrid":
		var conn SendgridConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Sendgrid = append(env.Connections.Sendgrid, conn)
	case "twilio":
		var conn TwilioConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Twilio = append(env.Connections.Twilio, conn)
	case "braze":
		var conn BrazeConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Braze = append(env.Connections.Braze, conn)
	case "espn":
		var conn EspnConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Espn = append(env.Connections.Espn, conn)
	case "apifootball":
		var conn APIFootballConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.APIFootball = append(env.Connections.APIFootball, conn)
	case "footballdata":
		var conn FootballDataConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.FootballData = append(env.Connections.FootballData, conn)
	case "balldontlie":
		var conn BallDontLieConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.BallDontLie = append(env.Connections.BallDontLie, conn)
	case "vertica":
		var conn VerticaConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Vertica = append(env.Connections.Vertica, conn)
	case "surveymonkey":
		var conn SurveyMonkeyConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.SurveyMonkey = append(env.Connections.SurveyMonkey, conn)
	case "typeform":
		var conn TypeformConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Typeform = append(env.Connections.Typeform, conn)
	case "dune":
		var conn DuneConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Dune = append(env.Connections.Dune, conn)
	case "odoo":
		var conn OdooConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Odoo = append(env.Connections.Odoo, conn)
	case "privatus":
		var conn PrivatusConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Privatus = append(env.Connections.Privatus, conn)
	case "peeringdb":
		var conn PeeringDBConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.PeeringDB = append(env.Connections.PeeringDB, conn)
	case "brevo":
		var conn BrevoConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Brevo = append(env.Connections.Brevo, conn)
	case "taskade":
		var conn TaskadeConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Taskade = append(env.Connections.Taskade, conn)
	case "iggy":
		var conn IggyConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Iggy = append(env.Connections.Iggy, conn)
	case "concur":
		var conn ConcurConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Concur = append(env.Connections.Concur, conn)
	case "vitally":
		var conn VitallyConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Vitally = append(env.Connections.Vitally, conn)
	case "gong":
		var conn GongConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Gong = append(env.Connections.Gong, conn)
	case "outreach":
		var conn OutreachConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Outreach = append(env.Connections.Outreach, conn)
	case "confluence":
		var conn ConfluenceConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Confluence = append(env.Connections.Confluence, conn)
	case "sageintacct":
		var conn SageIntacctConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.SageIntacct = append(env.Connections.SageIntacct, conn)
	case "avalara":
		var conn AvalaraConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Avalara = append(env.Connections.Avalara, conn)
	case "11x":
		var conn ElevenXConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.ElevenX = append(env.Connections.ElevenX, conn)
	case "pitchapi":
		var conn PitchAPIConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.PitchAPI = append(env.Connections.PitchAPI, conn)
	case "breezyhr":
		var conn BreezyHRConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.BreezyHR = append(env.Connections.BreezyHR, conn)
	case "couchbase":
		var conn CouchbaseConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Couchbase = append(env.Connections.Couchbase, conn)
	case "cursor":
		var conn CursorConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Cursor = append(env.Connections.Cursor, conn)
	case "allium":
		var conn AlliumConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Allium = append(env.Connections.Allium, conn)
	case "socrata":
		var conn SocrataConnection
		if err := mapstructure.Decode(creds, &conn); err != nil {
			return fmt.Errorf("failed to decode credentials: %w", err)
		}
		conn.Name = name
		env.Connections.Socrata = append(env.Connections.Socrata, conn)
	default:
		return fmt.Errorf("unsupported connection type: %s", connType)
	}

	// Update the environment in the config
	c.Environments[environmentName] = env
	if environmentName == c.SelectedEnvironmentName {
		c.SelectedEnvironment = &env
		c.SelectedEnvironment.Connections.buildConnectionKeyMap()
	}

	c.markRewritten(environmentName, connType, name)

	return nil
}

func validateMaxConcurrentAssetsCredential(creds map[string]interface{}) error {
	raw, ok := creds["max_concurrent_assets"]
	if !ok || raw == nil {
		return nil
	}

	var limit int
	switch v := raw.(type) {
	case int:
		limit = v
	case int8:
		limit = int(v)
	case int16:
		limit = int(v)
	case int32:
		limit = int(v)
	case int64:
		limit = int(v)
	case float32:
		if v != float32(int(v)) {
			return errors.New("max_concurrent_assets must be an integer")
		}
		limit = int(v)
	case float64:
		if v != float64(int(v)) {
			return errors.New("max_concurrent_assets must be an integer")
		}
		limit = int(v)
	case json.Number:
		n, err := v.Int64()
		if err != nil {
			return errors.New("max_concurrent_assets must be an integer")
		}
		limit = int(n)
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return errors.New("max_concurrent_assets must be an integer")
		}
		limit = n
	default:
		return errors.New("max_concurrent_assets must be an integer")
	}

	return validateMaxConcurrentAssetsLimit(limit)
}

func validateMaxConcurrentAssetsLimit(limit int) error {
	if limit <= 0 {
		return errors.New("max_concurrent_assets must be greater than 0")
	}

	return nil
}

func (c *Config) DeleteConnection(environmentName, connectionName string) error {
	err := c.SelectEnvironment(environmentName)
	if err != nil {
		return err
	}

	env, exists := c.Environments[environmentName]
	if !exists {
		return fmt.Errorf("environment '%s' does not exist", environmentName)
	}

	connType, exists := env.Connections.typeNameMap[connectionName]
	if !exists {
		return fmt.Errorf("connection '%s' does not exist in environment '%s'", connectionName, environmentName)
	}

	switch connType {
	case "google_cloud_platform":
		env.Connections.GoogleCloudPlatform = removeConnection(env.Connections.GoogleCloudPlatform, connectionName)
	case "mssql":
		env.Connections.MsSQL = removeConnection(env.Connections.MsSQL, connectionName)
	case "databricks":
		env.Connections.Databricks = removeConnection(env.Connections.Databricks, connectionName)
	case "adls":
		env.Connections.ADLS = removeConnection(env.Connections.ADLS, connectionName)
	case "azure_blob":
		env.Connections.AzureBlob = removeConnection(env.Connections.AzureBlob, connectionName)
	case "mongo":
		env.Connections.Mongo = removeConnection(env.Connections.Mongo, connectionName)
	case "cassandra":
		env.Connections.Cassandra = removeConnection(env.Connections.Cassandra, connectionName)
	case "couchdb":
		env.Connections.CouchDB = removeConnection(env.Connections.CouchDB, connectionName)
	case "mongo_atlas":
		env.Connections.MongoAtlas = removeConnection(env.Connections.MongoAtlas, connectionName)
	case "cratedb":
		env.Connections.CrateDB = removeConnection(env.Connections.CrateDB, connectionName)
	case "csv":
		env.Connections.CSV = removeConnection(env.Connections.CSV, connectionName)
	case "aws":
		env.Connections.AwsConnection = removeConnection(env.Connections.AwsConnection, connectionName)
	case "athena":
		env.Connections.AthenaConnection = removeConnection(env.Connections.AthenaConnection, connectionName)
	case "postgres":
		env.Connections.Postgres = removeConnection(env.Connections.Postgres, connectionName)
	case "redshift":
		env.Connections.RedShift = removeConnection(env.Connections.RedShift, connectionName)
	case "monday":
		env.Connections.Monday = removeConnection(env.Connections.Monday, connectionName)
	case "mysql":
		env.Connections.MySQL = removeConnection(env.Connections.MySQL, connectionName)
	case "doris":
		env.Connections.Doris = removeConnection(env.Connections.Doris, connectionName)
	case "vitess":
		env.Connections.Vitess = removeConnection(env.Connections.Vitess, connectionName)
	case "planetscale_mysql":
		env.Connections.Planetscale = removeConnection(env.Connections.Planetscale, connectionName)
	case "notion":
		env.Connections.Notion = removeConnection(env.Connections.Notion, connectionName)
	case "hana":
		env.Connections.HANA = removeConnection(env.Connections.HANA, connectionName)
	case "hostaway":
		env.Connections.Hostaway = removeConnection(env.Connections.Hostaway, connectionName)
	case "http":
		env.Connections.HTTP = removeConnection(env.Connections.HTTP, connectionName)
	case "shopify":
		env.Connections.Shopify = removeConnection(env.Connections.Shopify, connectionName)
	case "snowflake":
		env.Connections.Snowflake = removeConnection(env.Connections.Snowflake, connectionName)
	case "synapse":
		env.Connections.Synapse = removeConnection(env.Connections.Synapse, connectionName)
	case "fabric":
		env.Connections.Fabric = removeConnection(env.Connections.Fabric, connectionName)
	case "onelake":
		env.Connections.OneLake = removeConnection(env.Connections.OneLake, connectionName)
	case "gorgias":
		env.Connections.Gorgias = removeConnection(env.Connections.Gorgias, connectionName)
	case "g2":
		env.Connections.G2 = removeConnection(env.Connections.G2, connectionName)
	case "klaviyo":
		env.Connections.Klaviyo = removeConnection(env.Connections.Klaviyo, connectionName)
	case "adjust":
		env.Connections.Adjust = removeConnection(env.Connections.Adjust, connectionName)
	case "adapty":
		env.Connections.Adapty = removeConnection(env.Connections.Adapty, connectionName)
	case "anthropic":
		env.Connections.Anthropic = removeConnection(env.Connections.Anthropic, connectionName)
	case "openai":
		env.Connections.OpenAI = removeConnection(env.Connections.OpenAI, connectionName)
	case "opencode":
		env.Connections.OpenCode = removeConnection(env.Connections.OpenCode, connectionName)
	case "openrouter":
		env.Connections.OpenRouter = removeConnection(env.Connections.OpenRouter, connectionName)
	case "google":
		env.Connections.Google = removeConnection(env.Connections.Google, connectionName)
	case "typesafe":
		env.Connections.Typesafe = removeConnection(env.Connections.Typesafe, connectionName)
	case "intercom":
		env.Connections.Intercom = removeConnection(env.Connections.Intercom, connectionName)
	case "generic":
		env.Connections.Generic = removeConnection(env.Connections.Generic, connectionName)
	case "facebookads":
		env.Connections.FacebookAds = removeConnection(env.Connections.FacebookAds, connectionName)
	case "stripe":
		env.Connections.Stripe = removeConnection(env.Connections.Stripe, connectionName)
	case "paddle":
		env.Connections.Paddle = removeConnection(env.Connections.Paddle, connectionName)
	case "chargebee":
		env.Connections.Chargebee = removeConnection(env.Connections.Chargebee, connectionName)
	case "recurly":
		env.Connections.Recurly = removeConnection(env.Connections.Recurly, connectionName)
	case "gitlab":
		env.Connections.GitLab = removeConnection(env.Connections.GitLab, connectionName)
	case "appsflyer":
		env.Connections.Appsflyer = removeConnection(env.Connections.Appsflyer, connectionName)
	case "jira":
		env.Connections.Jira = removeConnection(env.Connections.Jira, connectionName)
	case "kafka":
		env.Connections.Kafka = removeConnection(env.Connections.Kafka, connectionName)
	case "rabbitmq":
		env.Connections.RabbitMQ = removeConnection(env.Connections.RabbitMQ, connectionName)
	case "hubspot":
		env.Connections.Hubspot = removeConnection(env.Connections.Hubspot, connectionName)
	case "google_sheets":
		env.Connections.GoogleSheets = removeConnection(env.Connections.GoogleSheets, connectionName)
	case "chess":
		env.Connections.Chess = removeConnection(env.Connections.Chess, connectionName)
	case "airtable":
		env.Connections.Airtable = removeConnection(env.Connections.Airtable, connectionName)
	case "granola":
		env.Connections.Granola = removeConnection(env.Connections.Granola, connectionName)
	case "s3":
		env.Connections.S3 = removeConnection(env.Connections.S3, connectionName)
	case "slack":
		env.Connections.Slack = removeConnection(env.Connections.Slack, connectionName)
	case "zendesk":
		env.Connections.Zendesk = removeConnection(env.Connections.Zendesk, connectionName)
	case "kalshi":
		env.Connections.Kalshi = removeConnection(env.Connections.Kalshi, connectionName)
	case "duckdb":
		env.Connections.DuckDB = removeConnection(env.Connections.DuckDB, connectionName)
	case "motherduck":
		env.Connections.MotherDuck = removeConnection(env.Connections.MotherDuck, connectionName)
	case "asana":
		env.Connections.Asana = removeConnection(env.Connections.Asana, connectionName)
	case "dynamodb":
		env.Connections.DynamoDB = removeConnection(env.Connections.DynamoDB, connectionName)
	case "docebo":
		env.Connections.Docebo = removeConnection(env.Connections.Docebo, connectionName)
	case "googleads":
		env.Connections.GoogleAds = removeConnection(env.Connections.GoogleAds, connectionName)
	case "tiktokads":
		env.Connections.TikTokAds = removeConnection(env.Connections.TikTokAds, connectionName)
	case "snapchatads":
		env.Connections.SnapchatAds = removeConnection(env.Connections.SnapchatAds, connectionName)
	case "github":
		env.Connections.GitHub = removeConnection(env.Connections.GitHub, connectionName)
	case "appstore":
		env.Connections.AppStore = removeConnection(env.Connections.AppStore, connectionName)
	case "appleads":
		env.Connections.AppleAds = removeConnection(env.Connections.AppleAds, connectionName)
	case "linkedinads":
		env.Connections.LinkedInAds = removeConnection(env.Connections.LinkedInAds, connectionName)
	case "reddit_ads":
		env.Connections.RedditAds = removeConnection(env.Connections.RedditAds, connectionName)
	case "cloudflare":
		env.Connections.Cloudflare = removeConnection(env.Connections.Cloudflare, connectionName)
	case "cloudflare_radar":
		env.Connections.CloudflareRadar = removeConnection(env.Connections.CloudflareRadar, connectionName)
	case "linear":
		env.Connections.Linear = removeConnection(env.Connections.Linear, connectionName)
	case "gcs":
		env.Connections.GCS = removeConnection(env.Connections.GCS, connectionName)
	case "iceberg":
		env.Connections.Iceberg = removeConnection(env.Connections.Iceberg, connectionName)
	case "sharepoint":
		env.Connections.SharePoint = removeConnection(env.Connections.SharePoint, connectionName)
	case "clickhouse":
		env.Connections.ClickHouse = removeConnection(env.Connections.ClickHouse, connectionName)
	case "applovinmax":
		env.Connections.ApplovinMax = removeConnection(env.Connections.ApplovinMax, connectionName)
	case "personio":
		env.Connections.Personio = removeConnection(env.Connections.Personio, connectionName)
	case "kinesis":
		env.Connections.Kinesis = removeConnection(env.Connections.Kinesis, connectionName)
	case "pipedrive":
		env.Connections.Pipedrive = removeConnection(env.Connections.Pipedrive, connectionName)
	case "polymarket":
		env.Connections.Polymarket = removeConnection(env.Connections.Polymarket, connectionName)
	case "clickup":
		env.Connections.Clickup = removeConnection(env.Connections.Clickup, connectionName)
	case "jobtread":
		env.Connections.Jobtread = removeConnection(env.Connections.Jobtread, connectionName)
	case "posthog":
		env.Connections.Posthog = removeConnection(env.Connections.Posthog, connectionName)
	case "mailchimp":
		env.Connections.Mailchimp = removeConnection(env.Connections.Mailchimp, connectionName)
	case "manifold":
		env.Connections.Manifold = removeConnection(env.Connections.Manifold, connectionName)
	case "mixpanel":
		env.Connections.Mixpanel = removeConnection(env.Connections.Mixpanel, connectionName)
	case "amplitude":
		env.Connections.Amplitude = removeConnection(env.Connections.Amplitude, connectionName)
	case "fastspring":
		env.Connections.Fastspring = removeConnection(env.Connections.Fastspring, connectionName)
	case "twocheckout":
		env.Connections.TwoCheckout = removeConnection(env.Connections.TwoCheckout, connectionName)
	case "payrails":
		env.Connections.Payrails = removeConnection(env.Connections.Payrails, connectionName)
	case "pinterest":
		env.Connections.Pinterest = removeConnection(env.Connections.Pinterest, connectionName)
	case "trino":
		env.Connections.Trino = removeConnection(env.Connections.Trino, connectionName)
	case "starrocks":
		env.Connections.StarRocks = removeConnection(env.Connections.StarRocks, connectionName)
	case "dremio":
		env.Connections.Dremio = removeConnection(env.Connections.Dremio, connectionName)
	case "sail":
		env.Connections.Sail = removeConnection(env.Connections.Sail, connectionName)
	case "spark":
		env.Connections.Spark = removeConnection(env.Connections.Spark, connectionName)
	case "trustpilot":
		env.Connections.Trustpilot = removeConnection(env.Connections.Trustpilot, connectionName)
	case "quickbooks":
		env.Connections.QuickBooks = removeConnection(env.Connections.QuickBooks, connectionName)
	case "wise":
		env.Connections.Wise = removeConnection(env.Connections.Wise, connectionName)
	case "wistia":
		env.Connections.Wistia = removeConnection(env.Connections.Wistia, connectionName)
	case "zoom":
		env.Connections.Zoom = removeConnection(env.Connections.Zoom, connectionName)
	case "emr_serverless":
		env.Connections.EMRServerless = removeConnection(env.Connections.EMRServerless, connectionName)
	case "dataproc_serverless":
		env.Connections.DataprocServerless = removeConnection(env.Connections.DataprocServerless, connectionName)
	case "googleanalytics":
		env.Connections.GoogleAnalytics = removeConnection(env.Connections.GoogleAnalytics, connectionName)
	case "gsc":
		env.Connections.GSC = removeConnection(env.Connections.GSC, connectionName)
	case "applovin":
		env.Connections.AppLovin = removeConnection(env.Connections.AppLovin, connectionName)
	case "sklik":
		env.Connections.Sklik = removeConnection(env.Connections.Sklik, connectionName)
	case "sumble":
		env.Connections.Sumble = removeConnection(env.Connections.Sumble, connectionName)
	case "twenty":
		env.Connections.Twenty = removeConnection(env.Connections.Twenty, connectionName)
	case "abraflexi":
		env.Connections.AbraFlexi = removeConnection(env.Connections.AbraFlexi, connectionName)
	case "exchangeratesapi":
		env.Connections.ExchangeRatesAPI = removeConnection(env.Connections.ExchangeRatesAPI, connectionName)
	case "fakturoid":
		env.Connections.Fakturoid = removeConnection(env.Connections.Fakturoid, connectionName)
	case "lumify":
		env.Connections.Lumify = removeConnection(env.Connections.Lumify, connectionName)
	case "bamboohr":
		env.Connections.BambooHR = removeConnection(env.Connections.BambooHR, connectionName)
	case "satismeter":
		env.Connections.SatisMeter = removeConnection(env.Connections.SatisMeter, connectionName)
	case "deel":
		env.Connections.Deel = removeConnection(env.Connections.Deel, connectionName)
	case "freshdesk":
		env.Connections.Freshdesk = removeConnection(env.Connections.Freshdesk, connectionName)
	case "okta":
		env.Connections.Okta = removeConnection(env.Connections.Okta, connectionName)
	case "frankfurter":
		env.Connections.Frankfurter = removeConnection(env.Connections.Frankfurter, connectionName)
	case "salesforce":
		env.Connections.Salesforce = removeConnection(env.Connections.Salesforce, connectionName)
	case "sqlite":
		env.Connections.SQLite = removeConnection(env.Connections.SQLite, connectionName)
	case "db2":
		env.Connections.DB2 = removeConnection(env.Connections.DB2, connectionName)
	case "oracle":
		env.Connections.Oracle = removeConnection(env.Connections.Oracle, connectionName)
	case "phantombuster":
		env.Connections.Phantombuster = removeConnection(env.Connections.Phantombuster, connectionName)
	case "elasticsearch":
		env.Connections.Elasticsearch = removeConnection(env.Connections.Elasticsearch, connectionName)
	case "spanner":
		env.Connections.Spanner = removeConnection(env.Connections.Spanner, connectionName)
	case "solidgate":
		env.Connections.Solidgate = removeConnection(env.Connections.Solidgate, connectionName)
	case "square":
		env.Connections.Square = removeConnection(env.Connections.Square, connectionName)
	case "smartsheet":
		env.Connections.Smartsheet = removeConnection(env.Connections.Smartsheet, connectionName)
	case "attio":
		env.Connections.Attio = removeConnection(env.Connections.Attio, connectionName)
	case "sftp":
		env.Connections.Sftp = removeConnection(env.Connections.Sftp, connectionName)
	case "isoc_pulse":
		env.Connections.ISOCPulse = removeConnection(env.Connections.ISOCPulse, connectionName)
	case "influxdb":
		env.Connections.InfluxDB = removeConnection(env.Connections.InfluxDB, connectionName)
	case "tableau":
		env.Connections.Tableau = removeConnection(env.Connections.Tableau, connectionName)
	case "quicksight":
		env.Connections.QuickSight = removeConnection(env.Connections.QuickSight, connectionName)
	case "fluxx":
		env.Connections.Fluxx = removeConnection(env.Connections.Fluxx, connectionName)
	case "fundraiseup":
		env.Connections.FundraiseUp = removeConnection(env.Connections.FundraiseUp, connectionName)
	case "fireflies":
		env.Connections.Fireflies = removeConnection(env.Connections.Fireflies, connectionName)
	case "trello":
		env.Connections.Trello = removeConnection(env.Connections.Trello, connectionName)
	case "plusvibeai":
		env.Connections.PlusVibeAI = removeConnection(env.Connections.PlusVibeAI, connectionName)
	case "bruin":
		env.Connections.BruinCloud = removeConnection(env.Connections.BruinCloud, connectionName)
	case "primer":
		env.Connections.Primer = removeConnection(env.Connections.Primer, connectionName)
	case "indeed":
		env.Connections.Indeed = removeConnection(env.Connections.Indeed, connectionName)
	case "customerio":
		env.Connections.CustomerIo = removeConnection(env.Connections.CustomerIo, connectionName)
	case "clevertap":
		env.Connections.CleverTap = removeConnection(env.Connections.CleverTap, connectionName)
	case "sendgrid":
		env.Connections.Sendgrid = removeConnection(env.Connections.Sendgrid, connectionName)
	case "twilio":
		env.Connections.Twilio = removeConnection(env.Connections.Twilio, connectionName)
	case "braze":
		env.Connections.Braze = removeConnection(env.Connections.Braze, connectionName)
	case "espn":
		env.Connections.Espn = removeConnection(env.Connections.Espn, connectionName)
	case "apifootball":
		env.Connections.APIFootball = removeConnection(env.Connections.APIFootball, connectionName)
	case "footballdata":
		env.Connections.FootballData = removeConnection(env.Connections.FootballData, connectionName)
	case "balldontlie":
		env.Connections.BallDontLie = removeConnection(env.Connections.BallDontLie, connectionName)
	case "vertica":
		env.Connections.Vertica = removeConnection(env.Connections.Vertica, connectionName)
	case "surveymonkey":
		env.Connections.SurveyMonkey = removeConnection(env.Connections.SurveyMonkey, connectionName)
	case "typeform":
		env.Connections.Typeform = removeConnection(env.Connections.Typeform, connectionName)
	case "dune":
		env.Connections.Dune = removeConnection(env.Connections.Dune, connectionName)
	case "odoo":
		env.Connections.Odoo = removeConnection(env.Connections.Odoo, connectionName)
	case "privatus":
		env.Connections.Privatus = removeConnection(env.Connections.Privatus, connectionName)
	case "peeringdb":
		env.Connections.PeeringDB = removeConnection(env.Connections.PeeringDB, connectionName)
	case "brevo":
		env.Connections.Brevo = removeConnection(env.Connections.Brevo, connectionName)
	case "taskade":
		env.Connections.Taskade = removeConnection(env.Connections.Taskade, connectionName)
	case "iggy":
		env.Connections.Iggy = removeConnection(env.Connections.Iggy, connectionName)
	case "concur":
		env.Connections.Concur = removeConnection(env.Connections.Concur, connectionName)
	case "vitally":
		env.Connections.Vitally = removeConnection(env.Connections.Vitally, connectionName)
	case "gong":
		env.Connections.Gong = removeConnection(env.Connections.Gong, connectionName)
	case "outreach":
		env.Connections.Outreach = removeConnection(env.Connections.Outreach, connectionName)
	case "confluence":
		env.Connections.Confluence = removeConnection(env.Connections.Confluence, connectionName)
	case "sageintacct":
		env.Connections.SageIntacct = removeConnection(env.Connections.SageIntacct, connectionName)
	case "avalara":
		env.Connections.Avalara = removeConnection(env.Connections.Avalara, connectionName)
	case "11x":
		env.Connections.ElevenX = removeConnection(env.Connections.ElevenX, connectionName)
	case "pitchapi":
		env.Connections.PitchAPI = removeConnection(env.Connections.PitchAPI, connectionName)
	case "breezyhr":
		env.Connections.BreezyHR = removeConnection(env.Connections.BreezyHR, connectionName)
	case "couchbase":
		env.Connections.Couchbase = removeConnection(env.Connections.Couchbase, connectionName)
	case "cursor":
		env.Connections.Cursor = removeConnection(env.Connections.Cursor, connectionName)
	case "allium":
		env.Connections.Allium = removeConnection(env.Connections.Allium, connectionName)
	case "socrata":
		env.Connections.Socrata = removeConnection(env.Connections.Socrata, connectionName)
	case "revenuecat":
		env.Connections.RevenueCat = removeConnection(env.Connections.RevenueCat, connectionName)
	default:
		return fmt.Errorf("unsupported connection type: %s", connType)
	}

	// Update the environment in the config
	c.Environments[environmentName] = env
	if environmentName == c.SelectedEnvironmentName {
		c.SelectedEnvironment = &env
		c.SelectedEnvironment.Connections.buildConnectionKeyMap()
	}

	delete(env.Connections.typeNameMap, connectionName)

	return nil
}

type Named interface {
	GetName() string
}

type ConcurrencyLimitedConnection interface {
	GetName() string
	GetMaxConcurrentAssets() *int
}

func (c *Connections) ConnectionConcurrencyLimits() (map[string]int, error) {
	limits := make(map[string]int)
	if c == nil {
		return limits, nil
	}

	connections := reflect.ValueOf(c).Elem()
	connectionsType := connections.Type()
	for i := range connectionsType.NumField() {
		field := connections.Field(i)
		if field.Type().Kind() != reflect.Slice {
			continue
		}

		for i := range field.Len() {
			fieldItem := field.Index(i)
			connection, ok := fieldItem.Interface().(ConcurrencyLimitedConnection)
			if !ok && fieldItem.CanAddr() {
				connection, ok = fieldItem.Addr().Interface().(ConcurrencyLimitedConnection)
			}
			if !ok {
				continue
			}

			limit := connection.GetMaxConcurrentAssets()
			if limit == nil {
				continue
			}
			if connection.GetName() == "" {
				return nil, fmt.Errorf("connection with empty name has max_concurrent_assets %d", *limit)
			}
			if err := validateMaxConcurrentAssetsLimit(*limit); err != nil {
				return nil, fmt.Errorf("connection %q has max_concurrent_assets %d, must be greater than 0", connection.GetName(), *limit)
			}

			limits[connection.GetName()] = *limit
		}
	}

	return limits, nil
}

func removeConnection[T interface{ GetName() string }](connections []T, name string) []T {
	for i, conn := range connections {
		if conn.GetName() == name {
			return append(connections[:i], connections[i+1:]...)
		}
	}
	return connections
}

func mergeConnectionList[T interface{ GetName() string }](existing *[]T, newConnections []T) {
	if newConnections == nil {
		return
	}
	existingNames := make(map[string]bool)
	for _, conn := range *existing {
		existingNames[conn.GetName()] = true
	}

	for _, conn := range newConnections {
		if !existingNames[conn.GetName()] {
			*existing = append(*existing, conn)
		}
	}
}

// MergeFrom implements ConnectionMerger interface.
func (c *Connections) MergeFrom(source *Connections) error {
	if source == nil {
		return errors.New("source connections cannot be nil")
	}

	if c.typeNameMap == nil {
		c.buildConnectionKeyMap()
	}

	mergeConnectionList(&c.AwsConnection, source.AwsConnection)
	mergeConnectionList(&c.AthenaConnection, source.AthenaConnection)
	mergeConnectionList(&c.GoogleCloudPlatform, source.GoogleCloudPlatform)
	mergeConnectionList(&c.Snowflake, source.Snowflake)
	mergeConnectionList(&c.Postgres, source.Postgres)
	mergeConnectionList(&c.RedShift, source.RedShift)
	mergeConnectionList(&c.MsSQL, source.MsSQL)
	mergeConnectionList(&c.Databricks, source.Databricks)
	mergeConnectionList(&c.ADLS, source.ADLS)
	mergeConnectionList(&c.AzureBlob, source.AzureBlob)
	mergeConnectionList(&c.Synapse, source.Synapse)
	mergeConnectionList(&c.Fabric, source.Fabric)
	mergeConnectionList(&c.OneLake, source.OneLake)
	mergeConnectionList(&c.Mongo, source.Mongo)
	mergeConnectionList(&c.Cassandra, source.Cassandra)
	mergeConnectionList(&c.Couchbase, source.Couchbase)
	mergeConnectionList(&c.CouchDB, source.CouchDB)
	mergeConnectionList(&c.CrateDB, source.CrateDB)
	mergeConnectionList(&c.CSV, source.CSV)
	mergeConnectionList(&c.Cursor, source.Cursor)
	mergeConnectionList(&c.MongoAtlas, source.MongoAtlas)
	mergeConnectionList(&c.MySQL, source.MySQL)
	mergeConnectionList(&c.Doris, source.Doris)
	mergeConnectionList(&c.Vitess, source.Vitess)
	mergeConnectionList(&c.Planetscale, source.Planetscale)
	mergeConnectionList(&c.Notion, source.Notion)
	mergeConnectionList(&c.Allium, source.Allium)
	mergeConnectionList(&c.HANA, source.HANA)
	mergeConnectionList(&c.Hostaway, source.Hostaway)
	mergeConnectionList(&c.HTTP, source.HTTP)
	mergeConnectionList(&c.Shopify, source.Shopify)
	mergeConnectionList(&c.Gorgias, source.Gorgias)
	mergeConnectionList(&c.G2, source.G2)
	mergeConnectionList(&c.Klaviyo, source.Klaviyo)
	mergeConnectionList(&c.Adjust, source.Adjust)
	mergeConnectionList(&c.Adapty, source.Adapty)
	mergeConnectionList(&c.Anthropic, source.Anthropic)
	mergeConnectionList(&c.OpenAI, source.OpenAI)
	mergeConnectionList(&c.OpenCode, source.OpenCode)
	mergeConnectionList(&c.OpenRouter, source.OpenRouter)
	mergeConnectionList(&c.Google, source.Google)
	mergeConnectionList(&c.Typesafe, source.Typesafe)
	mergeConnectionList(&c.Generic, source.Generic)
	mergeConnectionList(&c.FacebookAds, source.FacebookAds)
	mergeConnectionList(&c.Stripe, source.Stripe)
	mergeConnectionList(&c.Paddle, source.Paddle)
	mergeConnectionList(&c.Chargebee, source.Chargebee)
	mergeConnectionList(&c.Recurly, source.Recurly)
	mergeConnectionList(&c.GitLab, source.GitLab)
	mergeConnectionList(&c.Appsflyer, source.Appsflyer)
	mergeConnectionList(&c.Kafka, source.Kafka)
	mergeConnectionList(&c.RabbitMQ, source.RabbitMQ)
	mergeConnectionList(&c.DuckDB, source.DuckDB)
	mergeConnectionList(&c.MotherDuck, source.MotherDuck)
	mergeConnectionList(&c.ClickHouse, source.ClickHouse)
	mergeConnectionList(&c.Hubspot, source.Hubspot)
	mergeConnectionList(&c.Intercom, source.Intercom)
	mergeConnectionList(&c.GitHub, source.GitHub)
	mergeConnectionList(&c.GoogleSheets, source.GoogleSheets)
	mergeConnectionList(&c.Chess, source.Chess)
	mergeConnectionList(&c.Airtable, source.Airtable)
	mergeConnectionList(&c.Granola, source.Granola)
	mergeConnectionList(&c.Zendesk, source.Zendesk)
	mergeConnectionList(&c.Kalshi, source.Kalshi)
	mergeConnectionList(&c.TikTokAds, source.TikTokAds)
	mergeConnectionList(&c.SnapchatAds, source.SnapchatAds)
	mergeConnectionList(&c.S3, source.S3)
	mergeConnectionList(&c.Slack, source.Slack)
	mergeConnectionList(&c.Socrata, source.Socrata)
	mergeConnectionList(&c.Asana, source.Asana)
	mergeConnectionList(&c.DynamoDB, source.DynamoDB)
	mergeConnectionList(&c.Docebo, source.Docebo)
	mergeConnectionList(&c.GoogleAds, source.GoogleAds)
	mergeConnectionList(&c.AppStore, source.AppStore)
	mergeConnectionList(&c.AppleAds, source.AppleAds)
	mergeConnectionList(&c.LinkedInAds, source.LinkedInAds)
	mergeConnectionList(&c.RedditAds, source.RedditAds)
	mergeConnectionList(&c.Cloudflare, source.Cloudflare)
	mergeConnectionList(&c.CloudflareRadar, source.CloudflareRadar)
	mergeConnectionList(&c.Mailchimp, source.Mailchimp)
	mergeConnectionList(&c.Manifold, source.Manifold)
	mergeConnectionList(&c.RevenueCat, source.RevenueCat)
	mergeConnectionList(&c.Linear, source.Linear)
	mergeConnectionList(&c.GCS, source.GCS)
	mergeConnectionList(&c.Iceberg, source.Iceberg)
	mergeConnectionList(&c.SharePoint, source.SharePoint)
	mergeConnectionList(&c.ApplovinMax, source.ApplovinMax)
	mergeConnectionList(&c.Personio, source.Personio)
	mergeConnectionList(&c.Kinesis, source.Kinesis)
	mergeConnectionList(&c.Pipedrive, source.Pipedrive)
	mergeConnectionList(&c.Polymarket, source.Polymarket)
	mergeConnectionList(&c.Mixpanel, source.Mixpanel)
	mergeConnectionList(&c.Amplitude, source.Amplitude)
	mergeConnectionList(&c.Fastspring, source.Fastspring)
	mergeConnectionList(&c.TwoCheckout, source.TwoCheckout)
	mergeConnectionList(&c.Payrails, source.Payrails)
	mergeConnectionList(&c.Clickup, source.Clickup)
	mergeConnectionList(&c.Jobtread, source.Jobtread)
	mergeConnectionList(&c.Posthog, source.Posthog)
	mergeConnectionList(&c.Pinterest, source.Pinterest)
	mergeConnectionList(&c.Trustpilot, source.Trustpilot)
	mergeConnectionList(&c.QuickBooks, source.QuickBooks)
	mergeConnectionList(&c.Wise, source.Wise)
	mergeConnectionList(&c.Wistia, source.Wistia)
	mergeConnectionList(&c.Zoom, source.Zoom)
	mergeConnectionList(&c.EMRServerless, source.EMRServerless)
	mergeConnectionList(&c.DataprocServerless, source.DataprocServerless)
	mergeConnectionList(&c.GoogleAnalytics, source.GoogleAnalytics)
	mergeConnectionList(&c.GSC, source.GSC)
	mergeConnectionList(&c.AppLovin, source.AppLovin)
	mergeConnectionList(&c.Sklik, source.Sklik)
	mergeConnectionList(&c.Sumble, source.Sumble)
	mergeConnectionList(&c.Twenty, source.Twenty)
	mergeConnectionList(&c.AbraFlexi, source.AbraFlexi)
	mergeConnectionList(&c.ExchangeRatesAPI, source.ExchangeRatesAPI)
	mergeConnectionList(&c.Fakturoid, source.Fakturoid)
	mergeConnectionList(&c.Lumify, source.Lumify)
	mergeConnectionList(&c.BambooHR, source.BambooHR)
	mergeConnectionList(&c.SatisMeter, source.SatisMeter)
	mergeConnectionList(&c.Deel, source.Deel)
	mergeConnectionList(&c.Frankfurter, source.Frankfurter)
	mergeConnectionList(&c.Salesforce, source.Salesforce)
	mergeConnectionList(&c.SQLite, source.SQLite)
	mergeConnectionList(&c.DB2, source.DB2)
	mergeConnectionList(&c.Oracle, source.Oracle)
	mergeConnectionList(&c.Phantombuster, source.Phantombuster)
	mergeConnectionList(&c.Elasticsearch, source.Elasticsearch)
	mergeConnectionList(&c.Solidgate, source.Solidgate)
	mergeConnectionList(&c.Square, source.Square)
	mergeConnectionList(&c.Spanner, source.Spanner)
	mergeConnectionList(&c.Smartsheet, source.Smartsheet)
	mergeConnectionList(&c.Attio, source.Attio)
	mergeConnectionList(&c.Sftp, source.Sftp)
	mergeConnectionList(&c.ISOCPulse, source.ISOCPulse)
	mergeConnectionList(&c.InfluxDB, source.InfluxDB)
	mergeConnectionList(&c.Tableau, source.Tableau)
	mergeConnectionList(&c.QuickSight, source.QuickSight)
	mergeConnectionList(&c.Trino, source.Trino)
	mergeConnectionList(&c.StarRocks, source.StarRocks)
	mergeConnectionList(&c.Dremio, source.Dremio)
	mergeConnectionList(&c.Sail, source.Sail)
	mergeConnectionList(&c.Spark, source.Spark)
	mergeConnectionList(&c.Fluxx, source.Fluxx)
	mergeConnectionList(&c.Freshdesk, source.Freshdesk)
	mergeConnectionList(&c.Okta, source.Okta)
	mergeConnectionList(&c.FundraiseUp, source.FundraiseUp)
	mergeConnectionList(&c.Fireflies, source.Fireflies)
	mergeConnectionList(&c.Trello, source.Trello)
	mergeConnectionList(&c.Jira, source.Jira)
	mergeConnectionList(&c.Monday, source.Monday)
	mergeConnectionList(&c.PlusVibeAI, source.PlusVibeAI)
	mergeConnectionList(&c.BruinCloud, source.BruinCloud)
	mergeConnectionList(&c.Primer, source.Primer)
	mergeConnectionList(&c.Indeed, source.Indeed)
	mergeConnectionList(&c.CustomerIo, source.CustomerIo)
	mergeConnectionList(&c.CleverTap, source.CleverTap)
	mergeConnectionList(&c.Sendgrid, source.Sendgrid)
	mergeConnectionList(&c.Twilio, source.Twilio)
	mergeConnectionList(&c.Braze, source.Braze)
	mergeConnectionList(&c.Espn, source.Espn)
	mergeConnectionList(&c.APIFootball, source.APIFootball)
	mergeConnectionList(&c.FootballData, source.FootballData)
	mergeConnectionList(&c.BallDontLie, source.BallDontLie)
	mergeConnectionList(&c.Vertica, source.Vertica)
	mergeConnectionList(&c.SurveyMonkey, source.SurveyMonkey)
	mergeConnectionList(&c.Typeform, source.Typeform)
	mergeConnectionList(&c.Dune, source.Dune)
	mergeConnectionList(&c.Odoo, source.Odoo)
	mergeConnectionList(&c.Privatus, source.Privatus)
	mergeConnectionList(&c.PeeringDB, source.PeeringDB)
	mergeConnectionList(&c.BreezyHR, source.BreezyHR)
	mergeConnectionList(&c.Brevo, source.Brevo)
	mergeConnectionList(&c.Taskade, source.Taskade)
	mergeConnectionList(&c.Iggy, source.Iggy)
	mergeConnectionList(&c.Concur, source.Concur)
	mergeConnectionList(&c.Vitally, source.Vitally)
	mergeConnectionList(&c.Gong, source.Gong)
	mergeConnectionList(&c.Outreach, source.Outreach)
	mergeConnectionList(&c.Confluence, source.Confluence)
	mergeConnectionList(&c.SageIntacct, source.SageIntacct)
	mergeConnectionList(&c.Avalara, source.Avalara)
	mergeConnectionList(&c.ElevenX, source.ElevenX)
	mergeConnectionList(&c.PitchAPI, source.PitchAPI)
	c.buildConnectionKeyMap()
	return nil
}

func populateAwsConfigAliases(creds map[string]any) map[string]any {
	creds = maps.Clone(creds)

	if creds["access_key"] == nil {
		creds["access_key"] = creds["aws_access_key_id"]
	}
	if creds["secret_key"] == nil {
		creds["secret_key"] = creds["aws_secret_access_key"]
	}

	return creds
}

// AddEnvironment adds a new environment to the configuration.
// If an environment with the given name already exists an error is returned.
// The schemaPrefix argument is optional and can be left empty.
func (c *Config) AddEnvironment(name, schemaPrefix string) error {
	if name == "" {
		return errors.New("environment name cannot be empty")
	}

	if c.Environments == nil {
		c.Environments = make(map[string]Environment)
	}

	if _, exists := c.Environments[name]; exists {
		return fmt.Errorf("environment '%s' already exists", name)
	}

	env := Environment{
		Connections:  &Connections{},
		SchemaPrefix: schemaPrefix,
	}

	c.Environments[name] = env

	return nil
}

// UpdateEnvironment updates an existing environment in the configuration.
// If the environment does not exist, an error is returned.
func (c *Config) UpdateEnvironment(oldName, newName, schemaPrefix string) error {
	if oldName == "" {
		return errors.New("old environment name cannot be empty")
	}
	if newName == "" {
		return errors.New("new environment name cannot be empty")
	}

	if c.Environments == nil {
		return fmt.Errorf("environment '%s' does not exist", oldName)
	}

	env, exists := c.Environments[oldName]
	if !exists {
		return fmt.Errorf("environment '%s' does not exist", oldName)
	}

	// Check if new name already exists (unless it's the same as old name)
	if oldName != newName {
		if _, exists := c.Environments[newName]; exists {
			return fmt.Errorf("environment '%s' already exists", newName)
		}
	}

	// Update schema prefix if provided
	if schemaPrefix != "" {
		env.SchemaPrefix = schemaPrefix
	}

	// If renaming environment
	if oldName != newName {
		// Add with new name
		c.Environments[newName] = env
		// Remove old name
		delete(c.Environments, oldName)
		c.renameEnvironmentEdits(oldName, newName)

		// Update selected environment if it was the one being renamed
		if c.SelectedEnvironmentName == oldName {
			c.SelectedEnvironmentName = newName
		}

		// Update default environment if it was the one being renamed
		if c.DefaultEnvironmentName == oldName {
			c.DefaultEnvironmentName = newName
		}
	} else {
		// Just update the existing environment
		c.Environments[oldName] = env
	}

	return nil
}

// DeleteEnvironment removes an environment from the configuration.
// If the environment does not exist, an error is returned.
func (c *Config) DeleteEnvironment(name string) error {
	if name == "" {
		return errors.New("environment name cannot be empty")
	}

	if c.Environments == nil {
		return fmt.Errorf("environment '%s' does not exist", name)
	}

	if _, exists := c.Environments[name]; !exists {
		return fmt.Errorf("environment '%s' does not exist", name)
	}

	// Don't allow deletion of the last environment
	if len(c.Environments) == 1 {
		return errors.New("cannot delete the last environment")
	}

	delete(c.Environments, name)

	// If deleting the selected environment, select the first available one
	if c.SelectedEnvironmentName == name {
		for envName := range c.Environments {
			err := c.SelectEnvironment(envName)
			if err == nil {
				c.SelectedEnvironmentName = envName
				break
			}
		}
	}

	// If deleting the default environment, set default to the first available one
	if c.DefaultEnvironmentName == name {
		for envName := range c.Environments {
			c.DefaultEnvironmentName = envName
			break
		}
	}

	return nil
}

// EnvironmentExists checks if an environment exists in the configuration.
func (c *Config) EnvironmentExists(name string) bool {
	if c.Environments == nil {
		return false
	}
	_, exists := c.Environments[name]
	return exists
}

// CloneEnvironment creates a copy of an existing environment with a new name.
// If the source environment does not exist or the target name already exists, an error is returned.
// The schemaPrefix argument is optional and will override the source environment's schema prefix if provided.
func (c *Config) CloneEnvironment(sourceName, targetName, schemaPrefix string) error {
	if sourceName == "" {
		return errors.New("source environment name cannot be empty")
	}
	if targetName == "" {
		return errors.New("target environment name cannot be empty")
	}

	if c.Environments == nil {
		return fmt.Errorf("environment '%s' does not exist", sourceName)
	}

	sourceEnv, exists := c.Environments[sourceName]
	if !exists {
		return fmt.Errorf("environment '%s' does not exist", sourceName)
	}

	if _, exists := c.Environments[targetName]; exists {
		return fmt.Errorf("environment '%s' already exists", targetName)
	}

	// Create a new environment by copying the source
	targetEnv := Environment{
		Connections:  &Connections{},
		SchemaPrefix: sourceEnv.SchemaPrefix,
		TablePrefix:  sourceEnv.TablePrefix,
	}

	// Override schema prefix if provided
	if schemaPrefix != "" {
		targetEnv.SchemaPrefix = schemaPrefix
	}

	// Copy all connections from source to target
	if sourceEnv.Connections != nil {
		err := targetEnv.Connections.MergeFrom(sourceEnv.Connections)
		if err != nil {
			return fmt.Errorf("failed to copy connections: %w", err)
		}
	}

	c.Environments[targetName] = targetEnv
	c.copyEnvironmentEdits(sourceName, targetName)

	return nil
}
