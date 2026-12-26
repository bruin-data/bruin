package config

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/invopop/jsonschema"
	"golang.org/x/oauth2/google"
	"gopkg.in/yaml.v3"
)

type ConnectionMetadata struct {
	Name                string `yaml:"name,omitempty" json:"name" mapstructure:"name"`
	MaxConcurrentAssets *int   `yaml:"max_concurrent_assets,omitempty" json:"max_concurrent_assets,omitempty" mapstructure:"max_concurrent_assets"`
	ExternalVaultLink   `yaml:",inline" mapstructure:",squash"`
}

func (c ConnectionMetadata) GetName() string {
	return c.Name
}

type ExternalVaultLink struct {
	ExternalVault string `yaml:"bruin_external_vault,omitempty" json:"bruin_external_vault,omitempty" mapstructure:"bruin_external_vault"`
}

func (l ExternalVaultLink) GetExternalVault() string {
	return l.ExternalVault
}

func (c ConnectionMetadata) GetMaxConcurrentAssets() *int {
	return c.MaxConcurrentAssets
}

// CloudRouting is embedded by database/warehouse connection types to opt a
// connection into running its queries through the Bruin Cloud query service
// instead of connecting locally. It is intentionally kept off non-database
// connection types (e.g. ingestion sources), where it has no meaning.
type CloudRouting struct {
	UseCloud bool `yaml:"use_cloud,omitempty" json:"use_cloud,omitempty" mapstructure:"use_cloud"`
}

// IsCloud reports whether this connection runs its queries through Bruin Cloud
// instead of connecting locally.
func (c CloudRouting) IsCloud() bool {
	return c.UseCloud
}

func addConnectionMetadataToMap(metadata ConnectionMetadata, m map[string]interface{}) {
	if metadata.Name != "" {
		m["name"] = metadata.Name
	}
	if metadata.MaxConcurrentAssets != nil {
		m["max_concurrent_assets"] = *metadata.MaxConcurrentAssets
	}
	if metadata.ExternalVault != "" {
		m["bruin_external_vault"] = metadata.ExternalVault
	}
}

func appendConnectionMetadataYAML(node *yaml.Node, metadata ConnectionMetadata) {
	if metadata.Name != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "name"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: metadata.Name},
		)
	}
	if metadata.MaxConcurrentAssets != nil {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "max_concurrent_assets"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: strconv.Itoa(*metadata.MaxConcurrentAssets)},
		)
	}
	if metadata.ExternalVault != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "bruin_external_vault"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: metadata.ExternalVault},
		)
	}
}

type AwsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessKey          string `yaml:"access_key,omitempty" json:"access_key" mapstructure:"access_key" sensitive:"true"`
	SecretKey          string `yaml:"secret_key,omitempty" json:"secret_key" mapstructure:"secret_key" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region" mapstructure:"region"`
}

func (c AwsConnection) GetName() string {
	return c.Name
}

type GoogleCloudPlatformConnection struct { //nolint:recvcheck
	ConnectionMetadata               `yaml:",inline" mapstructure:",squash"`
	CloudRouting                     `yaml:",inline" mapstructure:",squash"`
	ServiceAccountJSON               string   `yaml:"service_account_json,omitempty" json:"service_account_json,omitempty" mapstructure:"service_account_json" sensitive:"true"`
	ServiceAccountFile               string   `yaml:"service_account_file,omitempty" json:"service_account_file,omitempty" mapstructure:"service_account_file" sensitive_file:"true"`
	AccessToken                      string   `yaml:"access_token,omitempty" json:"access_token,omitempty" mapstructure:"access_token" sensitive:"true"`
	ProjectID                        string   `yaml:"project_id,omitempty" json:"project_id" mapstructure:"project_id"`
	Location                         string   `yaml:"location,omitempty" json:"location,omitempty" mapstructure:"location"`
	UseApplicationDefaultCredentials bool     `yaml:"use_application_default_credentials,omitempty" json:"use_application_default_credentials,omitempty" mapstructure:"use_application_default_credentials"`
	MaxBillableBytes                 *int64   `yaml:"max_billable_bytes,omitempty" json:"max_billable_bytes,omitempty" mapstructure:"max_billable_bytes"`
	MaxQueryCost                     *float64 `yaml:"max_query_cost,omitempty" json:"max_query_cost,omitempty" mapstructure:"max_query_cost"`
	MaxBillableBytesSoft             *int64   `yaml:"max_billable_bytes_soft,omitempty" json:"max_billable_bytes_soft,omitempty" mapstructure:"max_billable_bytes_soft"`
	MaxQueryCostSoft                 *float64 `yaml:"max_query_cost_soft,omitempty" json:"max_query_cost_soft,omitempty" mapstructure:"max_query_cost_soft"`
	ReadOnly                         bool     `yaml:"read_only,omitempty" json:"read_only,omitempty" mapstructure:"read_only"`
	StorageURI                       string   `yaml:"storage_uri,omitempty" json:"storage_uri,omitempty" mapstructure:"storage_uri"`
	ReadAPI                          string   `yaml:"read_api,omitempty" json:"read_api,omitempty" mapstructure:"read_api"`
	rawCredentials                   *google.Credentials
}

func (c GoogleCloudPlatformConnection) GetName() string {
	return c.Name
}

func (c GoogleCloudPlatformConnection) MarshalYAML() (interface{}, error) {
	m := make(map[string]interface{})

	addConnectionMetadataToMap(c.ConnectionMetadata, m)
	if c.ProjectID != "" {
		m["project_id"] = c.ProjectID
	}
	if c.Location != "" {
		m["location"] = c.Location
	}

	if c.UseApplicationDefaultCredentials {
		m["use_application_default_credentials"] = c.UseApplicationDefaultCredentials
	}
	if c.ReadOnly {
		m["read_only"] = true
	}
	if c.UseCloud {
		m["use_cloud"] = true
	}
	if c.MaxBillableBytes != nil {
		m["max_billable_bytes"] = *c.MaxBillableBytes
	}
	if c.MaxQueryCost != nil {
		m["max_query_cost"] = *c.MaxQueryCost
	}
	if c.MaxBillableBytesSoft != nil {
		m["max_billable_bytes_soft"] = *c.MaxBillableBytesSoft
	}
	if c.MaxQueryCostSoft != nil {
		m["max_query_cost_soft"] = *c.MaxQueryCostSoft
	}
	if c.StorageURI != "" {
		m["storage_uri"] = c.StorageURI
	}
	if c.ReadAPI != "" {
		m["read_api"] = c.ReadAPI
	}

	// Include only one of ServiceAccountJSON or ServiceAccountFile, whichever is not empty
	if c.ServiceAccountFile != "" {
		m["service_account_file"] = c.ServiceAccountFile
	} else if c.ServiceAccountJSON != "" {
		m["service_account_json"] = c.ServiceAccountJSON
	}
	if c.AccessToken != "" {
		m["access_token"] = c.AccessToken
	}
	return m, nil
}

func (c *GoogleCloudPlatformConnection) SetCredentials(cred *google.Credentials) {
	c.rawCredentials = cred
}

func (c *GoogleCloudPlatformConnection) GetCredentials() *google.Credentials {
	return c.rawCredentials
}

func (c GoogleCloudPlatformConnection) MarshalJSON() ([]byte, error) {
	if c.ServiceAccountJSON == "" && c.ServiceAccountFile != "" {
		contents, err := os.ReadFile(c.ServiceAccountFile)
		if err != nil {
			return []byte{}, err
		}

		c.ServiceAccountJSON = string(contents)
	}

	payload := map[string]interface{}{
		"service_account_json":                c.ServiceAccountJSON,
		"service_account_file":                c.ServiceAccountFile,
		"project_id":                          c.ProjectID,
		"location":                            c.Location,
		"use_application_default_credentials": strconv.FormatBool(c.UseApplicationDefaultCredentials),
	}
	if c.AccessToken != "" {
		payload["access_token"] = c.AccessToken
	}
	if c.ReadOnly {
		payload["read_only"] = true
	}
	if c.UseCloud {
		payload["use_cloud"] = true
	}
	addConnectionMetadataToMap(c.ConnectionMetadata, payload)
	if c.MaxBillableBytes != nil {
		payload["max_billable_bytes"] = *c.MaxBillableBytes
	}
	if c.MaxQueryCost != nil {
		payload["max_query_cost"] = *c.MaxQueryCost
	}
	if c.MaxBillableBytesSoft != nil {
		payload["max_billable_bytes_soft"] = *c.MaxBillableBytesSoft
	}
	if c.MaxQueryCostSoft != nil {
		payload["max_query_cost_soft"] = *c.MaxQueryCostSoft
	}
	if c.StorageURI != "" {
		payload["storage_uri"] = c.StorageURI
	}
	if c.ReadAPI != "" {
		payload["read_api"] = c.ReadAPI
	}

	return json.Marshal(payload)
}

type AthenaConnection struct { //nolint:recvcheck
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	AccessKey          string `yaml:"access_key_id,omitempty" json:"access_key_id,omitempty" mapstructure:"access_key_id" sensitive:"true"`
	SecretKey          string `yaml:"secret_access_key,omitempty" json:"secret_access_key,omitempty" mapstructure:"secret_access_key" sensitive:"true"`
	SessionToken       string `yaml:"session_token,omitempty" json:"session_token,omitempty" mapstructure:"session_token" sensitive:"true"`
	QueryResultsPath   string `yaml:"query_results_path,omitempty" json:"query_results_path" mapstructure:"query_results_path"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
	Database           string `yaml:"database,omitempty" json:"database,omitempty" mapstructure:"database"`
	Workgroup          string `yaml:"workgroup,omitempty" json:"workgroup,omitempty" mapstructure:"workgroup"`
	Profile            string `yaml:"profile,omitempty" json:"profile,omitempty" mapstructure:"profile"`
	EndpointURL        string `yaml:"endpoint_url,omitempty" json:"endpoint_url,omitempty" mapstructure:"endpoint_url"`

	regionSetFromProfile bool
}

// JSONSchemaExtend requires either static access keys or a named profile, so an
// Athena connection can never be defined without any AWS credentials while still
// allowing profile-based auth (which supplies no access keys).
func (AthenaConnection) JSONSchemaExtend(s *jsonschema.Schema) {
	s.AnyOf = []*jsonschema.Schema{
		{Required: []string{"access_key_id", "secret_access_key"}},
		{Required: []string{"profile"}},
	}
}

func (c AthenaConnection) GetName() string {
	return c.Name
}

func (c *AthenaConnection) LoadCredentialsFromProfile(ctx context.Context) error {
	cfg, err := config.LoadDefaultConfig(
		ctx,
		config.WithSharedConfigProfile(c.Profile),
	)
	if err != nil {
		return fmt.Errorf("failed to load AWS credentials from profile %s: %w", c.Profile, err)
	}
	creds, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return fmt.Errorf("failed to retrieve AWS credentials: %w", err)
	}

	c.AccessKey = creds.AccessKeyID
	c.SecretKey = creds.SecretAccessKey
	c.SessionToken = creds.SessionToken

	if c.Region == "" {
		c.Region = cfg.Region
		c.regionSetFromProfile = true
	}

	return nil
}

func (c AthenaConnection) MarshalYAML() (interface{}, error) {
	m := make(map[string]interface{})

	addConnectionMetadataToMap(c.ConnectionMetadata, m)
	if c.UseCloud {
		m["use_cloud"] = true
	}

	if c.QueryResultsPath != "" {
		m["query_results_path"] = c.QueryResultsPath
	}

	if c.Database != "" {
		m["database"] = c.Database
	}

	if c.Workgroup != "" {
		m["workgroup"] = c.Workgroup
	}

	if c.Region != "" && !c.regionSetFromProfile {
		m["region"] = c.Region
	}

	if c.EndpointURL != "" {
		m["endpoint_url"] = c.EndpointURL
	}

	if c.Profile != "" {
		m["profile"] = c.Profile
		return m, nil
	}

	if c.AccessKey != "" {
		m["access_key_id"] = c.AccessKey
	}

	if c.SecretKey != "" {
		m["secret_access_key"] = c.SecretKey
	}

	if c.SessionToken != "" {
		m["session_token"] = c.SessionToken
	}

	return m, nil
}

type SynapseConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty"     json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty"     json:"port" mapstructure:"port" jsonschema:"default=1433"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	Options            string `yaml:"options,omitempty"  json:"options,omitempty" mapstructure:"options"`
}

func (c SynapseConnection) GetName() string {
	return c.Name
}

type FabricConnection struct {
	ConnectionMetadata        `yaml:",inline" mapstructure:",squash"`
	CloudRouting              `yaml:",inline" mapstructure:",squash"`
	Host                      string                 `yaml:"host,omitempty"     json:"host" mapstructure:"host"`
	Port                      int                    `yaml:"port,omitempty"     json:"port" mapstructure:"port" jsonschema:"default=1433"`
	Database                  string                 `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	Username                  string                 `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	Password                  string                 `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" sensitive:"true"`
	Options                   string                 `yaml:"options,omitempty"  json:"options,omitempty" mapstructure:"options"`
	UseAzureDefaultCredential bool                   `yaml:"use_azure_default_credential,omitempty" json:"use_azure_default_credential,omitempty" mapstructure:"use_azure_default_credential"`
	ClientID                  string                 `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret              string                 `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
	TenantID                  string                 `yaml:"tenant_id,omitempty" json:"tenant_id,omitempty" mapstructure:"tenant_id"`
	Lakehouse                 *FabricLakehouseConfig `yaml:"lakehouse,omitempty" json:"lakehouse,omitempty" mapstructure:"lakehouse"`
}

// FabricLakehouseConfig identifies the Lakehouse used by Fabric Spark assets.
// Authentication is inherited from the parent Fabric connection.
type FabricLakehouseConfig struct {
	WorkspaceID string `yaml:"workspace_id,omitempty" json:"workspace_id" mapstructure:"workspace_id"`
	LakehouseID string `yaml:"lakehouse_id,omitempty" json:"lakehouse_id" mapstructure:"lakehouse_id"`
}

func (c FabricConnection) GetName() string {
	return c.Name
}

type OneLakeConnection struct {
	ConnectionMetadata        `yaml:",inline" mapstructure:",squash"`
	WorkspaceName             string `yaml:"workspace_name,omitempty" json:"workspace_name" mapstructure:"workspace_name"`
	LakehouseName             string `yaml:"lakehouse_name,omitempty" json:"lakehouse_name" mapstructure:"lakehouse_name"`
	TenantID                  string `yaml:"tenant_id,omitempty" json:"tenant_id,omitempty" mapstructure:"tenant_id"`
	ClientID                  string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret              string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
	SASToken                  string `yaml:"sas_token,omitempty" json:"sas_token,omitempty" mapstructure:"sas_token" sensitive:"true"`
	UseAzureDefaultCredential bool   `yaml:"use_azure_default_credential,omitempty" json:"use_azure_default_credential,omitempty" mapstructure:"use_azure_default_credential"`
}

func (c OneLakeConnection) GetName() string {
	return c.Name
}

type DatabricksConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Token              string `yaml:"token,omitempty" json:"token,omitempty" mapstructure:"token" jsonschema:"oneof_required=token" sensitive:"true"`
	Path               string `yaml:"path,omitempty"  json:"path" mapstructure:"path"`
	Host               string `yaml:"host,omitempty"  json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty"  json:"port" mapstructure:"port" jsonschema:"default=443"`
	Catalog            string `yaml:"catalog,omitempty"  json:"catalog" mapstructure:"catalog"`
	Schema             string `yaml:"schema,omitempty"  json:"schema" mapstructure:"schema"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id" jsonschema:"oneof_required=oauth"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" jsonschema:"oneof_required=oauth" sensitive:"true"`
}

func (c DatabricksConnection) GetName() string {
	return c.Name
}

type MongoConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty"     json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty"     json:"port" mapstructure:"port" jsonschema:"default=27017"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
}

func (c MongoConnection) GetName() string {
	return c.Name
}

type CouchbaseConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Bucket             string `yaml:"bucket,omitempty" json:"bucket,omitempty" mapstructure:"bucket"`
	SSL                bool   `yaml:"ssl,omitempty" json:"ssl,omitempty" mapstructure:"ssl"`
}

func (c CouchbaseConnection) GetName() string {
	return c.Name
}

type CouchDBConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port"`
	SSL                bool   `yaml:"ssl,omitempty" json:"ssl,omitempty" mapstructure:"ssl"`
}

func (c CouchDBConnection) GetName() string {
	return c.Name
}

type CassandraConnection struct {
	ConnectionMetadata       `yaml:",inline" mapstructure:",squash"`
	Username                 string   `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password                 string   `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host                     string   `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Hosts                    []string `yaml:"hosts,omitempty" json:"hosts,omitempty" mapstructure:"hosts"`
	Port                     int      `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port" jsonschema:"default=9042"`
	Keyspace                 string   `yaml:"keyspace,omitempty" json:"keyspace,omitempty" mapstructure:"keyspace"`
	Consistency              string   `yaml:"consistency,omitempty" json:"consistency,omitempty" mapstructure:"consistency"`
	PageSize                 int      `yaml:"page_size,omitempty" json:"page_size,omitempty" mapstructure:"page_size"`
	Timeout                  string   `yaml:"timeout,omitempty" json:"timeout,omitempty" mapstructure:"timeout"`
	ConnectTimeout           string   `yaml:"connect_timeout,omitempty" json:"connect_timeout,omitempty" mapstructure:"connect_timeout"`
	SSL                      bool     `yaml:"ssl,omitempty" json:"ssl,omitempty" mapstructure:"ssl"`
	DisableInitialHostLookup bool     `yaml:"disable_initial_host_lookup,omitempty" json:"disable_initial_host_lookup,omitempty" mapstructure:"disable_initial_host_lookup"`
}

func (c CassandraConnection) GetName() string {
	return c.Name
}

type CrateDBConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port" jsonschema:"default=5432"`
	SslMode            string `yaml:"ssl_mode,omitempty" json:"ssl_mode,omitempty" mapstructure:"ssl_mode"`
}

func (c CrateDBConnection) GetName() string {
	return c.Name
}

type CSVConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Path               string `yaml:"path,omitempty" json:"path" mapstructure:"path"`
	Encoding           string `yaml:"encoding,omitempty" json:"encoding,omitempty" mapstructure:"encoding"`
	Layout             string `yaml:"layout,omitempty" json:"layout,omitempty" mapstructure:"layout"`
}

func (c CSVConnection) GetName() string {
	return c.Name
}

type CursorConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c CursorConnection) GetName() string {
	return c.Name
}

type MongoAtlasConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
}

func (c MongoAtlasConnection) GetName() string {
	return c.Name
}

type MsSQLConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty"     json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty"     json:"port" mapstructure:"port" jsonschema:"default=1433"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	Options            string `yaml:"options,omitempty"  json:"options,omitempty" mapstructure:"options"`
}

func (c MsSQLConnection) GetName() string {
	return c.Name
}

type MySQLConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty"     json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty"     json:"port" mapstructure:"port" jsonschema:"default=3306"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	Driver             string `yaml:"driver,omitempty" json:"driver,omitempty" mapstructure:"driver"`
	SslCaPath          string `yaml:"ssl_ca_path,omitempty" json:"ssl_ca_path,omitempty" mapstructure:"ssl_ca_path"`
	SslCertPath        string `yaml:"ssl_cert_path,omitempty" json:"ssl_cert_path,omitempty" mapstructure:"ssl_cert_path"`
	SslKeyPath         string `yaml:"ssl_key_path,omitempty" json:"ssl_key_path,omitempty" mapstructure:"ssl_key_path"`
	ReadOnly           bool   `yaml:"read_only,omitempty" json:"read_only,omitempty" mapstructure:"read_only"`
}

func (c MySQLConnection) GetName() string {
	return c.Name
}

type DorisConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port" mapstructure:"port" jsonschema:"default=9030"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	Driver             string `yaml:"driver,omitempty" json:"driver,omitempty" mapstructure:"driver"`
	SslCaPath          string `yaml:"ssl_ca_path,omitempty" json:"ssl_ca_path,omitempty" mapstructure:"ssl_ca_path"`
	SslCertPath        string `yaml:"ssl_cert_path,omitempty" json:"ssl_cert_path,omitempty" mapstructure:"ssl_cert_path"`
	SslKeyPath         string `yaml:"ssl_key_path,omitempty" json:"ssl_key_path,omitempty" mapstructure:"ssl_key_path"`
}

func (c DorisConnection) GetName() string {
	return c.Name
}

// VitessConnection describes a connection to a Vitess cluster via vtgate. Vitess speaks the MySQL
// wire protocol, but ingestr now routes it through its own "vitess" scheme, so it is a dedicated
// connection type rather than a MySQL connection. The grpc_* fields point at vtgate's VStream gRPC
// endpoint and are only needed for change data capture.
type VitessConnection struct {
	Name              string `yaml:"name,omitempty" json:"name" mapstructure:"name"`
	ExternalVaultLink `yaml:",inline" mapstructure:",squash"`
	Username          string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password          string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host              string `yaml:"host,omitempty"     json:"host" mapstructure:"host"`
	Port              int    `yaml:"port,omitempty"     json:"port" mapstructure:"port" jsonschema:"default=15306"`
	Database          string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	GrpcPort          int    `yaml:"grpc_port,omitempty" json:"grpc_port,omitempty" mapstructure:"grpc_port"`
	GrpcHost          string `yaml:"grpc_host,omitempty" json:"grpc_host,omitempty" mapstructure:"grpc_host"`
	GrpcTLS           bool   `yaml:"grpc_tls,omitempty" json:"grpc_tls,omitempty" mapstructure:"grpc_tls"`
	SslCaPath         string `yaml:"ssl_ca_path,omitempty" json:"ssl_ca_path,omitempty" mapstructure:"ssl_ca_path"`
	SslCertPath       string `yaml:"ssl_cert_path,omitempty" json:"ssl_cert_path,omitempty" mapstructure:"ssl_cert_path"`
	SslKeyPath        string `yaml:"ssl_key_path,omitempty" json:"ssl_key_path,omitempty" mapstructure:"ssl_key_path"`
}

func (c VitessConnection) GetName() string {
	return c.Name
}

// PlanetScaleConnection describes a connection to PlanetScale, the managed Vitess platform. It is
// configured under the "planetscale_mysql" connection type (the "_mysql" suffix distinguishes it
// from PlanetScale's Postgres offering). ingestr routes it through its "ps_mysql" scheme (hosted
// psdbconnect API) and enables TLS automatically, so no SSL configuration is required.
type PlanetScaleConnection struct {
	Name              string `yaml:"name,omitempty" json:"name" mapstructure:"name"`
	ExternalVaultLink `yaml:",inline" mapstructure:",squash"`
	Username          string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password          string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host              string `yaml:"host,omitempty"     json:"host" mapstructure:"host"`
	Port              int    `yaml:"port,omitempty"     json:"port" mapstructure:"port" jsonschema:"default=3306"`
	Database          string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
}

func (c PlanetScaleConnection) GetName() string {
	return c.Name
}

type PostgresConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port" mapstructure:"port" jsonschema:"default=5432"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	Schema             string `yaml:"schema,omitempty" json:"schema,omitempty" mapstructure:"schema"`
	PoolMaxConns       int    `yaml:"pool_max_conns,omitempty" json:"pool_max_conns,omitempty" mapstructure:"pool_max_conns" default:"10"`
	SslMode            string `yaml:"ssl_mode,omitempty" json:"ssl_mode,omitempty" mapstructure:"ssl_mode" default:"allow"`
	ReadOnly           bool   `yaml:"read_only,omitempty" json:"read_only,omitempty" mapstructure:"read_only"`
}

func (c PostgresConnection) GetName() string {
	return c.Name
}

type RedshiftConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port" mapstructure:"port" jsonschema:"default=5439"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	Schema             string `yaml:"schema,omitempty" json:"schema" mapstructure:"schema"`
	SslMode            string `yaml:"ssl_mode,omitempty" json:"ssl_mode,omitempty" mapstructure:"ssl_mode" default:"allow"`
	ReadOnly           bool   `yaml:"read_only,omitempty" json:"read_only,omitempty" mapstructure:"read_only"`
}

func (c RedshiftConnection) GetName() string {
	return c.Name
}

type SnowflakeConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Account            string `yaml:"account,omitempty" json:"account" mapstructure:"account"`
	Host               string `yaml:"host,omitempty" json:"host,omitempty" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port"`
	Username           string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password,omitempty" jsonschema:"oneof_required=password" mapstructure:"password" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
	Role               string `yaml:"role,omitempty" json:"role,omitempty" mapstructure:"role"`
	Database           string `yaml:"database,omitempty" json:"database,omitempty" mapstructure:"database"`
	Schema             string `yaml:"schema,omitempty" json:"schema,omitempty" mapstructure:"schema"`
	Warehouse          string `yaml:"warehouse,omitempty" json:"warehouse,omitempty" mapstructure:"warehouse"`
	PrivateKeyPath     string `yaml:"private_key_path,omitempty" json:"private_key_path,omitempty" jsonschema:"oneof_required=private_key_path" mapstructure:"private_key_path" sensitive_file:"true"`
	PrivateKey         string `yaml:"private_key,omitempty" json:"private_key,omitempty" jsonschema:"oneof_required=private_key" mapstructure:"private_key" sensitive:"true"`
	ReadOnly           bool   `yaml:"read_only,omitempty" json:"read_only,omitempty" mapstructure:"read_only"`
	Token              string `yaml:"token,omitempty" json:"token,omitempty" jsonschema:"oneof_required=token" mapstructure:"token" sensitive:"true"`
}

func (c SnowflakeConnection) MarshalJSON() ([]byte, error) {
	if c.PrivateKey != "" && c.PrivateKeyPath != "" {
		fmt.Printf("Warning: Both private_key and private_key_path are set for Snowflake connection '%s'. Using private_key content and ignoring private_key_path.\n", c.Name)
	}

	if c.PrivateKey == "" && c.PrivateKeyPath != "" {
		contents, err := os.ReadFile(c.PrivateKeyPath)
		if err != nil {
			return []byte{}, err
		}

		c.PrivateKey = string(contents)
	}

	payload := map[string]interface{}{
		"account":     c.Account,
		"username":    c.Username,
		"password":    c.Password,
		"region":      c.Region,
		"role":        c.Role,
		"database":    c.Database,
		"schema":      c.Schema,
		"warehouse":   c.Warehouse,
		"private_key": c.PrivateKey,
		"token":       c.Token,
	}
	if c.Host != "" {
		payload["host"] = c.Host
	}
	if c.Port != 0 {
		payload["port"] = c.Port
	}
	if c.ReadOnly {
		payload["read_only"] = true
	}
	if c.UseCloud {
		payload["use_cloud"] = true
	}
	addConnectionMetadataToMap(c.ConnectionMetadata, payload)

	return json.Marshal(payload)
}

func (c SnowflakeConnection) GetName() string {
	return c.Name
}

// MarshalYAML implements custom YAML marshaling for SnowflakeConnection.
// This ensures that the private_key field is written using YAML literal block scalar style (|)
// to preserve newlines in the PEM-formatted private key.
func (c SnowflakeConnection) MarshalYAML() (interface{}, error) {
	node := &yaml.Node{Kind: yaml.MappingNode}

	appendConnectionMetadataYAML(node, c.ConnectionMetadata)
	if c.UseCloud {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "use_cloud"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: "true"},
		)
	}
	if c.Account != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "account"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Account},
		)
	}
	if c.Host != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "host"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Host},
		)
	}
	if c.Port != 0 {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "port"},
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.Itoa(c.Port)},
		)
	}
	if c.Username != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "username"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Username},
		)
	}
	if c.Password != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "password"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Password},
		)
	}
	if c.Region != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "region"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Region},
		)
	}
	if c.Role != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "role"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Role},
		)
	}
	if c.Database != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "database"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Database},
		)
	}
	if c.Schema != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "schema"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Schema},
		)
	}
	if c.Warehouse != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "warehouse"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Warehouse},
		)
	}
	if c.PrivateKeyPath != "" && c.PrivateKey == "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "private_key_path"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.PrivateKeyPath},
		)
	}
	if c.PrivateKey != "" {
		// Normalize the private key to ensure proper PEM format with newlines
		normalizedKey := normalizePrivateKey(c.PrivateKey)

		// Use literal block scalar style (|) for private_key to preserve newlines
		privateKeyNode := &yaml.Node{
			Kind:  yaml.ScalarNode,
			Value: normalizedKey,
			Style: yaml.LiteralStyle,
		}
		// Ensure the private key ends with a newline for proper YAML formatting
		if !strings.HasSuffix(normalizedKey, "\n") {
			privateKeyNode.Value = normalizedKey + "\n"
		}
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "private_key"},
			privateKeyNode,
		)
	}
	if c.Token != "" {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "token"},
			&yaml.Node{Kind: yaml.ScalarNode, Value: c.Token},
		)
	}

	if c.ReadOnly {
		node.Content = append(
			node.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "read_only"},
			&yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: "true"},
		)
	}

	return node, nil
}

// normalizePrivateKey converts a private key that may be on a single line with spaces
// into proper PEM format with newlines between header, content, and footer.
func normalizePrivateKey(key string) string {
	if key == "" {
		return key
	}

	// Replace literal \n with actual newlines
	key = strings.ReplaceAll(key, "\\n", "\n")

	// Normalize line endings
	key = strings.ReplaceAll(key, "\r\n", "\n")
	key = strings.ReplaceAll(key, "\r", "\n")

	// Check if key already has proper newlines (more than one non-empty line)
	lines := strings.Split(key, "\n")
	nonEmptyLines := 0
	for _, line := range lines {
		if strings.TrimSpace(line) != "" {
			nonEmptyLines++
		}
	}

	if nonEmptyLines > 1 {
		// Key already has newlines, just clean it up
		var cleanedLines []string
		for _, line := range lines {
			trimmed := strings.TrimSpace(line)
			if trimmed != "" {
				cleanedLines = append(cleanedLines, trimmed)
			}
		}
		return strings.Join(cleanedLines, "\n")
	}

	// Key is on a single line - need to parse and reconstruct
	// Find BEGIN and END markers
	beginIdx := strings.Index(key, "-----BEGIN")
	endMarkerStart := strings.Index(key, "-----END")

	if beginIdx == -1 || endMarkerStart == -1 {
		return key // Can't parse, return as-is
	}

	// Find the end of the BEGIN marker (after "PRIVATE KEY-----")
	beginMarkerEnd := strings.Index(key[beginIdx:], "-----")
	if beginMarkerEnd == -1 {
		return key
	}
	// Find the second occurrence of "-----" after BEGIN
	afterFirstDashes := beginIdx + beginMarkerEnd + 5
	secondDashesInBegin := strings.Index(key[afterFirstDashes:], "-----")
	if secondDashesInBegin == -1 {
		return key
	}
	headerEnd := afterFirstDashes + secondDashesInBegin + 5

	// Find the end of the END marker
	endMarkerEnd := strings.Index(key[endMarkerStart:], "-----")
	if endMarkerEnd == -1 {
		return key
	}
	afterEndFirstDashes := endMarkerStart + endMarkerEnd + 5
	secondDashesInEnd := strings.Index(key[afterEndFirstDashes:], "-----")
	if secondDashesInEnd == -1 {
		return key
	}
	footerEnd := afterEndFirstDashes + secondDashesInEnd + 5

	header := strings.TrimSpace(key[beginIdx:headerEnd])
	footer := strings.TrimSpace(key[endMarkerStart:footerEnd])
	content := strings.TrimSpace(key[headerEnd:endMarkerStart])

	// Remove all whitespace from content (base64 shouldn't have spaces)
	content = strings.ReplaceAll(content, " ", "")
	content = strings.ReplaceAll(content, "\t", "")

	return header + "\n" + content + "\n" + footer
}

type HANAConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty"     json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty"     json:"port" mapstructure:"port"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
}

func (c HANAConnection) GetName() string {
	return c.Name
}

type HostawayConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c HostawayConnection) GetName() string {
	return c.Name
}

type GorgiasConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Domain             string `yaml:"domain,omitempty" json:"domain" mapstructure:"domain"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Email              string `yaml:"email,omitempty" json:"email" mapstructure:"email"`
}

func (c GorgiasConnection) GetName() string {
	return c.Name
}

type G2Connection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
}

func (c G2Connection) GetName() string {
	return c.Name
}

type KlaviyoConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c KlaviyoConnection) GetName() string {
	return c.Name
}

type AdjustConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c AdjustConnection) GetName() string {
	return c.Name
}

type AdaptyConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	LookbackDays       *int   `yaml:"lookback_days,omitempty" json:"lookback_days,omitempty" mapstructure:"lookback_days"`
	Timezone           string `yaml:"timezone,omitempty" json:"timezone,omitempty" mapstructure:"timezone"`
}

func (c AdaptyConnection) GetName() string {
	return c.Name
}

type AnthropicConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c AnthropicConnection) GetName() string {
	return c.Name
}

func (c AnthropicConnection) GetAPIKey() string {
	return c.APIKey
}

type APIKeyConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c APIKeyConnection) GetAPIKey() string {
	return c.APIKey
}

type FacebookAdsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	AccountID          string `yaml:"account_id,omitempty" json:"account_id" mapstructure:"account_id"`
}

func (c FacebookAdsConnection) GetName() string {
	return c.Name
}

type StripeConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c StripeConnection) GetName() string {
	return c.Name
}

type PaddleConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c PaddleConnection) GetName() string {
	return c.Name
}

type ChargebeeConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Site               string `yaml:"site,omitempty" json:"site" mapstructure:"site"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c ChargebeeConnection) GetName() string {
	return c.Name
}

type RecurlyConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
}

func (c RecurlyConnection) GetName() string {
	return c.Name
}

type GitLabConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c GitLabConnection) GetName() string {
	return c.Name
}

type DuneConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c DuneConnection) GetName() string {
	return c.Name
}

type OdooConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Database           string `yaml:"database,omitempty" json:"database,omitempty" mapstructure:"database"`
	Username           string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	Scheme             string `yaml:"scheme,omitempty" json:"scheme,omitempty" mapstructure:"scheme" jsonschema:"default=https"`
	API                string `yaml:"api,omitempty" json:"api,omitempty" mapstructure:"api" jsonschema:"default=auto"`
	PageSize           int    `yaml:"page_size,omitempty" json:"page_size,omitempty" mapstructure:"page_size" jsonschema:"default=1000"`
}

func (c OdooConnection) GetName() string {
	return c.Name
}

type BreezyHRConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	CompanyID          string `yaml:"company_id,omitempty" json:"company_id" mapstructure:"company_id"`
}

func (c BreezyHRConnection) GetName() string {
	return c.Name
}

type PrivatusConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string   `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	SiteIDs            []string `yaml:"site_ids,omitempty" json:"site_ids,omitempty" mapstructure:"site_ids"`
}

func (c PrivatusConnection) GetName() string {
	return c.Name
}

type PeeringDBConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c PeeringDBConnection) GetName() string {
	return c.Name
}

type BrevoConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c BrevoConnection) GetName() string {
	return c.Name
}

type TaskadeConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c TaskadeConnection) GetName() string {
	return c.Name
}

type IggyConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port" jsonschema:"default=8090"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Stream             string `yaml:"stream,omitempty" json:"stream" mapstructure:"stream"`
	GroupID            string `yaml:"group_id,omitempty" json:"group_id,omitempty" mapstructure:"group_id"`
}

func (c IggyConnection) GetName() string {
	return c.Name
}

type ConcurConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
	RefreshToken       string `yaml:"refresh_token,omitempty" json:"refresh_token,omitempty" mapstructure:"refresh_token" sensitive:"true"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token,omitempty" mapstructure:"access_token" sensitive:"true"`
	Geolocation        string `yaml:"geolocation,omitempty" json:"geolocation,omitempty" mapstructure:"geolocation"`
	Lang               string `yaml:"lang,omitempty" json:"lang,omitempty" mapstructure:"lang"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c ConcurConnection) GetName() string {
	return c.Name
}

type VitallyConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Subdomain          string `yaml:"subdomain,omitempty" json:"subdomain,omitempty" mapstructure:"subdomain"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
}

func (c VitallyConnection) GetName() string {
	return c.Name
}

type GongConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessKey          string `yaml:"access_key,omitempty" json:"access_key,omitempty" mapstructure:"access_key" sensitive:"true"`
	AccessKeySecret    string `yaml:"access_key_secret,omitempty" json:"access_key_secret,omitempty" mapstructure:"access_key_secret" sensitive:"true"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token,omitempty" mapstructure:"access_token" sensitive:"true"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c GongConnection) GetName() string {
	return c.Name
}

type OutreachConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	S2SAppID           string `yaml:"s2s_app_id,omitempty" json:"s2s_app_id,omitempty" mapstructure:"s2s_app_id"`
	InstallID          string `yaml:"install_id,omitempty" json:"install_id,omitempty" mapstructure:"install_id"`
	PrivateKey         string `yaml:"private_key,omitempty" json:"private_key,omitempty" mapstructure:"private_key" sensitive:"true"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
	RefreshToken       string `yaml:"refresh_token,omitempty" json:"refresh_token,omitempty" mapstructure:"refresh_token" sensitive:"true"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token,omitempty" mapstructure:"access_token" sensitive:"true"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
	TokenURL           string `yaml:"token_url,omitempty" json:"token_url,omitempty" mapstructure:"token_url"`
}

func (c OutreachConnection) GetName() string {
	return c.Name
}

type ConfluenceConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Domain             string `yaml:"domain,omitempty" json:"domain,omitempty" mapstructure:"domain"`
	Email              string `yaml:"email,omitempty" json:"email" mapstructure:"email"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
	BodyFormat         string `yaml:"body_format,omitempty" json:"body_format,omitempty" mapstructure:"body_format"`
	CloudID            string `yaml:"cloud_id,omitempty" json:"cloud_id,omitempty" mapstructure:"cloud_id"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c ConfluenceConnection) GetName() string {
	return c.Name
}

type SageIntacctConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
	Username           string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	RefreshToken       string `yaml:"refresh_token,omitempty" json:"refresh_token,omitempty" mapstructure:"refresh_token" sensitive:"true"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token,omitempty" mapstructure:"access_token" sensitive:"true"`
	Entity             string `yaml:"entity,omitempty" json:"entity,omitempty" mapstructure:"entity"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
	TokenURL           string `yaml:"token_url,omitempty" json:"token_url,omitempty" mapstructure:"token_url"`
}

func (c SageIntacctConnection) GetName() string {
	return c.Name
}

type AvalaraConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccountID          string `yaml:"account_id,omitempty" json:"account_id" mapstructure:"account_id"`
	LicenseKey         string `yaml:"license_key,omitempty" json:"license_key" mapstructure:"license_key" sensitive:"true"`
	Environment        string `yaml:"environment,omitempty" json:"environment,omitempty" mapstructure:"environment"`
	HistoryStart       string `yaml:"history_start,omitempty" json:"history_start,omitempty" mapstructure:"history_start"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c AvalaraConnection) GetName() string {
	return c.Name
}

type ElevenXConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	OrgID              string `yaml:"org_id,omitempty" json:"org_id,omitempty" mapstructure:"org_id"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c ElevenXConnection) GetName() string {
	return c.Name
}

type PitchAPIConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Days               *int   `yaml:"days,omitempty" json:"days,omitempty" mapstructure:"days"`
	League             string `yaml:"league,omitempty" json:"league,omitempty" mapstructure:"league"`
	Season             string `yaml:"season,omitempty" json:"season,omitempty" mapstructure:"season"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c PitchAPIConnection) GetName() string {
	return c.Name
}

type GranolaConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c GranolaConnection) GetName() string {
	return c.Name
}

type NotionConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c NotionConnection) GetName() string {
	return c.Name
}

type AlliumConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c AlliumConnection) GetName() string {
	return c.Name
}

type ShopifyConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	URL                string `yaml:"url,omitempty" json:"url" mapstructure:"url"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
}

func (c ShopifyConnection) GetName() string {
	return c.Name
}

type KafkaConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	BootstrapServers   string `yaml:"bootstrap_servers,omitempty" json:"bootstrap_servers" mapstructure:"bootstrap_servers"`
	GroupID            string `yaml:"group_id,omitempty" json:"group_id" mapstructure:"group_id"`
	SecurityProtocol   string `yaml:"security_protocol,omitempty" json:"security_protocol,omitempty" mapstructure:"security_protocol"`
	SaslMechanisms     string `yaml:"sasl_mechanisms,omitempty" json:"sasl_mechanisms,omitempty" mapstructure:"sasl_mechanisms"`
	SaslUsername       string `yaml:"sasl_username,omitempty" json:"sasl_username,omitempty" mapstructure:"sasl_username"`
	SaslPassword       string `yaml:"sasl_password,omitempty" json:"sasl_password,omitempty" mapstructure:"sasl_password" sensitive:"true"`
	BatchSize          string `yaml:"batch_size,omitempty" json:"batch_size,omitempty" mapstructure:"batch_size"`
	BatchTimeout       string `yaml:"batch_timeout,omitempty" json:"batch_timeout,omitempty" mapstructure:"batch_timeout"`
}

func (c KafkaConnection) GetName() string {
	return c.Name
}

type RabbitMQConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Vhost              string `yaml:"vhost,omitempty" json:"vhost,omitempty" mapstructure:"vhost"`
	TLS                bool   `yaml:"tls,omitempty" json:"tls,omitempty" mapstructure:"tls"`
}

func (c RabbitMQConnection) GetName() string {
	return c.Name
}

type AirtableConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	BaseID             string `yaml:"base_id,omitempty" json:"base_id" mapstructure:"base_id"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
}

func (c AirtableConnection) GetName() string {
	return c.Name
}

type DuckDBConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Path               string           `yaml:"path,omitempty" json:"path" mapstructure:"path"`
	ReadOnly           bool             `yaml:"read_only,omitempty" json:"read_only,omitempty" mapstructure:"read_only"`
	Lakehouse          *LakehouseConfig `yaml:"lakehouse,omitempty" json:"lakehouse,omitempty" mapstructure:"lakehouse"`
	Quack              bool             `yaml:"quack,omitempty" json:"quack,omitempty" mapstructure:"quack"`
	Host               string           `yaml:"host,omitempty" json:"host,omitempty" mapstructure:"host"`
	Port               int              `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port"`
	Token              string           `yaml:"token,omitempty" json:"token,omitempty" mapstructure:"token" sensitive:"true"`
	DisableSSL         bool             `yaml:"disable_ssl,omitempty" json:"disable_ssl,omitempty" mapstructure:"disable_ssl"`
	// Resource limits passed to DuckDB as configuration options when the database is opened.
	MemoryLimit            string `yaml:"memory_limit,omitempty" json:"memory_limit,omitempty" mapstructure:"memory_limit"`
	Threads                int    `yaml:"threads,omitempty" json:"threads,omitempty" mapstructure:"threads"`
	TempDirectory          string `yaml:"temp_directory,omitempty" json:"temp_directory,omitempty" mapstructure:"temp_directory"`
	MaxTempDirectorySize   string `yaml:"max_temp_directory_size,omitempty" json:"max_temp_directory_size,omitempty" mapstructure:"max_temp_directory_size"`
	PreserveInsertionOrder *bool  `yaml:"preserve_insertion_order,omitempty" json:"preserve_insertion_order,omitempty" mapstructure:"preserve_insertion_order"`
}

// JSONSchemaExtend requires a local path unless the connection points at a Quack server.
func (DuckDBConnection) JSONSchemaExtend(s *jsonschema.Schema) {
	s.Required = slices.DeleteFunc(s.Required, func(field string) bool { return field == "path" })
	s.AnyOf = []*jsonschema.Schema{
		{Required: []string{"path"}},
		{Required: []string{"quack", "host", "token"}},
	}
}

func (d DuckDBConnection) GetName() string {
	return d.Name
}

type MotherduckConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Token              string `yaml:"token,omitempty" json:"token" mapstructure:"token" sensitive:"true"`
	Database           string `yaml:"database,omitempty" json:"database,omitempty" mapstructure:"database"`
	ReadOnly           bool   `yaml:"read_only,omitempty" json:"read_only,omitempty" mapstructure:"read_only"`
}

func (m MotherduckConnection) GetName() string {
	return m.Name
}

type ClickHouseConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string         `yaml:"username" json:"username" mapstructure:"username"`
	Password           string         `yaml:"password" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string         `yaml:"host"     json:"host" mapstructure:"host"`
	Port               int            `yaml:"port"     json:"port" mapstructure:"port"`
	Database           string         `yaml:"database" json:"database" mapstructure:"database"`
	Cluster            string         `yaml:"cluster,omitempty" json:"cluster,omitempty" mapstructure:"cluster"`
	HTTPPort           int            `yaml:"http_port,omitempty" json:"http_port,omitempty" mapstructure:"http_port"`
	Secure             *int           `yaml:"secure,omitempty" json:"secure,omitempty" mapstructure:"secure"`
	ReadOnly           bool           `yaml:"read_only,omitempty" json:"read_only,omitempty" mapstructure:"read_only"`
	Settings           map[string]any `yaml:"settings,omitempty" json:"settings,omitempty" mapstructure:"settings"`
}

func (c ClickHouseConnection) GetName() string {
	return c.Name
}

func (ClickHouseConnection) JSONSchemaExtend(s *jsonschema.Schema) {
	if settings, ok := s.Properties.Get("settings"); ok {
		settings.AdditionalProperties = &jsonschema.Schema{
			AnyOf: []*jsonschema.Schema{
				{Type: "string"},
				{Type: "number"},
				{Type: "boolean"},
			},
		}
	}
}

type AppsflyerConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c AppsflyerConnection) GetName() string {
	return c.Name
}

type HubspotConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c HubspotConnection) GetName() string {
	return c.Name
}

type IntercomConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region" mapstructure:"region"`
}

func (c IntercomConnection) GetName() string {
	return c.Name
}

type GoogleSheetsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ServiceAccountJSON string `yaml:"service_account_json,omitempty" json:"service_account_json,omitempty" mapstructure:"service_account_json" sensitive:"true"`
	ServiceAccountFile string `yaml:"service_account_file,omitempty" json:"service_account_file,omitempty" mapstructure:"service_account_file" sensitive_file:"true"`
}

func (c GoogleSheetsConnection) GetName() string {
	return c.Name
}

type ChessConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Players            []string `yaml:"players,omitempty" json:"players" mapstructure:"players" jsonschema:"default=FabianoCaruana,default=Hikaru,default=MagnusCarlsen,default=GothamChess,default=DanielNaroditsky,default=AnishGiri,default=Firouzja2003,default=LevonAronian,default=WesleySo,default=GarryKasparov"`
}

func (c ChessConnection) GetName() string {
	return c.Name
}

type ApplovinMaxConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c ApplovinMaxConnection) GetName() string {
	return c.Name
}

type GenericConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Value              string `yaml:"value,omitempty" json:"value" mapstructure:"value" sensitive:"true"`
}

func (c GenericConnection) MarshalJSON() ([]byte, error) {
	payload := map[string]interface{}{
		"value": c.Value,
	}
	addConnectionMetadataToMap(c.ConnectionMetadata, payload)

	return json.Marshal(payload)
}

func (c GenericConnection) GetName() string {
	return c.Name
}

type S3Connection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	BucketName         string `yaml:"bucket_name,omitempty" json:"bucket_name,omitempty" mapstructure:"bucket_name"`
	PathToFile         string `yaml:"path_to_file,omitempty" json:"path_to_file,omitempty" mapstructure:"path_to_file"`
	AccessKeyID        string `yaml:"access_key_id,omitempty" json:"access_key_id,omitempty" mapstructure:"access_key_id" sensitive:"true"`
	SecretAccessKey    string `yaml:"secret_access_key,omitempty" json:"secret_access_key,omitempty" mapstructure:"secret_access_key" sensitive:"true"`
	EndpointURL        string `yaml:"endpoint_url,omitempty" json:"endpoint_url,omitempty" mapstructure:"endpoint_url"`
	Layout             string `yaml:"layout,omitempty" json:"layout,omitempty" mapstructure:"layout"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
	URLStyle           string `yaml:"url_style,omitempty" json:"url_style,omitempty" mapstructure:"url_style"`
	UseSSL             *bool  `yaml:"use_ssl,omitempty" json:"use_ssl,omitempty" mapstructure:"use_ssl"`
	CABundle           string `yaml:"ca_bundle,omitempty" json:"ca_bundle,omitempty" mapstructure:"ca_bundle"`
	SessionToken       string `yaml:"session_token,omitempty" json:"session_token,omitempty" mapstructure:"session_token" sensitive:"true"`
}

func (c S3Connection) GetName() string {
	return c.Name
}

type ZendeskConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
	Email              string `yaml:"email,omitempty" json:"email" mapstructure:"email"`
	OAuthToken         string `yaml:"oauth_token,omitempty" json:"oauth_token" mapstructure:"oauth_token" sensitive:"true"`
	Subdomain          string `yaml:"sub_domain,omitempty" json:"sub_domain" mapstructure:"sub_domain"`
}

func (c ZendeskConnection) GetName() string {
	return c.Name
}

type SlackConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c SlackConnection) GetName() string {
	return c.Name
}

type SocrataConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Domain             string `yaml:"domain,omitempty" json:"domain" mapstructure:"domain"`
	AppToken           string `yaml:"app_token,omitempty" json:"app_token" mapstructure:"app_token" sensitive:"true"`
	Username           string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" sensitive:"true"`
}

func (c SocrataConnection) GetName() string {
	return c.Name
}

type PersonioConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ClientID           string `yaml:"client_id" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
}

func (c PersonioConnection) GetName() string {
	return c.Name
}

type AsanaConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	WorkspaceID        string `yaml:"workspace,omitempty" json:"workspace" mapstructure:"workspace"`
}

func (c AsanaConnection) GetName() string {
	return c.Name
}

type DynamoDBConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessKeyID        string `yaml:"access_key_id,omitempty" json:"access_key_id" mapstructure:"access_key_id" sensitive:"true"`
	SecretAccessKey    string `yaml:"secret_access_key,omitempty" json:"secret_access_key" mapstructure:"secret_access_key" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region" mapstructure:"region"`
}

func (c DynamoDBConnection) GetName() string {
	return c.Name
}

type DoceboConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url" mapstructure:"base_url"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
}

func (c DoceboConnection) GetName() string {
	return c.Name
}

type GoogleAdsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CustomerID         string `yaml:"customer_id,omitempty" json:"customer_id" mapstructure:"customer_id"`
	ServiceAccountJSON string `yaml:"service_account_json,omitempty" json:"service_account_json,omitempty" mapstructure:"service_account_json" sensitive:"true"`
	ServiceAccountFile string `yaml:"service_account_file,omitempty" json:"service_account_file,omitempty" mapstructure:"service_account_file"`
	DeveloperToken     string `yaml:"dev_token,omitempty" json:"dev_token" mapstructure:"dev_token" sensitive:"true"`
	LoginCustomerID    string `yaml:"login_customer_id,omitempty" json:"login_customer_id,omitempty" mapstructure:"login_customer_id"`
}

func (c GoogleAdsConnection) GetName() string {
	return c.Name
}

type TikTokAdsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	AdvertiserIDs      string `yaml:"advertiser_ids,omitempty" json:"advertiser_ids" mapstructure:"advertiser_ids"`
	Timezone           string `yaml:"timezone,omitempty" json:"timezone,omitempty" mapstructure:"timezone"`
}

func (c TikTokAdsConnection) GetName() string {
	return c.Name
}

type SnapchatAdsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	RefreshToken       string `yaml:"refresh_token,omitempty" json:"refresh_token" mapstructure:"refresh_token" sensitive:"true"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
	OrganizationID     string `yaml:"organization_id,omitempty" json:"organization_id,omitempty" mapstructure:"organization_id"`
}

func (c SnapchatAdsConnection) GetName() string {
	return c.Name
}

// github://?access_token=<access_token>&owner=<owner>&repo=<repo>
type GitHubConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token,omitempty" mapstructure:"access_token" sensitive:"true"`
	Owner              string `yaml:"owner,omitempty" json:"owner,omitempty" mapstructure:"owner"`
	Repo               string `yaml:"repo,omitempty" json:"repo,omitempty" mapstructure:"repo"`
}

func (c GitHubConnection) GetName() string {
	return c.Name
}

type AppStoreConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	KeyID              string `yaml:"key_id,omitempty" json:"key_id" mapstructure:"key_id"`
	IssuerID           string `yaml:"issuer_id,omitempty" json:"issuer_id" mapstructure:"issuer_id"`
	KeyPath            string `yaml:"key_path,omitempty" json:"key_path" mapstructure:"key_path"`
	Key                string `yaml:"key,omitempty" json:"key" mapstructure:"key" sensitive:"true"`
}

func (c AppStoreConnection) GetName() string {
	return c.Name
}

type AppleAdsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id" mapstructure:"client_id"`
	TeamID             string `yaml:"team_id,omitempty" json:"team_id" mapstructure:"team_id"`
	KeyID              string `yaml:"key_id,omitempty" json:"key_id" mapstructure:"key_id"`
	OrgID              string `yaml:"org_id,omitempty" json:"org_id" mapstructure:"org_id"`
	KeyPath            string `yaml:"key_path,omitempty" json:"key_path" mapstructure:"key_path"`
	KeyBase64          string `yaml:"key_base64,omitempty" json:"key_base64" mapstructure:"key_base64" sensitive:"true"`
}

func (c AppleAdsConnection) GetName() string {
	return c.Name
}

type LinkedInAdsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	AccountIds         string `yaml:"account_ids,omitempty" json:"account_ids" mapstructure:"account_ids"`
}

func (c LinkedInAdsConnection) GetName() string {
	return c.Name
}

type MailchimpConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Server             string `yaml:"server,omitempty" json:"server" mapstructure:"server"`
}

func (c MailchimpConnection) GetName() string {
	return c.Name
}

type RevenueCatConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	ProjectID          string `yaml:"project_id,omitempty" json:"project_id" mapstructure:"project_id"`
}

func (c RevenueCatConnection) GetName() string {
	return c.Name
}

type LinearConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c LinearConnection) GetName() string {
	return c.Name
}

type GCSConnection struct {
	ConnectionMetadata               `yaml:",inline" mapstructure:",squash"`
	ServiceAccountFile               string `yaml:"service_account_file,omitempty" json:"service_account_file,omitempty" jsonschema:"oneof_required=service_account_file" mapstructure:"service_account_file"`
	ServiceAccountJSON               string `yaml:"service_account_json,omitempty" json:"service_account_json,omitempty" jsonschema:"oneof_required=service_account_json" mapstructure:"service_account_json" sensitive:"true"`
	UseApplicationDefaultCredentials bool   `yaml:"use_application_default_credentials,omitempty" json:"use_application_default_credentials,omitempty" jsonschema:"oneof_required=use_application_default_credentials" mapstructure:"use_application_default_credentials"`
	BucketName                       string `yaml:"bucket_name,omitempty" json:"bucket_name,omitempty" mapstructure:"bucket_name"`
	PathToFile                       string `yaml:"path_to_file,omitempty" json:"path_to_file,omitempty" mapstructure:"path_to_file"`
	Layout                           string `yaml:"layout,omitempty" json:"layout,omitempty" mapstructure:"layout"`
}

func (c GCSConnection) GetName() string {
	return c.Name
}

// IcebergConnection is a first-class ingestr destination for Apache Iceberg,
// described by a catalog and a storage block (plus optional table settings).
type IcebergConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	// CatalogName is the logical catalog identifier (defaults to "ingestr").
	CatalogName string         `yaml:"catalog_name,omitempty" json:"catalog_name,omitempty" mapstructure:"catalog_name"`
	Catalog     IcebergCatalog `yaml:"catalog" json:"catalog" mapstructure:"catalog"`
	Storage     IcebergStorage `yaml:"storage,omitempty" json:"storage,omitempty" mapstructure:"storage"`

	// Table/namespace behaviour (ingestr destination write options).
	CreateNamespace *bool  `yaml:"create_namespace,omitempty" json:"create_namespace,omitempty" mapstructure:"create_namespace"`
	TableLocation   string `yaml:"table_location,omitempty" json:"table_location,omitempty" mapstructure:"table_location"`
	TablePath       string `yaml:"table_path,omitempty" json:"table_path,omitempty" mapstructure:"table_path"`
	// TableProperties are Iceberg table properties, emitted as table.<key>=<value>
	// (e.g. {"write.format.default": "parquet"}).
	TableProperties map[string]string `yaml:"table_properties,omitempty" json:"table_properties,omitempty" mapstructure:"table_properties"`
	// Properties is a passthrough for non-secret ingestr Iceberg URI parameters
	// (e.g. oauth2-server-uri, s3.* / glue.* non-credential overrides). Its values
	// are NOT redacted from logs, so credentials must go in the dedicated fields
	// (catalog.auth, catalog.credential, catalog.token, catalog.uri, storage.auth),
	// never here.
	Properties map[string]string `yaml:"properties,omitempty" json:"properties,omitempty" mapstructure:"properties"`
}

func (c IcebergConnection) GetName() string {
	return c.Name
}

type SharePointConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	TenantID           string `yaml:"tenant_id" json:"tenant_id" mapstructure:"tenant_id"`
	ClientID           string `yaml:"client_id" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
	Hostname           string `yaml:"hostname" json:"hostname" mapstructure:"hostname"`
	Site               string `yaml:"site" json:"site" mapstructure:"site"`
	Library            string `yaml:"library,omitempty" json:"library,omitempty" mapstructure:"library"`
	MaxFileSize        *int64 `yaml:"max_file_size,omitempty" json:"max_file_size,omitempty" mapstructure:"max_file_size"`
	MaxFiles           *int64 `yaml:"max_files,omitempty" json:"max_files,omitempty" mapstructure:"max_files"`
	DownloadTimeout    string `yaml:"download_timeout,omitempty" json:"download_timeout,omitempty" mapstructure:"download_timeout"`
}

func (c SharePointConnection) GetName() string {
	return c.Name
}

type KinesisConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessKeyID        string `yaml:"access_key_id,omitempty" json:"access_key_id" mapstructure:"access_key_id" sensitive:"true"`
	SecretAccessKey    string `yaml:"secret_access_key,omitempty" json:"secret_access_key" mapstructure:"secret_access_key" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region" mapstructure:"region"`
}

func (c KinesisConnection) GetName() string {
	return c.Name
}

type PipedriveConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
}

func (c PipedriveConnection) GetName() string {
	return c.Name
}

type MixpanelConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" sensitive:"true"`
	APISecret          string `yaml:"api_secret,omitempty" json:"api_secret,omitempty" mapstructure:"api_secret" sensitive:"true"`
	ProjectID          string `yaml:"project_id,omitempty" json:"project_id,omitempty" mapstructure:"project_id"`
	Server             string `yaml:"server,omitempty" json:"server,omitempty" mapstructure:"server"`
}

func (c MixpanelConnection) GetName() string {
	return c.Name
}

type AmplitudeConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key,omitempty" mapstructure:"api_key" sensitive:"true"`
	SecretKey          string `yaml:"secret_key,omitempty" json:"secret_key,omitempty" mapstructure:"secret_key" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
}

func (c AmplitudeConnection) GetName() string {
	return c.Name
}

type FastspringConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
}

func (c FastspringConnection) GetName() string {
	return c.Name
}

type TwoCheckoutConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	MerchantCode       string `yaml:"merchant_code,omitempty" json:"merchant_code" mapstructure:"merchant_code"`
	SecretKey          string `yaml:"secret_key,omitempty" json:"secret_key" mapstructure:"secret_key" sensitive:"true"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c TwoCheckoutConnection) GetName() string {
	return c.Name
}

type PayrailsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
	CertPath           string `yaml:"cert_path,omitempty" json:"cert_path,omitempty" mapstructure:"cert_path"`
	KeyPath            string `yaml:"key_path,omitempty" json:"key_path,omitempty" mapstructure:"key_path"`
	Cert               string `yaml:"cert,omitempty" json:"cert,omitempty" mapstructure:"cert" sensitive:"true"`
	Key                string `yaml:"key,omitempty" json:"key,omitempty" mapstructure:"key" sensitive:"true"`
	Environment        string `yaml:"environment,omitempty" json:"environment,omitempty" mapstructure:"environment"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c PayrailsConnection) GetName() string {
	return c.Name
}

type ClickupConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
}

func (c ClickupConnection) GetName() string {
	return c.Name
}

type JobtreadConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	GrantKey           string `yaml:"grant_key,omitempty" json:"grant_key" mapstructure:"grant_key" sensitive:"true"`
	OrganizationID     string `yaml:"organization_id,omitempty" json:"organization_id" mapstructure:"organization_id"`
}

func (c JobtreadConnection) GetName() string {
	return c.Name
}

type PosthogConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	PersonalAPIKey     string `yaml:"personal_api_key,omitempty" json:"personal_api_key" mapstructure:"personal_api_key" sensitive:"true"`
	ProjectID          string `yaml:"project_id,omitempty" json:"project_id" mapstructure:"project_id"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c PosthogConnection) GetName() string {
	return c.Name
}

type PinterestConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
}

func (c PinterestConnection) GetName() string {
	return c.Name
}

type TrustpilotConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	BusinessUnitID     string `yaml:"business_unit_id,omitempty" json:"business_unit_id" mapstructure:"business_unit_id"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c TrustpilotConnection) GetName() string {
	return c.Name
}

type QuickBooksConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CompanyID          string `yaml:"company_id,omitempty" json:"company_id" mapstructure:"company_id"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
	RefreshToken       string `yaml:"refresh_token,omitempty" json:"refresh_token" mapstructure:"refresh_token" sensitive:"true"`
	Environment        string `yaml:"environment,omitempty" json:"environment,omitempty" mapstructure:"environment"`
	MinorVersion       string `yaml:"minor_version,omitempty" json:"minor_version,omitempty" mapstructure:"minor_version"`
}

func (c QuickBooksConnection) GetName() string {
	return c.Name
}

type WiseConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c WiseConnection) GetName() string {
	return c.Name
}

type ZoomConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
	AccountID          string `yaml:"account_id,omitempty" json:"account_id" mapstructure:"account_id"`
}

func (c ZoomConnection) GetName() string {
	return c.Name
}

type EMRServerlessConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessKey          string `yaml:"access_key" json:"access_key" mapstructure:"access_key" sensitive:"true"`
	SecretKey          string `yaml:"secret_key" json:"secret_key" mapstructure:"secret_key" sensitive:"true"`
	ApplicationID      string `yaml:"application_id" json:"application_id" mapstructure:"application_id"`
	ExecutionRole      string `yaml:"execution_role" json:"execution_role" mapstructure:"execution_role"`
	Region             string `yaml:"region" json:"region" mapstructure:"region"`
	Workspace          string `yaml:"workspace" json:"workspace,omitempty" mapstructure:"workspace"`
}

func (c EMRServerlessConnection) GetName() string {
	return c.Name
}

type DataprocServerlessConnection struct {
	ConnectionMetadata               `yaml:",inline" mapstructure:",squash"`
	ServiceAccountJSON               string   `yaml:"service_account_json,omitempty" json:"service_account_json,omitempty" mapstructure:"service_account_json" sensitive:"true"`
	ServiceAccountFile               string   `yaml:"service_account_file,omitempty" json:"service_account_file,omitempty" mapstructure:"service_account_file"`
	UseApplicationDefaultCredentials bool     `yaml:"use_application_default_credentials,omitempty" json:"use_application_default_credentials,omitempty" mapstructure:"use_application_default_credentials"`
	ProjectID                        string   `yaml:"project_id,omitempty" json:"project_id" mapstructure:"project_id"`
	Region                           string   `yaml:"region" json:"region" mapstructure:"region"`
	Workspace                        string   `yaml:"workspace" json:"workspace" mapstructure:"workspace"`
	ExecutionRole                    string   `yaml:"execution_role" json:"execution_role" mapstructure:"execution_role"`
	SubnetworkURI                    string   `yaml:"subnetwork_uri,omitempty" json:"subnetwork_uri,omitempty" mapstructure:"subnetwork_uri"`
	NetworkTags                      []string `yaml:"network_tags,omitempty" json:"network_tags,omitempty" mapstructure:"network_tags"`
	KmsKey                           string   `yaml:"kms_key,omitempty" json:"kms_key,omitempty" mapstructure:"kms_key"`
	StagingBucket                    string   `yaml:"staging_bucket,omitempty" json:"staging_bucket,omitempty" mapstructure:"staging_bucket"`
	MetastoreService                 string   `yaml:"metastore_service,omitempty" json:"metastore_service,omitempty" mapstructure:"metastore_service"`
}

func (c DataprocServerlessConnection) GetName() string {
	return c.Name
}

type GoogleAnalyticsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ServiceAccountFile string `yaml:"service_account_file,omitempty" json:"service_account_file,omitempty" jsonschema:"oneof_required=service_account_file" mapstructure:"service_account_file"`
	ServiceAccountJSON string `yaml:"service_account_json,omitempty" json:"service_account_json,omitempty" jsonschema:"oneof_required=service_account_json" mapstructure:"service_account_json" sensitive:"true"`
	PropertyID         string `yaml:"property_id,omitempty" json:"property_id" mapstructure:"property_id"`
}

func (c GoogleAnalyticsConnection) GetName() string {
	return c.Name
}

type GSCConnection struct {
	Name               string `yaml:"name,omitempty" json:"name" mapstructure:"name"`
	ExternalVaultLink  `yaml:",inline" mapstructure:",squash"`
	ServiceAccountFile string `yaml:"service_account_file,omitempty" json:"service_account_file,omitempty" mapstructure:"service_account_file"`
	ServiceAccountJSON string `yaml:"service_account_json,omitempty" json:"service_account_json,omitempty" mapstructure:"service_account_json" sensitive:"true"`
	SiteURL            string `yaml:"site_url,omitempty" json:"site_url" mapstructure:"site_url"`
}

func (c GSCConnection) GetName() string {
	return c.Name
}

type AppLovinConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c AppLovinConnection) GetName() string {
	return c.Name
}

type SklikConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Token              string `yaml:"token,omitempty" json:"token" mapstructure:"token" sensitive:"true"`
	UserID             *int64 `yaml:"user_id,omitempty" json:"user_id,omitempty" mapstructure:"user_id"`
}

func (c SklikConnection) GetName() string {
	return c.Name
}

type SumbleConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c SumbleConnection) GetName() string {
	return c.Name
}

type TwentyConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Host               string   `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	APIKey             string   `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Scheme             string   `yaml:"scheme,omitempty" json:"scheme,omitempty" mapstructure:"scheme"`
	BasePath           string   `yaml:"base_path,omitempty" json:"base_path,omitempty" mapstructure:"base_path"`
	PageSize           *int     `yaml:"page_size,omitempty" json:"page_size,omitempty" mapstructure:"page_size"`
	RateLimit          *float64 `yaml:"rate_limit,omitempty" json:"rate_limit,omitempty" mapstructure:"rate_limit"`
	IncludeDeleted     *bool    `yaml:"include_deleted,omitempty" json:"include_deleted,omitempty" mapstructure:"include_deleted"`
}

func (c TwentyConnection) GetName() string {
	return c.Name
}

type AbraFlexiConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Host               string   `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Path               string   `yaml:"path,omitempty" json:"path,omitempty" mapstructure:"path"`
	Username           string   `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string   `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Company            string   `yaml:"company,omitempty" json:"company" mapstructure:"company"`
	Scheme             string   `yaml:"scheme,omitempty" json:"scheme,omitempty" mapstructure:"scheme"`
	PageSize           *int     `yaml:"page_size,omitempty" json:"page_size,omitempty" mapstructure:"page_size"`
	RateLimit          *float64 `yaml:"rate_limit,omitempty" json:"rate_limit,omitempty" mapstructure:"rate_limit"`
	IncludeExpensive   *bool    `yaml:"include_expensive,omitempty" json:"include_expensive,omitempty" mapstructure:"include_expensive"`
}

func (c AbraFlexiConnection) GetName() string {
	return c.Name
}

type ExchangeRatesAPIConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessKey          string `yaml:"access_key,omitempty" json:"access_key" mapstructure:"access_key" sensitive:"true"`
	Base               string `yaml:"base,omitempty" json:"base,omitempty" mapstructure:"base"`
}

func (c ExchangeRatesAPIConnection) GetName() string {
	return c.Name
}

type FakturoidConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ClientID           string   `yaml:"client_id,omitempty" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string   `yaml:"client_secret,omitempty" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
	Slug               string   `yaml:"slug,omitempty" json:"slug" mapstructure:"slug"`
	UserAgent          string   `yaml:"user_agent,omitempty" json:"user_agent" mapstructure:"user_agent"`
	RateLimit          *float64 `yaml:"rate_limit,omitempty" json:"rate_limit,omitempty" mapstructure:"rate_limit"`
}

func (c FakturoidConnection) GetName() string {
	return c.Name
}

type LumifyConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Sport              string `yaml:"sport,omitempty" json:"sport,omitempty" mapstructure:"sport"`
	League             string `yaml:"league,omitempty" json:"league,omitempty" mapstructure:"league"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c LumifyConnection) GetName() string {
	return c.Name
}

type BambooHRConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CompanyDomain      string `yaml:"company_domain,omitempty" json:"company_domain" mapstructure:"company_domain"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key,omitempty" mapstructure:"api_key" sensitive:"true"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token,omitempty" mapstructure:"access_token" sensitive:"true"`
	Timezone           string `yaml:"timezone,omitempty" json:"timezone,omitempty" mapstructure:"timezone"`
}

func (c BambooHRConnection) GetName() string {
	return c.Name
}

type SatisMeterConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	ProjectID          string `yaml:"project_id,omitempty" json:"project_id" mapstructure:"project_id"`
}

func (c SatisMeterConnection) GetName() string {
	return c.Name
}

type DeelConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Environment        string `yaml:"environment,omitempty" json:"environment,omitempty" mapstructure:"environment"`
}

func (c DeelConnection) GetName() string {
	return c.Name
}

type FrankfurterConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
}

func (c FrankfurterConnection) GetName() string {
	return c.Name
}

type SalesforceConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" sensitive:"true"`
	Token              string `yaml:"token,omitempty" json:"token,omitempty" mapstructure:"token" sensitive:"true"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token,omitempty" mapstructure:"access_token" sensitive:"true"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
	Domain             string `yaml:"domain" json:"domain" mapstructure:"domain"`
}

func (c SalesforceConnection) GetName() string {
	return c.Name
}

type SQLiteConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Path               string `yaml:"path,omitempty" json:"path" mapstructure:"path"`
}

func (c SQLiteConnection) GetName() string {
	return c.Name
}

type DB2Connection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               string `yaml:"port,omitempty" json:"port" mapstructure:"port"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	Schema             string `yaml:"schema,omitempty" json:"schema,omitempty" mapstructure:"schema"`
	SSL                bool   `yaml:"ssl,omitempty" json:"ssl,omitempty" mapstructure:"ssl"`
	Timeout            int    `yaml:"timeout,omitempty" json:"timeout,omitempty" mapstructure:"timeout"`
	// Platform forces which Db2 catalog dialect ingestr uses to read table
	// metadata. ingestr auto-detects LUW/z/OS/IBM i from the server's DRDA
	// handshake, so this is only needed if that detection needs overriding
	// (e.g. "ibmi" for DB2 for i / iSeries).
	Platform string `yaml:"platform,omitempty" json:"platform,omitempty" mapstructure:"platform"`
}

func (DB2Connection) JSONSchemaExtend(s *jsonschema.Schema) {
	allowNumericPort(s)
}

// allowNumericPort accepts `port: 1521` as well as a string for a string-typed port;
// YAML decodes both into the field.
func allowNumericPort(s *jsonschema.Schema) {
	s.Properties.Set("port", &jsonschema.Schema{AnyOf: []*jsonschema.Schema{{Type: "integer"}, {Type: "string"}}})
}

func (c DB2Connection) GetName() string {
	return c.Name
}

type OracleConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               string `yaml:"port,omitempty" json:"port" mapstructure:"port"`
	ServiceName        string `yaml:"service_name,omitempty" json:"service_name" mapstructure:"service_name"`
	SID                string `yaml:"sid,omitempty" json:"sid" mapstructure:"sid"`
	Role               string `yaml:"role,omitempty" json:"role" mapstructure:"role"`
	SSL                bool   `yaml:"ssl,omitempty" json:"ssl" mapstructure:"ssl"`
	SSLVerify          bool   `yaml:"ssl_verify,omitempty" json:"ssl_verify" mapstructure:"ssl_verify"`
	PrefetchRows       int    `yaml:"prefetch_rows,omitempty" json:"prefetch_rows" mapstructure:"prefetch_rows"`
	TraceFile          string `yaml:"trace_file,omitempty" json:"trace_file" mapstructure:"trace_file"`
	Wallet             string `yaml:"wallet,omitempty" json:"wallet" mapstructure:"wallet"`
}

// JSONSchemaExtend keeps optional settings out of the required list; port defaults to 1521.
func (OracleConnection) JSONSchemaExtend(s *jsonschema.Schema) {
	s.Required = []string{"name", "username", "password", "host"}
	s.AnyOf = []*jsonschema.Schema{
		{Required: []string{"service_name"}},
		{Required: []string{"sid"}},
	}
	allowNumericPort(s)
}

func (c OracleConnection) GetName() string {
	return c.Name
}

type PhantombusterConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c PhantombusterConnection) GetName() string {
	return c.Name
}

type ElasticsearchConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port" mapstructure:"port"`
	Secure             string `yaml:"secure,omitempty" json:"secure" mapstructure:"secure" default:"true"`
	VerifyCerts        string `yaml:"verify_certs,omitempty" json:"verify_certs" mapstructure:"verify_certs" default:"true"`
}

func (c ElasticsearchConnection) GetName() string {
	return c.Name
}

type SpannerConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	ProjectID          string `yaml:"project_id,omitempty" json:"project_id" mapstructure:"project_id"`
	InstanceID         string `yaml:"instance_id,omitempty" json:"instance_id" mapstructure:"instance_id"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	ServiceAccountJSON string `yaml:"service_account_json,omitempty" json:"service_account_json,omitempty" mapstructure:"service_account_json" sensitive:"true"`
	ServiceAccountFile string `yaml:"service_account_file,omitempty" json:"service_account_file,omitempty" mapstructure:"service_account_file"`
}

func (c SpannerConnection) GetName() string {
	return c.Name
}

type SolidgateConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	PublicKey          string `yaml:"public_key,omitempty" json:"public_key" mapstructure:"public_key"`
	SecretKey          string `yaml:"secret_key,omitempty" json:"secret_key" mapstructure:"secret_key" sensitive:"true"`
}

func (c SolidgateConnection) GetName() string {
	return c.Name
}

type SquareConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	Environment        string `yaml:"environment,omitempty" json:"environment,omitempty" mapstructure:"environment"`
}

func (c SquareConnection) GetName() string {
	return c.Name
}

type SmartsheetConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	SmartsheetID       string `yaml:"smartsheet_id,omitempty" json:"smartsheet_id,omitempty" mapstructure:"smartsheet_id"`
}

func (c SmartsheetConnection) GetName() string {
	return c.Name
}

type AttioConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c AttioConnection) GetName() string {
	return c.Name
}

type SFTPConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port" mapstructure:"port"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
}

func (c SFTPConnection) GetName() string {
	return c.Name
}

type ADLSConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccountName        string `yaml:"account_name,omitempty" json:"account_name" mapstructure:"account_name"`
	TenantID           string `yaml:"tenant_id,omitempty" json:"tenant_id,omitempty" mapstructure:"tenant_id"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
	AccountKey         string `yaml:"account_key,omitempty" json:"account_key,omitempty" mapstructure:"account_key" sensitive:"true"`
	SASToken           string `yaml:"sas_token,omitempty" json:"sas_token,omitempty" mapstructure:"sas_token" sensitive:"true"`
	Layout             string `yaml:"layout,omitempty" json:"layout,omitempty" mapstructure:"layout"`
}

func (c ADLSConnection) GetName() string {
	return c.Name
}

type AzureBlobConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccountName        string `yaml:"account_name,omitempty" json:"account_name,omitempty" mapstructure:"account_name"`
	ConnectionString   string `yaml:"connection_string,omitempty" json:"connection_string,omitempty" mapstructure:"connection_string" sensitive:"true"`
	AccountKey         string `yaml:"account_key,omitempty" json:"account_key,omitempty" mapstructure:"account_key" sensitive:"true"`
	SASToken           string `yaml:"sas_token,omitempty" json:"sas_token,omitempty" mapstructure:"sas_token" sensitive:"true"`
	TenantID           string `yaml:"tenant_id,omitempty" json:"tenant_id,omitempty" mapstructure:"tenant_id"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
	ContainerName      string `yaml:"container_name,omitempty" json:"container_name,omitempty" mapstructure:"container_name"`
	PathToFile         string `yaml:"path_to_file,omitempty" json:"path_to_file,omitempty" mapstructure:"path_to_file"`
	Layout             string `yaml:"layout,omitempty" json:"layout,omitempty" mapstructure:"layout"`
}

func (c AzureBlobConnection) GetName() string {
	return c.Name
}

type HTTPConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	URL                string `yaml:"url,omitempty" json:"url" mapstructure:"url"`
}

func (c HTTPConnection) GetName() string {
	return c.Name
}

type ISOCPulseConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Token              string `yaml:"token,omitempty" json:"token" mapstructure:"token" sensitive:"true"`
}

func (c ISOCPulseConnection) GetName() string {
	return c.Name
}

type InfluxDBConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Host               string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port"`
	Token              string `yaml:"token,omitempty" json:"token" mapstructure:"token" sensitive:"true"`
	Org                string `yaml:"org,omitempty" json:"org" mapstructure:"org"`
	Bucket             string `yaml:"bucket,omitempty" json:"bucket" mapstructure:"bucket"`
	Secure             string `yaml:"secure,omitempty" json:"secure,omitempty" mapstructure:"secure" default:"true"`
}

func (c InfluxDBConnection) GetName() string {
	return c.Name
}

type TableauConnection struct {
	ConnectionMetadata        `yaml:",inline" mapstructure:",squash"`
	Host                      string `yaml:"host,omitempty" json:"host" mapstructure:"host"`
	Username                  string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username" jsonschema:"oneof_required=username_password"`
	Password                  string `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" jsonschema:"oneof_required=username_password" sensitive:"true"`
	PersonalAccessTokenName   string `yaml:"personal_access_token_name,omitempty" json:"personal_access_token_name,omitempty" mapstructure:"personal_access_token_name" jsonschema:"oneof_required=personal_access_token"`
	PersonalAccessTokenSecret string `yaml:"personal_access_token_secret,omitempty" json:"personal_access_token_secret,omitempty" mapstructure:"personal_access_token_secret" jsonschema:"oneof_required=personal_access_token" sensitive:"true"`
	SiteID                    string `yaml:"site_id,omitempty" json:"site_id" mapstructure:"site_id"`
	APIVersion                string `yaml:"api_version,omitempty" json:"api_version,omitempty" mapstructure:"api_version"`
}

type QuickSightConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AwsAccessKeyID     string `yaml:"aws_access_key_id,omitempty" json:"aws_access_key_id" mapstructure:"aws_access_key_id" sensitive:"true"`
	AwsSecretAccessKey string `yaml:"aws_secret_access_key,omitempty" json:"aws_secret_access_key" mapstructure:"aws_secret_access_key" sensitive:"true"`
	AwsSessionToken    string `yaml:"aws_session_token,omitempty" json:"aws_session_token" mapstructure:"aws_session_token" sensitive:"true"`
	AwsRegion          string `yaml:"aws_region,omitempty" json:"aws_region" mapstructure:"aws_region"`
	AwsAccountID       string `yaml:"aws_account_id,omitempty" json:"aws_account_id" mapstructure:"aws_account_id"`
}

func (c QuickSightConnection) GetName() string {
	return c.Name
}

type TrinoConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Host               string `yaml:"host" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port" json:"port" mapstructure:"port"`
	Username           string `yaml:"username" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" sensitive:"true"`
	Catalog            string `yaml:"catalog" json:"catalog" mapstructure:"catalog"`
	Schema             string `yaml:"schema" json:"schema" mapstructure:"schema"`
}

func (c TrinoConnection) GetName() string {
	return c.Name
}

type StarRocksConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Host               string `yaml:"host" json:"host" mapstructure:"host"`
	Username           string `yaml:"username" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" sensitive:"true"`
	Port               int    `yaml:"port,omitempty" json:"port,omitempty" mapstructure:"port"`
	Database           string `yaml:"database,omitempty" json:"database,omitempty" mapstructure:"database"`
	Catalog            string `yaml:"catalog,omitempty" json:"catalog,omitempty" mapstructure:"catalog"`
	SSL                string `yaml:"ssl,omitempty" json:"ssl,omitempty" mapstructure:"ssl"`
	HTTPPort           int    `yaml:"http_port,omitempty" json:"http_port,omitempty" mapstructure:"http_port"`
	HTTPScheme         string `yaml:"http_scheme,omitempty" json:"http_scheme,omitempty" mapstructure:"http_scheme"`
	ReplicationNum     int    `yaml:"replication_num,omitempty" json:"replication_num,omitempty" mapstructure:"replication_num"`
}

func (c StarRocksConnection) GetName() string {
	return c.Name
}

type KalshiConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	QueryParams        map[string]string `yaml:"query_params,omitempty" json:"query_params,omitempty" mapstructure:"query_params"`
}

func (c KalshiConnection) GetName() string {
	return c.Name
}

// DremioConnection holds the settings for a Dremio platform. Dremio is reached
// over the Arrow Flight SQL wire protocol. Authentication is either
// username/password (Dremio Software) or a bearer Token / PAT (Dremio Cloud).
type DremioConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Host               string `yaml:"host" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port" json:"port" mapstructure:"port"`
	Username           string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" sensitive:"true"`
	Token              string `yaml:"token,omitempty" json:"token,omitempty" mapstructure:"token" sensitive:"true"`
	Database           string `yaml:"database,omitempty" json:"database,omitempty" mapstructure:"database"`
	TLS                bool   `yaml:"tls,omitempty" json:"tls,omitempty" mapstructure:"tls"`
	TLSSkipVerify      bool   `yaml:"tls_skip_verify,omitempty" json:"tls_skip_verify,omitempty" mapstructure:"tls_skip_verify"`
}

func (c DremioConnection) GetName() string {
	return c.Name
}

// SailConnection holds the settings for a Sail (LakeSail / PySail) platform.
// Sail exposes an Arrow Flight SQL server and speaks Spark SQL. It does not
// require authentication by default.
type SailConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Host               string `yaml:"host" json:"host" mapstructure:"host"`
	Port               int    `yaml:"port" json:"port" mapstructure:"port"`
	Username           string `yaml:"username,omitempty" json:"username,omitempty" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password,omitempty" mapstructure:"password" sensitive:"true"`
	Token              string `yaml:"token,omitempty" json:"token,omitempty" mapstructure:"token" sensitive:"true"`
	Database           string `yaml:"database,omitempty" json:"database,omitempty" mapstructure:"database"`
	TLS                bool   `yaml:"tls,omitempty" json:"tls,omitempty" mapstructure:"tls"`
	TLSSkipVerify      bool   `yaml:"tls_skip_verify,omitempty" json:"tls_skip_verify,omitempty" mapstructure:"tls_skip_verify"`
}

func (c SailConnection) GetName() string {
	return c.Name
}

// SparkConnection configures Bruin's dynamically installed ADBC Spark driver.
// URI may contain authentication data, so it is treated as sensitive.
type SparkConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	URI                string            `yaml:"uri" json:"uri" mapstructure:"uri" sensitive:"true"`
	Catalog            string            `yaml:"catalog,omitempty" json:"catalog,omitempty" mapstructure:"catalog"`
	IngestLocation     string            `yaml:"ingest_location,omitempty" json:"ingest_location,omitempty" mapstructure:"ingest_location"`
	IngestStagingArea  string            `yaml:"ingest_staging_area,omitempty" json:"ingest_staging_area,omitempty" mapstructure:"ingest_staging_area"`
	Options            map[string]string `yaml:"options,omitempty" json:"options,omitempty" mapstructure:"options" sensitive:"true"`
}

func (c SparkConnection) GetName() string {
	return c.Name
}

func (c TableauConnection) GetName() string {
	return c.Name
}

type FluxxConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Instance           string `yaml:"instance,omitempty" json:"instance" mapstructure:"instance"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
}

func (c FluxxConnection) GetName() string {
	return c.Name
}

type FreshdeskConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Domain             string `yaml:"domain,omitempty" json:"domain" mapstructure:"domain"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c FreshdeskConnection) GetName() string {
	return c.Name
}

type OktaConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Domain             string `yaml:"domain,omitempty" json:"domain" mapstructure:"domain"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c OktaConnection) GetName() string {
	return c.Name
}

type RedditAdsConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token,omitempty" mapstructure:"access_token" sensitive:"true"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id,omitempty" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret,omitempty" mapstructure:"client_secret" sensitive:"true"`
	RefreshToken       string `yaml:"refresh_token,omitempty" json:"refresh_token,omitempty" mapstructure:"refresh_token" sensitive:"true"`
}

func (c RedditAdsConnection) GetName() string {
	return c.Name
}

// CloudflareConnection holds a Cloudflare API token. Bruin runs nothing on Cloudflare itself: assets
// get the token through `secrets`, and Bruin Cloud uses it for agents' Cloudflare MCP server.
type CloudflareConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
}

func (c CloudflareConnection) GetName() string {
	return c.Name
}

type CloudflareRadarConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
}

func (c CloudflareRadarConnection) GetName() string {
	return c.Name
}

type ManifoldConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	QueryParams        map[string]string   `yaml:"query_params,omitempty" json:"query_params,omitempty" mapstructure:"query_params"`
	QueryParamLists    map[string][]string `yaml:"query_param_lists,omitempty" json:"query_param_lists,omitempty" mapstructure:"query_param_lists"`
}

func (c ManifoldConnection) GetName() string {
	return c.Name
}

type PolymarketConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Order              string `yaml:"order,omitempty" json:"order,omitempty" mapstructure:"order"`
	Ascending          string `yaml:"ascending,omitempty" json:"ascending,omitempty" mapstructure:"ascending"`
	Slug               string `yaml:"slug,omitempty" json:"slug,omitempty" mapstructure:"slug"`
	Closed             string `yaml:"closed,omitempty" json:"closed,omitempty" mapstructure:"closed"`
	Live               string `yaml:"live,omitempty" json:"live,omitempty" mapstructure:"live"`
	Active             string `yaml:"active,omitempty" json:"active,omitempty" mapstructure:"active"`
	Archived           string `yaml:"archived,omitempty" json:"archived,omitempty" mapstructure:"archived"`
	Featured           string `yaml:"featured,omitempty" json:"featured,omitempty" mapstructure:"featured"`
	TagID              string `yaml:"tag_id,omitempty" json:"tag_id,omitempty" mapstructure:"tag_id"`
	TagSlug            string `yaml:"tag_slug,omitempty" json:"tag_slug,omitempty" mapstructure:"tag_slug"`
	SeriesID           string `yaml:"series_id,omitempty" json:"series_id,omitempty" mapstructure:"series_id"`
	IncludeChat        string `yaml:"include_chat,omitempty" json:"include_chat,omitempty" mapstructure:"include_chat"`
	IncludeTemplate    string `yaml:"include_template,omitempty" json:"include_template,omitempty" mapstructure:"include_template"`
	IncludeMarkets     string `yaml:"include_markets,omitempty" json:"include_markets,omitempty" mapstructure:"include_markets"`
	ClobTokenIDs       string `yaml:"clob_token_ids,omitempty" json:"clob_token_ids,omitempty" mapstructure:"clob_token_ids"`
	ConditionIDs       string `yaml:"condition_ids,omitempty" json:"condition_ids,omitempty" mapstructure:"condition_ids"`
	QuestionIDs        string `yaml:"question_ids,omitempty" json:"question_ids,omitempty" mapstructure:"question_ids"`
	RelatedTags        string `yaml:"related_tags,omitempty" json:"related_tags,omitempty" mapstructure:"related_tags"`
	IncludeTag         string `yaml:"include_tag,omitempty" json:"include_tag,omitempty" mapstructure:"include_tag"`
	RFQEnabled         string `yaml:"rfq_enabled,omitempty" json:"rfq_enabled,omitempty" mapstructure:"rfq_enabled"`
	Limit              string `yaml:"limit,omitempty" json:"limit,omitempty" mapstructure:"limit"`
	Offset             string `yaml:"offset,omitempty" json:"offset,omitempty" mapstructure:"offset"`
	ParentEntityID     string `yaml:"parent_entity_id,omitempty" json:"parent_entity_id,omitempty" mapstructure:"parent_entity_id"`
	ParentEntityType   string `yaml:"parent_entity_type,omitempty" json:"parent_entity_type,omitempty" mapstructure:"parent_entity_type"`
	Market             string `yaml:"market,omitempty" json:"market,omitempty" mapstructure:"market"`
	User               string `yaml:"user,omitempty" json:"user,omitempty" mapstructure:"user"`
	Q                  string `yaml:"q,omitempty" json:"q,omitempty" mapstructure:"q"`
	EventsStatus       string `yaml:"events_status,omitempty" json:"events_status,omitempty" mapstructure:"events_status"`
	MarketsStatus      string `yaml:"markets_status,omitempty" json:"markets_status,omitempty" mapstructure:"markets_status"`
	TokenID            string `yaml:"token_id,omitempty" json:"token_id,omitempty" mapstructure:"token_id"`
	Side               string `yaml:"side,omitempty" json:"side,omitempty" mapstructure:"side"`
	Interval           string `yaml:"interval,omitempty" json:"interval,omitempty" mapstructure:"interval"`
	Fidelity           string `yaml:"fidelity,omitempty" json:"fidelity,omitempty" mapstructure:"fidelity"`
	TakerOnly          string `yaml:"taker_only,omitempty" json:"taker_only,omitempty" mapstructure:"taker_only"`
	FilterType         string `yaml:"filter_type,omitempty" json:"filter_type,omitempty" mapstructure:"filter_type"`
	FilterAmount       string `yaml:"filter_amount,omitempty" json:"filter_amount,omitempty" mapstructure:"filter_amount"`
	EventID            string `yaml:"event_id,omitempty" json:"event_id,omitempty" mapstructure:"event_id"`
	Type               string `yaml:"type,omitempty" json:"type,omitempty" mapstructure:"type"`
}

func (c PolymarketConnection) GetName() string {
	return c.Name
}

type FundraiseUpConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c FundraiseUpConnection) GetName() string {
	return c.Name
}

type FirefliesConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c FirefliesConnection) GetName() string {
	return c.Name
}

type TrelloConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Token              string `yaml:"token,omitempty" json:"token" mapstructure:"token" sensitive:"true"`
}

func (c TrelloConnection) GetName() string {
	return c.Name
}

type WistiaConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key,omitempty" mapstructure:"api_key" sensitive:"true"`
	Token              string `yaml:"token,omitempty" json:"token,omitempty" mapstructure:"token" sensitive:"true"`
	APIVersion         string `yaml:"api_version,omitempty" json:"api_version,omitempty" mapstructure:"api_version"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c WistiaConnection) GetName() string {
	return c.Name
}

type JiraConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Domain             string `yaml:"domain,omitempty" json:"domain" mapstructure:"domain"`
	Email              string `yaml:"email,omitempty" json:"email" mapstructure:"email"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
	CloudID            string `yaml:"cloud_id,omitempty" json:"cloud_id,omitempty" mapstructure:"cloud_id"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c JiraConnection) GetName() string {
	return c.Name
}

type MondayConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
}

func (c MondayConnection) GetName() string {
	return c.Name
}

type PlusVibeAIConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	WorkspaceID        string `yaml:"workspace_id,omitempty" json:"workspace_id" mapstructure:"workspace_id"`
}

func (c PlusVibeAIConnection) GetName() string {
	return c.Name
}

type BruinCloudConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIToken           string `yaml:"api_token,omitempty" json:"api_token" mapstructure:"api_token" sensitive:"true"`
	APIURL             string `yaml:"api_url,omitempty" json:"api_url,omitempty" mapstructure:"api_url"`
	// Team is the team company_prefix Cloud commands act on when they use this
	// connection. It beats cloud.default_team but not an explicit --team.
	Team string `yaml:"team,omitempty" json:"team,omitempty" mapstructure:"team"`
}

func (c BruinCloudConnection) GetName() string {
	return c.Name
}

type PrimerConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
}

func (c PrimerConnection) GetName() string {
	return c.Name
}

type IndeedConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	ClientID           string `yaml:"client_id,omitempty" json:"client_id" mapstructure:"client_id"`
	ClientSecret       string `yaml:"client_secret,omitempty" json:"client_secret" mapstructure:"client_secret" sensitive:"true"`
	EmployerID         string `yaml:"employer_id,omitempty" json:"employer_id" mapstructure:"employer_id"`
}

func (c IndeedConnection) GetName() string {
	return c.Name
}

type CustomerIoConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
}

func (c CustomerIoConnection) GetName() string {
	return c.Name
}

type CleverTapConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccountID          string `yaml:"account_id,omitempty" json:"account_id" mapstructure:"account_id"`
	Passcode           string `yaml:"passcode,omitempty" json:"passcode" mapstructure:"passcode" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
	Timezone           string `yaml:"timezone,omitempty" json:"timezone,omitempty" mapstructure:"timezone"`
}

func (c CleverTapConnection) GetName() string {
	return c.Name
}

type SendgridConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	OnBehalfOf         string `yaml:"on_behalf_of,omitempty" json:"on_behalf_of,omitempty" mapstructure:"on_behalf_of"`
}

func (c SendgridConnection) GetName() string {
	return c.Name
}

type BrazeConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Endpoint           string `yaml:"endpoint,omitempty" json:"endpoint" mapstructure:"endpoint"`
}

func (c BrazeConnection) GetName() string {
	return c.Name
}

type TwilioConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccountSID         string `yaml:"account_sid,omitempty" json:"account_sid" mapstructure:"account_sid"`
	AuthToken          string `yaml:"auth_token,omitempty" json:"auth_token,omitempty" mapstructure:"auth_token" sensitive:"true"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key,omitempty" mapstructure:"api_key" sensitive:"true"`
	APISecret          string `yaml:"api_secret,omitempty" json:"api_secret,omitempty" mapstructure:"api_secret" sensitive:"true"`
}

func (c TwilioConnection) GetName() string {
	return c.Name
}

type EspnConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Sport              string `yaml:"sport,omitempty" json:"sport,omitempty" mapstructure:"sport"`
	League             string `yaml:"league,omitempty" json:"league,omitempty" mapstructure:"league"`
	Season             string `yaml:"season,omitempty" json:"season,omitempty" mapstructure:"season"`
	Limit              int    `yaml:"limit,omitempty" json:"limit,omitempty" mapstructure:"limit"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c EspnConnection) GetName() string {
	return c.Name
}

type APIFootballConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	League             string `yaml:"league,omitempty" json:"league,omitempty" mapstructure:"league"`
	Season             string `yaml:"season,omitempty" json:"season,omitempty" mapstructure:"season"`
	Timezone           string `yaml:"timezone,omitempty" json:"timezone,omitempty" mapstructure:"timezone"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c APIFootballConnection) GetName() string {
	return c.Name
}

type FootballDataConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Competition        string `yaml:"competition,omitempty" json:"competition,omitempty" mapstructure:"competition"`
	Season             string `yaml:"season,omitempty" json:"season,omitempty" mapstructure:"season"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
	Matchday           string `yaml:"matchday,omitempty" json:"matchday,omitempty" mapstructure:"matchday"`
	Status             string `yaml:"status,omitempty" json:"status,omitempty" mapstructure:"status"`
	Stage              string `yaml:"stage,omitempty" json:"stage,omitempty" mapstructure:"stage"`
	Group              string `yaml:"group,omitempty" json:"group,omitempty" mapstructure:"group"`
	UnfoldGoals        bool   `yaml:"unfold_goals,omitempty" json:"unfold_goals,omitempty" mapstructure:"unfold_goals"`
	UnfoldBookings     bool   `yaml:"unfold_bookings,omitempty" json:"unfold_bookings,omitempty" mapstructure:"unfold_bookings"`
	UnfoldSubs         bool   `yaml:"unfold_subs,omitempty" json:"unfold_subs,omitempty" mapstructure:"unfold_subs"`
	UnfoldLineups      bool   `yaml:"unfold_lineups,omitempty" json:"unfold_lineups,omitempty" mapstructure:"unfold_lineups"`
}

func (c FootballDataConnection) GetName() string {
	return c.Name
}

type BallDontLieConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	APIKey             string `yaml:"api_key,omitempty" json:"api_key" mapstructure:"api_key" sensitive:"true"`
	Season             string `yaml:"season,omitempty" json:"season,omitempty" mapstructure:"season"`
	BaseURL            string `yaml:"base_url,omitempty" json:"base_url,omitempty" mapstructure:"base_url"`
}

func (c BallDontLieConnection) GetName() string {
	return c.Name
}

type VerticaConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	CloudRouting       `yaml:",inline" mapstructure:",squash"`
	Username           string `yaml:"username,omitempty" json:"username" mapstructure:"username"`
	Password           string `yaml:"password,omitempty" json:"password" mapstructure:"password" sensitive:"true"`
	Host               string `yaml:"host,omitempty"     json:"host" mapstructure:"host"`
	Port               int    `yaml:"port,omitempty"     json:"port" mapstructure:"port" jsonschema:"default=5433"`
	Database           string `yaml:"database,omitempty" json:"database" mapstructure:"database"`
	Schema             string `yaml:"schema,omitempty"   json:"schema,omitempty" mapstructure:"schema"`

	TLSMode               string `yaml:"tlsmode,omitempty"                 json:"tlsmode,omitempty"                 mapstructure:"tlsmode"`
	ConnectionLoadBalance *int   `yaml:"connection_load_balance,omitempty" json:"connection_load_balance,omitempty" mapstructure:"connection_load_balance"`
	BackupServerNode      string `yaml:"backup_server_node,omitempty"      json:"backup_server_node,omitempty"      mapstructure:"backup_server_node"`
}

func (c VerticaConnection) GetName() string {
	return c.Name
}

type SurveyMonkeyConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	AccessToken        string `yaml:"access_token,omitempty" json:"access_token" mapstructure:"access_token" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
}

func (c SurveyMonkeyConnection) GetName() string {
	return c.Name
}

type TypeformConnection struct {
	ConnectionMetadata `yaml:",inline" mapstructure:",squash"`
	Token              string `yaml:"token,omitempty" json:"token" mapstructure:"token" sensitive:"true"`
	Region             string `yaml:"region,omitempty" json:"region,omitempty" mapstructure:"region"`
}

func (c TypeformConnection) GetName() string {
	return c.Name
}
