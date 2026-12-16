package ingestr

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAdaptySourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("adapty")
	require.NoError(t, err)
	require.Equal(t, "adapty", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasAnalytics, hasPaywalls bool
	for _, table := range source.Tables {
		switch table.Name {
		case "analytics?chart_id=<chart_id>":
			hasAnalytics = true
			require.Equal(t, "date", table.IncKey)
			require.Equal(t, "delete+insert", table.IncStrategy)
		case "paywalls":
			hasPaywalls = true
			require.Equal(t, "paywall_id", table.PrimaryKey)
			require.Equal(t, "updated_at", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		}
	}

	require.True(t, hasAnalytics)
	require.True(t, hasPaywalls)
}

func TestSklikSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("sklik")
	require.NoError(t, err)
	require.Equal(t, "sklik", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasCampaigns, hasCampaignStats, hasSearchQueries bool
	for _, table := range source.Tables {
		switch table.Name {
		case "campaigns":
			hasCampaigns = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "campaign_stats_daily":
			hasCampaignStats = true
			require.Equal(t, "id, date", table.PrimaryKey)
			require.Equal(t, "date", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "search_queries":
			hasSearchQueries = true
			require.Equal(t, "query, keyword_id, date", table.PrimaryKey)
			require.Equal(t, "date", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		}
	}

	require.True(t, hasCampaigns)
	require.True(t, hasCampaignStats)
	require.True(t, hasSearchQueries)
}

func TestCleverTapSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("clevertap")
	require.NoError(t, err)
	require.Equal(t, "clevertap", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasEvents, hasProfiles, hasContentBlocks bool
	for _, table := range source.Tables {
		switch table.Name {
		case "events":
			hasEvents = true
			require.Equal(t, "ts", table.IncKey)
			require.Equal(t, "delete+insert", table.IncStrategy)
		case "profiles":
			hasProfiles = true
			require.Equal(t, "object_id", table.PrimaryKey)
			require.Equal(t, "replace", table.IncStrategy)
		case "content_blocks":
			hasContentBlocks = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "updatedAt", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		}
	}

	require.True(t, hasEvents)
	require.True(t, hasProfiles)
	require.True(t, hasContentBlocks)
}

func TestOktaSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("okta")
	require.NoError(t, err)
	require.Equal(t, "okta", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasUsers, hasGroupMembers, hasApplicationUsers, hasSystemLogEvents, hasRoles bool
	for _, table := range source.Tables {
		switch table.Name {
		case "users":
			hasUsers = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "lastUpdated", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "group_members":
			hasGroupMembers = true
			require.Equal(t, "group_id,id", table.PrimaryKey)
			require.Equal(t, "replace", table.IncStrategy)
		case "application_users":
			hasApplicationUsers = true
			require.Equal(t, "app_id,id", table.PrimaryKey)
			require.Equal(t, "replace", table.IncStrategy)
		case "system_log_events":
			hasSystemLogEvents = true
			require.Equal(t, "uuid", table.PrimaryKey)
			require.Equal(t, "published", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "roles":
			hasRoles = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "replace", table.IncStrategy)
		}
	}

	require.True(t, hasUsers)
	require.True(t, hasGroupMembers)
	require.True(t, hasApplicationUsers)
	require.True(t, hasSystemLogEvents)
	require.True(t, hasRoles)
}

func TestSharePointSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("sharepoint")
	require.NoError(t, err)
	require.Equal(t, "sharepoint", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasExcelSheetExample, hasCSVExample bool
	for _, table := range source.Tables {
		switch table.Name {
		case "<path/to/file.xlsx>#sheet=<sheet_name>":
			hasExcelSheetExample = true
			require.Equal(t, "replace", table.IncStrategy)
		case "<path/to/file.csv>#csv,encoding=utf-16le,sep=tab":
			hasCSVExample = true
			require.Equal(t, "replace", table.IncStrategy)
		}
	}

	require.True(t, hasExcelSheetExample)
	require.True(t, hasCSVExample)
}

func TestRipestatSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("ripestat")
	require.NoError(t, err)
	require.Equal(t, "ripestat", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasASOverview, hasExampleResources bool
	for _, table := range source.Tables {
		switch table.Name {
		case "as-overview?resource=AS3333":
			hasASOverview = true
			require.Equal(t, "replace", table.IncStrategy)
		case "example-resources":
			hasExampleResources = true
			require.Equal(t, "replace", table.IncStrategy)
		}
	}

	require.True(t, hasASOverview)
	require.True(t, hasExampleResources)
}

func TestSumbleSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("sumble")
	require.NoError(t, err)
	require.Equal(t, "sumble", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasOrgLists, hasSignals, hasPrioritySignals bool
	for _, table := range source.Tables {
		switch table.Name {
		case "organization_lists":
			hasOrgLists = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "replace", table.IncStrategy)
		case "signals":
			hasSignals = true
			require.Equal(t, "_ingestr_id", table.PrimaryKey)
			require.Equal(t, "date", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "priority_signals":
			hasPrioritySignals = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "date", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		}
	}

	require.True(t, hasOrgLists)
	require.True(t, hasSignals)
	require.True(t, hasPrioritySignals)
}

func TestTwentySourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("twenty")
	require.NoError(t, err)
	require.Equal(t, "twenty", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasPeople, hasCustom bool
	for _, table := range source.Tables {
		switch table.Name {
		case "people":
			hasPeople = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "updatedAt", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "custom:<object_name>":
			hasCustom = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "updatedAt", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		}
	}

	require.True(t, hasPeople)
	require.True(t, hasCustom)
}

func TestAbraFlexiSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("abraflexi")
	require.NoError(t, err)
	require.Equal(t, "abraflexi", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasInvoices, hasAddressBook bool
	for _, table := range source.Tables {
		switch table.Name {
		case "faktura-vydana":
			hasInvoices = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "lastUpdate", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "adresar":
			hasAddressBook = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "lastUpdate", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		}
	}

	require.True(t, hasInvoices)
	require.True(t, hasAddressBook)
}

func TestExchangeRatesAPISourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("exchangeratesapi")
	require.NoError(t, err)
	require.Equal(t, "exchangeratesapi", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasExchangeRates, hasSymbols bool
	for _, table := range source.Tables {
		switch table.Name {
		case "exchange_rates":
			hasExchangeRates = true
			require.Equal(t, "date,base,currency", table.PrimaryKey)
			require.Equal(t, "date", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "symbols":
			hasSymbols = true
			require.Equal(t, "replace", table.IncStrategy)
		}
	}
	require.True(t, hasExchangeRates)
	require.True(t, hasSymbols)
}

func TestFakturoidSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("fakturoid")
	require.NoError(t, err)
	require.Equal(t, "fakturoid", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasInvoices, hasVatRates bool
	for _, table := range source.Tables {
		switch table.Name {
		case "invoices":
			hasInvoices = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "updated_at", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "invoices_vat_rates":
			hasVatRates = true
			require.Equal(t, "invoice_id,vat_rate", table.PrimaryKey)
		}
	}
	require.True(t, hasInvoices)
	require.True(t, hasVatRates)
}

func TestLumifySourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("lumify")
	require.NoError(t, err)
	require.Equal(t, "lumify", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasTeams, hasEvents bool
	for _, table := range source.Tables {
		switch table.Name {
		case "teams":
			hasTeams = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "replace", table.IncStrategy)
		case "events":
			hasEvents = true
			require.Equal(t, "merge", table.IncStrategy)
		}
	}
	require.True(t, hasTeams)
	require.True(t, hasEvents)
}

func TestBambooHRSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("bamboohr")
	require.NoError(t, err)
	require.Equal(t, "bamboohr", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasEmployees, hasTimesheet bool
	for _, table := range source.Tables {
		switch table.Name {
		case "employees":
			hasEmployees = true
			require.Equal(t, "employeeId", table.PrimaryKey)
			require.Equal(t, "replace", table.IncStrategy)
		case "timesheet_entries":
			hasTimesheet = true
			require.Equal(t, "date", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		}
	}
	require.True(t, hasEmployees)
	require.True(t, hasTimesheet)
}

func TestSatisMeterSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("satismeter")
	require.NoError(t, err)
	require.Equal(t, "satismeter", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasResponses, hasCampaigns, hasProject bool
	for _, table := range source.Tables {
		switch table.Name {
		case "responses":
			hasResponses = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "created", table.IncKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "campaigns":
			hasCampaigns = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "project":
			hasProject = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "merge", table.IncStrategy)
		}
	}

	require.True(t, hasResponses)
	require.True(t, hasCampaigns)
	require.True(t, hasProject)
}

func TestDeelSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("deel")
	require.NoError(t, err)
	require.Equal(t, "deel", source.Name)
	require.NotEmpty(t, source.Tables)

	var hasPeople, hasContractDetails, hasGrossToNet, hasCountries bool
	for _, table := range source.Tables {
		switch table.Name {
		case "people":
			hasPeople = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "contract_details":
			hasContractDetails = true
			require.Equal(t, "id", table.PrimaryKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "gross_to_net_reports":
			hasGrossToNet = true
			require.Equal(t, "payroll_cycle_id, contract_oid", table.PrimaryKey)
			require.Equal(t, "merge", table.IncStrategy)
		case "countries":
			hasCountries = true
			require.Equal(t, "code", table.PrimaryKey)
			require.Equal(t, "replace", table.IncStrategy)
		}
	}

	require.True(t, hasPeople)
	require.True(t, hasContractDetails)
	require.True(t, hasGrossToNet)
	require.True(t, hasCountries)
}

func TestYFinanceSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("yfinance")
	require.NoError(t, err)
	require.Equal(t, "yfinance", source.Name)

	tables := map[string]*SourceTable{}
	for _, table := range source.Tables {
		tables[table.Name] = table
	}

	require.Contains(t, tables, "history:AAPL,MSFT")
	require.Equal(t, "symbol,interval,date", tables["history:AAPL,MSFT"].PrimaryKey)
	require.Equal(t, "merge", tables["history:AAPL,MSFT"].IncStrategy)
	require.Contains(t, tables, "quotes:AAPL,MSFT")
	require.Equal(t, "replace", tables["quotes:AAPL,MSFT"].IncStrategy)
}

func TestCouchDBSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("couchdb")
	require.NoError(t, err)
	require.Equal(t, "couchdb", source.Name)
	require.Len(t, source.Tables, 1)

	table := source.Tables[0]
	require.Equal(t, "<database_name>", table.Name)
	require.Equal(t, "_id", table.PrimaryKey)
	require.Empty(t, table.IncKey)
	require.Equal(t, "replace", table.IncStrategy)
}

func TestGitHubSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("github")
	require.NoError(t, err)

	byName := make(map[string]*SourceTable, len(source.Tables))
	for _, table := range source.Tables {
		byName[table.Name] = table
	}
	for _, name := range []string{"commits", "commits:<repo>,<owner>/<repo>,<owner>/*", "pull_requests", "pull_requests:<repo>,<owner>/<repo>,<owner>/*", "repositories"} {
		require.Contains(t, byName, name)
	}

	require.Equal(t, "sha", byName["commits"].PrimaryKey)
	require.Equal(t, "repo, sha", byName["commits:<repo>,<owner>/<repo>,<owner>/*"].PrimaryKey)
	require.Equal(t, "committed_at", byName["commits:<repo>,<owner>/<repo>,<owner>/*"].IncKey)
	require.Equal(t, "id", byName["repositories"].PrimaryKey)
	require.Equal(t, "replace", byName["repositories"].IncStrategy)
	for _, name := range []string{"pull_requests", "pull_requests:<repo>,<owner>/<repo>,<owner>/*"} {
		require.Equal(t, "url", byName[name].PrimaryKey)
		require.Equal(t, "updated_at", byName[name].IncKey)
		require.Equal(t, "merge", byName[name].IncStrategy)
	}
}

func TestOdooSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("odoo")
	require.NoError(t, err)
	require.Equal(t, "odoo", source.Name)
	// 41 named tables plus the free-form <model_name> entry.
	require.Len(t, source.Tables, 42)

	names := make([]string, 0, len(source.Tables))
	for _, table := range source.Tables {
		names = append(names, table.Name)
		require.Equal(t, "id", table.PrimaryKey, table.Name)
		require.Equal(t, "write_date", table.IncKey, table.Name)
		require.Equal(t, "merge", table.IncStrategy, table.Name)
	}

	for _, name := range []string{"partners", "sale_orders", "account_move_lines", "stock_quants", "messages", "<model_name>"} {
		require.Contains(t, names, name)
	}
}

func TestBreezyHRAndPrivatusSourceTables(t *testing.T) {
	t.Parallel()

	breezy, err := GetSourceTables("breezyhr")
	require.NoError(t, err)
	require.Len(t, breezy.Tables, 13)
	for _, table := range breezy.Tables {
		if table.Name == "position_stream" {
			require.Equal(t, "timestamp", table.IncKey)
			require.Equal(t, "delete+insert", table.IncStrategy)
			continue
		}
		require.Equal(t, "replace", table.IncStrategy, table.Name)
	}

	privatus, err := GetSourceTables("privatus")
	require.NoError(t, err)
	require.Len(t, privatus.Tables, 9)
	byName := map[string]*SourceTable{}
	for _, table := range privatus.Tables {
		byName[table.Name] = table
	}
	require.Equal(t, "site_id,date,goal_id", byName["goal_conversions"].PrimaryKey)
	require.Equal(t, "date", byName["breakdown:<dimension>"].IncKey)
	require.Equal(t, "replace", byName["sites"].IncStrategy)
}

func TestPeeringDBSourceTables(t *testing.T) {
	t.Parallel()

	source, err := GetSourceTables("peeringdb")
	require.NoError(t, err)
	require.Len(t, source.Tables, 13)
	for _, table := range source.Tables {
		require.Equal(t, "id", table.PrimaryKey, table.Name)
		require.Equal(t, "updated", table.IncKey, table.Name)
		require.Equal(t, "merge", table.IncStrategy, table.Name)
	}
}

func TestBrevoSourceTables(t *testing.T) {
	t.Parallel()

	brevo, err := GetSourceTables("brevo")
	require.NoError(t, err)
	require.Len(t, brevo.Tables, 22)

	byName := map[string]*SourceTable{}
	for _, table := range brevo.Tables {
		byName[table.Name] = table
	}
	require.Equal(t, "category,name", byName["contact_attributes"].PrimaryKey)
	require.Equal(t, "email", byName["blocked_contacts"].PrimaryKey)
	require.Equal(t, "updatedAt", byName["orders"].IncKey)
	require.Equal(t, "merge", byName["contacts"].IncStrategy)
	require.Equal(t, "date", byName["transactional_email_reports"].IncKey)
	require.Empty(t, byName["custom_events"].PrimaryKey)
	require.Equal(t, "delete+insert", byName["whatsapp_events"].IncStrategy)
	require.Equal(t, "replace", byName["whatsapp_campaigns"].IncStrategy)
}

func TestNewIngestrSourceTables(t *testing.T) {
	t.Parallel()

	tests := []struct {
		source      string
		tableCount  int
		table       string
		primaryKey  string
		incKey      string
		incStrategy string
	}{
		{"gong", 7, "stats_interaction", "userId,date", "date", "delete+insert"},
		{"outreach", 12, "prospects", "id", "updatedAt", "merge"},
		{"confluence", 7, "page_versions", "page_id,number", "createdAt", "merge"},
		{"sageintacct", 21, "gl_account_activity", "", "entryDate", "delete+insert"},
		{"avalara", 5, "transactions", "id", "modifiedDate", "merge"},
		{"11x", 6, "outcomes", "agentId,outcomeDefinitionId", "", "replace"},
		{"pitchapi", 17, "match_stats", "match_id,period,group_name,key", "date", "delete+insert"},
		{"vitally", 14, "custom_fields", "", "", "replace"},
		{"jira", 12, "worklogs", "id", "updated", "merge"},
		{"taskade", 4, "tasks", "projectId,id", "", "replace"},
		{"concur", 7, "purchase_order_receipts", "PurchaseOrderNumber,LineItemExternalID,GoodsReceiptNumber", "", "replace"},
	}

	for _, tt := range tests {
		t.Run(tt.source, func(t *testing.T) {
			t.Parallel()

			source, err := GetSourceTables(tt.source)
			require.NoError(t, err)
			require.Len(t, source.Tables, tt.tableCount)

			var found *SourceTable
			for _, table := range source.Tables {
				if table.Name == tt.table {
					found = table
				}
			}
			require.NotNil(t, found)
			require.Equal(t, tt.primaryKey, found.PrimaryKey)
			require.Equal(t, tt.incKey, found.IncKey)
			require.Equal(t, tt.incStrategy, found.IncStrategy)
		})
	}
}
