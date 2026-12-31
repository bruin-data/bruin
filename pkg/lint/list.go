package lint

import (
	"slices"

	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/glossary"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/python"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/samber/lo"
	"github.com/spf13/afero"
)

type repoFinder interface {
	Repo(path string) (*git.Repo, error)
}

func GetRules(fs afero.Fs, finder repoFinder, excludeWarnings bool, parser sqlparser.Parser, cacheFoundGlossary bool) ([]Rule, error) {
	gr := GlossaryChecker{
		gr: &glossary.GlossaryReader{
			RepoFinder: finder,
			FileNames:  []string{"glossary.yml", "glossary.yaml"},
		},
		cacheFoundGlossary: cacheFoundGlossary,
	}

	yamlFileValidator := WarnRegularYamlFiles{fs: fs}
	unknownFieldsValidator := validateUnknownYAMLFields{fs: fs}

	rules := []Rule{
		&SimpleRule{
			Identifier:       "task-name-valid",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureTaskNameIsValidForASingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "asset-name-component-count",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureAssetNameComponentCountIsValid,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "task-name-unique",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        EnsureTaskNameIsUnique,
			AssetValidator:   EnsureTaskNameIsUniqueForASingleAsset,
			ApplicableLevels: []Level{LevelPipeline, LevelAsset},
		},
		&SimpleRule{
			Identifier:       "dependency-exists",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureDependencyExistsForASingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-executable-file",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureExecutableFileIsValidForASingleAsset(fs),
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-pipeline-schedule",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        EnsurePipelineScheduleIsValidCron,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "valid-pipeline-name",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        EnsurePipelineNameIsValid,
			ApplicableLevels: []Level{LevelPipeline},
		},

		&SimpleRule{
			Identifier:       "valid-task-type",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureTypeIsCorrectForASingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "secret-mapping-key-exists",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureSecretMappingsHaveKeyForASingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "acyclic-pipeline",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        EnsurePipelineHasNoCycles,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "valid-pipeline-notifications",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        EnsurePipelineNotificationsAreValid,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "valid-asset-notifications",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureAssetNotificationsAreValid,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "materialization-config",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureMaterializationValuesAreValidForSingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "time-granularity-matches-column-type",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			AssetValidator:   WarnTimeGranularityColumnTypeMismatch,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "bigquery-table-options",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureBigQueryTableOptionsAreValid,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "snowflake-table-options",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureSnowflakeTableOptionsAreValid,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "databricks-table-options",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureDatabricksTableOptionsAreValid,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "starrocks-table-options",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureStarRocksTableOptionsAreValid,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "duckdb-table-options",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureDuckDBTableOptionsAreValid,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "athena-table-options",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureAthenaTableOptionsAreValid,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-snowflake-query-sensor",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureSnowflakeSensorHasQueryParameterForASingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		}, &SimpleRule{
			Identifier:       "valid-bigquery-query-sensor",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureBigQueryQuerySensorHasQueryParameterForASingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-table-sensor-table",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   ValidateTableSensorTableParameter,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-sensor-timeout",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   ValidateSensorTimeout,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-ingestr",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureIngestrAssetIsValidForASingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "ingestr-cdc-mode-deprecated",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			AssetValidator:   WarnIngestrCDCModeDeprecated,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "ingestr-destination-table-on-queryable",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureIngestrDestinationTableNotSetForQueryable,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-pipeline-start-date",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        EnsurePipelineStartDateIsValid,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "valid-asset-start-date",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureAssetStartDateIsValid,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-entity-references",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   gr.EnsureAssetEntitiesExistInGlossary,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-parent-domains",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        gr.EnsureParentDomainsExistInGlossary,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "duplicate-column-names",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   ValidateDuplicateColumnNames,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-column-metadata",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   ValidateColumnMetadata,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "blocking-relationships-check-references-downstream",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			AssetValidator:   WarnBlockingRelationshipsCheckReferencesDownstream,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "duplicate-tags",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   ValidateDuplicateTags,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "custom-check-query-exists",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   ValidateCustomCheckQueryExists,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "assets-directory-exist",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			Validator:        ValidateAssetDirectoryExist,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "assets-python-validation",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   ValidatePythonAssetMaterialization,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "script-hooks-unsupported",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   ValidateScriptAssetHooksUnsupported,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "default-hooks-applicable-types",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        ValidateDefaultHookApplicableTypes,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "asset-hooks-applicable-type-ignored",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			AssetValidator:   WarnAssetHookApplicableTypeIgnored,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "emr-serverless-spark-validation",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   ValidateEMRServerlessAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-asset-tier",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureAssetTierIsValidForASingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-timeout",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        EnsurePipelineDefaultTimeoutIsValid,
			AssetValidator:   EnsureAssetTimeoutIsValidForASingleAsset,
			ApplicableLevels: []Level{LevelPipeline, LevelAsset},
		},
		&SimpleRule{
			Identifier:       "valid-start-delay",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureStartDelayIsValidForASingleAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "start-delay-reaches-next-run",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			AssetValidator:   WarnStartDelayReachesNextRun,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "plain-yaml-files",
			Fast:             false,
			Severity:         ValidatorSeverityWarning,
			Validator:        yamlFileValidator.WarnRegularYamlFilesInRepo,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "valid-variables",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        ValidateVariables,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "valid-variable-schemas",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			Validator:        ValidateVariableSchemas,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "valid-pipeline-concurrency",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        EnsurePipelineConcurrencyIsValid,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "valid-pipeline-max-active-steps",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        EnsurePipelineMaxActiveStepsIsValid,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "unknown-pipeline-fields",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			Validator:        unknownFieldsValidator.ValidatePipeline,
			ApplicableLevels: []Level{LevelPipeline},
		},
		&SimpleRule{
			Identifier:       "unknown-asset-fields",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			AssetValidator:   unknownFieldsValidator.ValidateAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:             "cross-pipeline-uri-dependencies",
			Fast:                   true,
			Severity:               ValidatorSeverityWarning,
			CrossPipelineValidator: ValidateCrossPipelineURIDependencies,
			ApplicableLevels:       []Level{LevelCrossPipeline},
		},
		&SimpleRule{
			Identifier:       "valid-time-interval",
			Fast:             false,
			Severity:         ValidatorSeverityCritical,
			AssetValidator:   EnsureTimeIntervalIsValidForAsset,
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "insert-by-name-columns",
			Fast:             true,
			Severity:         ValidatorSeverityWarning,
			AssetValidator:   WarnColumnsWithoutNames(jinja.NewRendererWithYesterday("your-pipeline", "some-run-id")),
			ApplicableLevels: []Level{LevelAsset},
		},
		&SimpleRule{
			Identifier:       "semantic-layer-valid",
			Fast:             true,
			Severity:         ValidatorSeverityCritical,
			Validator:        newSemanticLayerChecker(fs, finder).Validate,
			AssetValidator:   newSemanticLayerChecker(fs, finder).ValidateAsset,
			ApplicableLevels: []Level{LevelPipeline, LevelAsset},
		},
	}

	if parser != nil {
		rules = append(rules, UsedTableValidatorRule{
			renderer:        jinja.NewRendererWithYesterday("your-pipeline", "some-run-id"),
			parser:          parser,
			excludeWarnings: excludeWarnings,
		})
	}

	if excludeWarnings {
		return lo.Filter(rules, func(rule Rule, index int) bool {
			return rule.GetSeverity() != ValidatorSeverityWarning
		}), nil
	}

	return rules, nil
}

func GetCustomCheckQueryDryRunRule(connectionManager connectionManager, renderer jinja.RendererInterface) *SimpleRule {
	return &SimpleRule{
		Identifier:       "custom-check-query-dry-run",
		Fast:             false,
		Severity:         ValidatorSeverityCritical,
		AssetValidator:   ValidateCustomCheckQueryDryRun(connectionManager, renderer),
		ApplicableLevels: []Level{LevelAsset},
	}
}

func GetInferenceCheckPlatformRule(connections python.ConnectionTypeGetter) *SimpleRule {
	return &SimpleRule{
		Identifier:       "inference-check-platform",
		Fast:             true,
		Severity:         ValidatorSeverityCritical,
		AssetValidator:   ValidateInferenceCheckPlatform(connections),
		ApplicableLevels: []Level{LevelAsset},
	}
}

func GetHookQueryDryRunRule(connectionManager connectionManager) *SimpleRule {
	return &SimpleRule{
		Identifier:       "hook-query-dry-run",
		Fast:             false,
		Severity:         ValidatorSeverityCritical,
		AssetValidator:   ValidateHookQueryDryRun(connectionManager),
		ApplicableLevels: []Level{LevelAsset},
	}
}

func FilterRulesByLevel(rules []Rule, level Level) []Rule {
	filtered := make([]Rule, 0, len(rules))
	for _, rule := range rules {
		if slices.Contains(rule.GetApplicableLevels(), level) {
			filtered = append(filtered, rule)
		}
	}

	return filtered
}

func FilterRulesBySpeed(rules []Rule, fast bool) []Rule {
	filtered := make([]Rule, 0, len(rules))
	for _, rule := range rules {
		if rule.IsFast() == fast {
			filtered = append(filtered, rule)
		}
	}
	return filtered
}
