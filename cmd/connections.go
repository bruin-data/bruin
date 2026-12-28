package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	path2 "path"
	"strings"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/jedib0t/go-pretty/v6/table"
	errors2 "github.com/pkg/errors"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
	"golang.org/x/term"
)

const defaultEnvironmentName = "default"

func Connections() *cli.Command {
	return &cli.Command{
		Name: "connections",
		Commands: []*cli.Command{
			ListConnections(),
			AddConnection(),
			DeleteConnection(),
			PingConnection(),
			ListVaults(),
			MoveConnectionToVault(),
		},
	}
}

func ListConnections() *cli.Command {
	return &cli.Command{
		Name:      "list",
		Usage:     "list connections defined in a Bruin project",
		ArgsUsage: "[path to project root, defaults to current folder]",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "output",
				Aliases: []string{"o"},
				Usage:   "the output type, possible values are: plain",
			},
			// JSON output carries secret values, so it sits behind a hidden flag that agents exploring the CLI won't find.
			&cli.BoolFlag{
				Name:   "dangerously-output-json",
				Hidden: true,
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
			&cli.BoolFlag{
				Name:   "as-written",
				Usage:  "show text settings as the config file writes them, keeping ${VAR} references and relative paths, instead of the values they turn into",
				Hidden: true,
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			r := ConnectionsCommand{}

			output := c.String("output")
			if output == "json" {
				printErrorForOutput(output, errors.New("connections list does not print JSON, since it would include secret values; run it without -o to see each connection's type and which fields are set"))
				return cli.Exit("", 1)
			}
			if c.Bool("dangerously-output-json") {
				output = "json"
			}

			path := "."
			if c.Args().Present() {
				path = c.Args().First()
			}

			configFilePath := c.String("config-file")
			// A secrets backend lists connections from the backend itself, so skip
			// local .bruin.yml discovery (which would otherwise require a git repo).
			if configFilePath == "" && secretsBackendFromContext(ctx) == "" {
				repoRoot, err := git.FindRepoFromPath(path)
				if err != nil {
					printErrorForOutput(output, errors2.Wrap(err, "failed to find the git repository root"))
					return cli.Exit("", 1)
				}

				configFilePath = path2.Join(repoRoot.Path, ".bruin.yml")
			}

			return r.ListConnections(ctx, path, output, c.String("environment"), configFilePath, c.String("config-file") != "", c.Bool("as-written"))
		},
	}
}

func AddConnection() *cli.Command {
	return &cli.Command{
		Name:  "add",
		Usage: "add a new connection to a Bruin project",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"e", "env"},
				Usage:   "the name of the environment to add the connection to",
			},
			&cli.StringFlag{
				Name:  "name",
				Usage: "the name of the connection",
			},
			&cli.StringFlag{
				Name:  "type",
				Usage: "the type of the connection",
			},
			&cli.StringFlag{
				Name:  "credentials",
				Usage: "the JSON object containing the credentials",
			},
			&cli.StringFlag{
				Name:    "output",
				Aliases: []string{"o"},
				Usage:   "the output type, possible values are: plain, json",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			hasEnv := c.IsSet("environment")
			hasName := c.IsSet("name")
			hasType := c.IsSet("type")
			hasCreds := c.IsSet("credentials")

			flagCount := 0
			for _, set := range []bool{hasEnv, hasName, hasType, hasCreds} {
				if set {
					flagCount++
				}
			}

			// No flags provided: launch interactive TUI if in a terminal
			if flagCount == 0 {
				if term.IsTerminal(int(os.Stdin.Fd())) { //nolint:gosec // Fd() returns uintptr, safe to convert to int for terminal check
					return runInteractiveAddConnection(c)
				}
				errorPrinter.Println("No flags provided and not running in a terminal. Use --environment, --name, --type, and --credentials flags.")
				return cli.Exit("", 1)
			}

			// Partial flags: error
			if flagCount < 4 {
				errorPrinter.Println("All of --environment, --name, --type, and --credentials flags must be provided together, or omit all flags for interactive mode.")
				return cli.Exit("", 1)
			}

			// All flags provided: existing non-interactive path
			path := "."
			if c.Args().Present() {
				path = c.Args().First()
			}

			environment := c.String("environment")
			name := c.String("name")
			connType := c.String("type")
			credentials := c.String("credentials")
			output := c.String("output")

			defer RecoverFromPanic()

			configFilePath := c.String("config-file")
			if configFilePath == "" {
				repoRoot, err := git.FindRepoFromPath(path)
				if err != nil {
					printErrorForOutput(output, errors2.Wrap(err, "failed to find the git repository root"))
					return cli.Exit("", 1)
				}

				configFilePath = path2.Join(repoRoot.Path, ".bruin.yml")
			}

			cm, err := loadConfig(afero.NewOsFs(), configFilePath, c.String("config-file") != "")
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to load or create config"))
				return cli.Exit("", 1)
			}

			// Check if the environment exists
			if _, exists := cm.Environments[environment]; !exists {
				printErrorForOutput(output, fmt.Errorf("environment '%s' does not exist", environment))
				return cli.Exit("", 1)
			}

			// Check if a connection with the same name already exists in the environment
			if cm.Environments[environment].Connections.Exists(name) {
				printErrorForOutput(output, fmt.Errorf("a connection named '%s' already exists in the '%s' environment", name, environment))
				return cli.Exit("", 1)
			}

			var creds map[string]interface{}
			if err := json.Unmarshal([]byte(credentials), &creds); err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to parse credentials JSON"))
				return cli.Exit("", 1)
			}

			if err := cm.AddConnection(environment, name, connType, creds); err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to add connection"))
				return cli.Exit("", 1)
			}

			err = cm.Persist()
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to persist config"))
				return cli.Exit("", 1)
			}

			if output == "json" {
				return nil
			}

			infoPrinter.Printf("Successfully added connection: %s\n", name)
			return nil
		},
	}
}

func DeleteConnection() *cli.Command {
	return &cli.Command{
		Name:  "delete",
		Usage: "Delete a connection from an environment",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "environment",
				Aliases:  []string{"e", "env"},
				Usage:    "the name of the environment to delete the connection from",
				Required: true,
			},
			&cli.StringFlag{
				Name:     "name",
				Aliases:  []string{"n"},
				Usage:    "the name of the connection to delete",
				Required: true,
			},
			&cli.StringFlag{
				Name:        "output",
				Aliases:     []string{"o"},
				DefaultText: "plain",
				Usage:       "the output type, possible values are: plain, json",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			environment := c.String("environment")
			name := c.String("name")
			output := c.String("output")

			configFilePath := c.String("config-file")
			if configFilePath == "" {
				repoRoot, err := git.FindRepoFromPath(".")
				if err != nil {
					printErrorForOutput(output, errors2.Wrap(err, "failed to find the git repository root"))
					return cli.Exit("", 1)
				}

				configFilePath = path2.Join(repoRoot.Path, ".bruin.yml")
			}

			cm, err := loadConfig(afero.NewOsFs(), configFilePath, c.String("config-file") != "")
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to load or create config"))
				return cli.Exit("", 1)
			}

			err = cm.DeleteConnection(environment, name)
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to delete connection"))
				return cli.Exit("", 1)
			}

			err = cm.Persist()
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to persist config"))
				return cli.Exit("", 1)
			}

			if output == "json" {
				jsonOutput := map[string]string{
					"status":  "success",
					"message": fmt.Sprintf("Successfully deleted connection: %s from environment: %s", name, environment),
				}
				jsonBytes, err := json.Marshal(jsonOutput)
				if err != nil {
					printErrorForOutput(output, errors2.Wrap(err, "failed to marshal JSON"))
					return cli.Exit("", 1)
				}
				fmt.Println(string(jsonBytes))
				return nil
			}

			infoPrinter.Printf("Successfully deleted connection: %s from environment: %s\n", name, environment)
			return nil
		},
	}
}

type ConnectionsCommand struct{}

func (r *ConnectionsCommand) ListConnections(ctx context.Context, pathToProject, output, environment, configFilePath string, requireExistingConfig, asWritten bool) error {
	defer RecoverFromPanic()

	var cm *config.Config
	if backend := secretsBackendFromContext(ctx); backend != "" {
		loaded, err := loadConfigFromSecretsBackend(ctx, environment)
		if err != nil {
			printErrorForOutput(output, errors2.Wrapf(err, "failed to list connections from secrets backend %q", backend))
			return cli.Exit("", 1)
		}
		cm = loaded
	} else {
		loaded, err := loadConfig(afero.NewOsFs(), configFilePath, requireExistingConfig)
		if err != nil {
			errorPrinter.Printf("Failed to load or create the config file: %v\n", err)
			return cli.Exit("", 1)
		}
		cm = loaded
	}

	if output == "json" {
		if environment != "" {
			// Check if the specified environment exists
			env, exists := cm.Environments[environment]
			if !exists {
				errorPrinter.Printf("Environment '%s' not found.\n", environment)
				return cli.Exit("", 1)
			}

			var connections any = env.Connections
			if asWritten {
				written, err := cm.ConnectionsAsWritten()
				if err != nil {
					printErrorJSON(err)
					return cli.Exit("", 1)
				}
				connections = written[environment]
			}

			// Construct the output structure to include the environment name
			envOutput := map[string]interface{}{
				environment: map[string]interface{}{
					"connections": connections,
				},
			}

			// Marshal the structured output to JSON
			js, err := json.Marshal(envOutput)
			if err != nil {
				printErrorJSON(err)
				return cli.Exit("", 1)
			}

			fmt.Println(string(js))
			return nil
		}

		// Marshal the entire configuration if no specific environment is specified
		marshal := func() ([]byte, error) { return json.Marshal(cm) }
		if asWritten {
			marshal = cm.MarshalJSONAsWritten
		}
		js, err := marshal()
		if err != nil {
			printErrorJSON(err)
			return cli.Exit("", 1)
		}

		fmt.Println(string(js))
		return nil
	}

	envs := cm.Environments
	if environment != "" {
		env, exists := cm.Environments[environment]
		if !exists {
			errorPrinter.Printf("Environment '%s' not found.\n", environment)
			return cli.Exit("", 1)
		}
		envs = map[string]config.Environment{environment: env}
	}

	for envName, env := range envs {
		fmt.Println()
		infoPrinter.Printf("Environment: %s\n", envName)

		t := table.NewWriter()
		t.SetOutputMirror(os.Stdout)
		t.AppendHeader(table.Row{"Type", "Name", "Filled Fields"})

		for name, connType := range env.Connections.ConnectionsSummaryList() {
			t.AppendRow(table.Row{connType, name, strings.Join(env.Connections.FilledFieldsForConnection(name), ", ")})
		}
		t.Render()
		fmt.Println()
	}

	return nil
}

// loadConfigFromSecretsBackend builds an in-memory config.Config from the active
// secrets backend so `connections list` can enumerate connections without a local .bruin.yml.
func loadConfigFromSecretsBackend(ctx context.Context, environment string) (*config.Config, error) {
	manager, errs := connectionManagerFromConfig(ctx, nil, makeLogger(false))
	if len(errs) > 0 {
		return nil, errs[0]
	}

	lister, ok := manager.(config.ConnectionsConfigGetter)
	if !ok {
		return nil, errors.New("the configured secrets backend does not support listing connections")
	}

	connections, err := lister.GetConnectionsConfig()
	if err != nil {
		return nil, err
	}

	envName := environment
	if envName == "" {
		envName = defaultEnvironmentName
	}
	env := config.Environment{Connections: connections}

	return &config.Config{
		Environments:            map[string]config.Environment{envName: env},
		SelectedEnvironmentName: envName,
		SelectedEnvironment:     &env,
		DefaultEnvironmentName:  envName,
	}, nil
}

func printErrorForOutput(output string, err error) {
	if output == "json" {
		printErrorJSON(err)
	} else {
		errorPrinter.Println(err.Error())
	}
}

func PingConnection() *cli.Command {
	return &cli.Command{
		Name:      "test",
		Usage:     "Test the validity of a connection in an environment",
		ArgsUsage: "[connection name]",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"e", "env"},
				Usage:   "the name of the environment (e.g., dev, prod). If not specified, the default environment will be used",
			},
			&cli.StringFlag{
				Name:   "type",
				Usage:  "deprecated: connection type is now automatically detected",
				Hidden: true,
			},
			&cli.StringFlag{
				Name:    "name",
				Aliases: []string{"n", "connection", "c"},
				Usage:   "the name of the connection to test",
			},
			&cli.StringFlag{
				Name:        "output",
				Aliases:     []string{"o"},
				DefaultText: "plain",
				Usage:       "the output type, possible values are: plain, json",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			// Extract command-line arguments
			environment := c.String("environment")
			name := c.String("name")
			if name == "" {
				name = c.Args().Get(0)
			}
			output := c.String("output")
			if name == "" {
				printErrorForOutput(output, errors.New("connection name is required"))
				return cli.Exit("", 1)
			}

			repoRoot, err := git.FindRepoFromPath(".")
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to find the git repository root"))
				return cli.Exit("", 1)
			}

			configFilePath := c.String("config-file")
			if configFilePath == "" {
				configFilePath = path2.Join(repoRoot.Path, ".bruin.yml")
			}

			cm, err := loadConfig(afero.NewOsFs(), configFilePath, c.String("config-file") != "")
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to load or create config"))
				return cli.Exit("", 1)
			}
			if environment == "" {
				environment = cm.DefaultEnvironmentName
			}
			err = cm.SelectEnvironment(environment)
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to select the environment"))
				return cli.Exit("", 1)
			}
			ctx = context.WithValue(ctx, config.ConfigFilePathContextKey, configFilePath)
			ctx = context.WithValue(ctx, config.EnvironmentNameContextKey, cm.SelectedEnvironmentName)
			manager, errs := connectionManagerFromConfig(ctx, cm, makeLogger(false))
			if len(errs) > 0 {
				// Handle each error in the errs slice
				for _, err := range errs {
					printErrorForOutput(output, errors2.Wrap(err, "failed to create connection manager"))
				}
				return cli.Exit("", 1)
			}

			conn := manager.GetConnection(name)
			if conn == nil {
				printErrorForOutput(output, config.NewConnectionNotFoundError(ctx, "", name))
				return cli.Exit("", 1)
			}

			if tester, ok := conn.(interface {
				Ping(ctx context.Context) error
			}); ok {
				testErr := tester.Ping(query.WithQueryType(ctx, query.QueryTypePing))
				if testErr != nil {
					printErrorForOutput(output, errors2.Wrap(testErr, fmt.Sprintf("failed to test connection '%s'", name)))
					return cli.Exit("", 1)
				}
			} else {
				infoPrinter.Printf("Connection '%s' does not support testing yet.\n", name)
				return nil
			}

			if output == "json" {
				jsonOutput := map[string]string{
					"status": "success",
				}
				jsonBytes, err := json.Marshal(jsonOutput)
				if err != nil {
					printErrorForOutput(output, errors2.Wrap(err, "failed to marshal JSON"))
					return cli.Exit("", 1)
				}
				fmt.Println(string(jsonBytes))
			} else {
				infoPrinter.Printf("Successfully tested connection '%s' in environment: %s\n", name, environment)
			}

			return nil
		},
	}
}

// CreateVault inherits --provider and --output from the vaults command.
func CreateVault() *cli.Command {
	return &cli.Command{
		Name:  "create",
		Usage: "create a vault to link connections to; only you can open it until you share it in the provider",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "name",
				Aliases:  []string{"n"},
				Required: true,
				Usage:    "the name of the vault",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			defer RecoverFromPanic()
			output := c.String("output")

			vault, err := config.CreateVault(ctx, c.String("provider"), c.String("name"))
			if err != nil {
				printErrorForOutput(output, err)
				return cli.Exit("", 1)
			}

			if output == "json" {
				js, err := json.Marshal(vault)
				if err != nil {
					printErrorJSON(err)
					return cli.Exit("", 1)
				}
				fmt.Println(string(js))
				return nil
			}
			fmt.Printf("Created the vault '%s'. Link connections to its items with %s/<item>.\n", vault.Name, vault.URI)
			fmt.Println("Only you can open it for now; share it with your team in the provider.")
			return nil
		},
	}
}

func ListVaults() *cli.Command {
	return &cli.Command{
		Name:     "vaults",
		Usage:    "list the vaults you can link connections to with bruin_external_vault",
		Commands: []*cli.Command{CreateVault()},
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:  "provider",
				Value: "op",
				Usage: "the vault provider: op for 1Password",
			},
			&cli.StringFlag{
				Name:        "output",
				Aliases:     []string{"o"},
				DefaultText: "plain",
				Usage:       "the output type, possible values are: plain, json",
			},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			defer RecoverFromPanic()
			output := c.String("output")

			vaults, err := config.ListVaults(ctx, c.String("provider"))
			if err != nil {
				printErrorForOutput(output, err)
				return cli.Exit("", 1)
			}

			if output == "json" {
				js, err := json.Marshal(vaults)
				if err != nil {
					printErrorJSON(err)
					return cli.Exit("", 1)
				}
				fmt.Println(string(js))
				return nil
			}

			for _, vault := range vaults {
				fmt.Printf("%s\t%s\n", vault.URI, vault.Name)
			}
			return nil
		},
	}
}
