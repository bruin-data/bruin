package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	path2 "path"
	"text/tabwriter"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/git"
	errors2 "github.com/pkg/errors"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
)

func MoveConnectionToVault() *cli.Command {
	return &cli.Command{
		Name:   "move-to-vault",
		Usage:  "move a connection's settings into a new vault item and link the connection to it",
		Hidden: true,
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "environment",
				Aliases:  []string{"e", "env"},
				Usage:    "the environment of the connection",
				Required: true,
			},
			&cli.StringFlag{
				Name:     "name",
				Aliases:  []string{"n"},
				Usage:    "the name of the connection to move",
				Required: true,
			},
			&cli.StringFlag{
				Name:     "vault",
				Usage:    "the vault to create the item in, such as op://lessmore_dev",
				Required: true,
			},
			&cli.BoolFlag{
				Name:  "dry-run",
				Usage: "show what would move and what would stay in the config file, without changing anything",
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
			defer RecoverFromPanic()
			output := c.String("output")

			if !c.Bool("dry-run") {
				printErrorForOutput(output, errors.New("only --dry-run is available for now"))
				return cli.Exit("", 1)
			}

			configFilePath := c.String("config-file")
			if configFilePath == "" {
				repoRoot, err := git.FindRepoFromPath(".")
				if err != nil {
					printErrorForOutput(output, errors2.Wrap(err, "failed to find the git repository root"))
					return cli.Exit("", 1)
				}
				configFilePath = path2.Join(repoRoot.Path, ".bruin.yml")
			}

			cm, err := config.LoadFromFileOrEnv(afero.NewOsFs(), configFilePath)
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to load the config file"))
				return cli.Exit("", 1)
			}

			plan, err := cm.PlanVaultMove(c.String("environment"), c.String("name"), c.String("vault"))
			if err != nil {
				printErrorForOutput(output, err)
				return cli.Exit("", 1)
			}

			if output == "json" {
				js, err := json.Marshal(plan)
				if err != nil {
					printErrorJSON(err)
					return cli.Exit("", 1)
				}
				fmt.Println(string(js))
				return nil
			}
			printVaultMovePlan(os.Stdout, plan)
			return nil
		},
	}
}

func printVaultMovePlan(out io.Writer, plan *config.VaultMovePlan) {
	fmt.Fprintf(out, "Moving '%s' (%s) in environment '%s' would link it to %s\n", plan.Name, plan.Type, plan.Environment, plan.Link)

	fmt.Fprintln(out, "\nMoves to the item:")
	for _, setting := range plan.Moves {
		if setting.Secret {
			fmt.Fprintf(out, "  %s (secret)\n", setting.Name)
		} else {
			fmt.Fprintf(out, "  %s\n", setting.Name)
		}
	}

	if len(plan.Stays) > 0 {
		fmt.Fprintln(out, "\nStays in the config file:")
		w := tabwriter.NewWriter(out, 0, 0, 3, ' ', 0)
		for _, setting := range plan.Stays {
			fmt.Fprintf(w, "  %s\t%s\n", setting.Name, setting.Reason)
		}
		_ = w.Flush()
	}

	for _, warning := range plan.Warnings {
		fmt.Fprintf(out, "\nWarning: %s\n", warning)
	}
}
