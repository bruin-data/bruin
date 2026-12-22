package cmd

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	path2 "path"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/git"
	errors2 "github.com/pkg/errors"
	"github.com/spf13/afero"
	"github.com/urfave/cli/v3"
	"golang.org/x/term"
)

func MoveConnectionToVault() *cli.Command {
	return &cli.Command{
		Name:  "move-to-vault",
		Usage: "move connections' settings into new vault items and link the connections to them",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:     "environment",
				Aliases:  []string{"e", "env"},
				Usage:    "the environment of the connection",
				Required: true,
			},
			&cli.StringSliceFlag{
				Name:    "name",
				Aliases: []string{"n"},
				Usage:   "the name of a connection to move; repeat it to move several in one run",
			},
			&cli.BoolFlag{
				Name:  "all",
				Usage: "move every connection of the environment that isn't linked yet",
			},
			&cli.StringFlag{
				Name:     "vault",
				Usage:    "the vault to create the item in, such as op://acme_dev",
				Required: true,
			},
			&cli.BoolFlag{
				Name:  "dry-run",
				Usage: "show what would move and what would stay in the config file, without changing anything",
			},
			&cli.BoolFlag{
				Name:    "yes",
				Aliases: []string{"y"},
				Usage:   "move without asking for confirmation",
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

			configFilePath := c.String("config-file")
			if configFilePath == "" {
				repoRoot, err := git.FindRepoFromPath(".")
				if err != nil {
					printErrorForOutput(output, errors2.Wrap(err, "failed to find the git repository root"))
					return cli.Exit("", 1)
				}
				configFilePath = path2.Join(repoRoot.Path, ".bruin.yml")
			}

			names := c.StringSlice("name")
			if c.Bool("all") == (len(names) > 0) {
				printErrorForOutput(output, errors.New("name the connections to move with --name, or move all of the environment's unlinked connections with --all"))
				return cli.Exit("", 1)
			}

			cm, err := config.LoadFromFileOrEnv(afero.NewOsFs(), configFilePath)
			if err != nil {
				printErrorForOutput(output, errors2.Wrap(err, "failed to load the config file"))
				return cli.Exit("", 1)
			}

			if c.Bool("all") || len(names) > 1 {
				return moveSeveralToVault(ctx, c, cm, configFilePath, names)
			}

			plan, err := cm.PlanVaultMove(c.String("environment"), names[0], c.String("vault"))
			if err != nil {
				printErrorForOutput(output, err)
				return cli.Exit("", 1)
			}

			if c.Bool("dry-run") {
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
			}

			if !c.Bool("yes") {
				if output == "json" || !term.IsTerminal(int(os.Stdin.Fd())) { //nolint:gosec // G115: safe uintptr->int for terminal check
					printErrorForOutput(output, errors.New("moving creates a 1Password item and edits the config file, so it needs a confirmation: check the plan with --dry-run, then add --yes"))
					return cli.Exit("", 1)
				}
				printVaultMovePlan(os.Stdout, plan)
				if !confirmVaultMove(os.Stdin, os.Stdout) {
					fmt.Println("Nothing was moved.")
					return nil
				}
			}

			if err := cm.MoveToVault(ctx, plan); err != nil {
				printErrorForOutput(output, err)
				return cli.Exit("", 1)
			}

			if output == "json" {
				js, err := json.Marshal(map[string]any{"status": "success", "bruin_external_vault": plan.Link, "attached": attachedFiles(plan), "warnings": plan.Warnings})
				if err != nil {
					printErrorJSON(err)
					return cli.Exit("", 1)
				}
				fmt.Println(string(js))
				return nil
			}
			fmt.Printf("Moved '%s' to %s and linked it in %s\n", plan.Name, plan.Link, configFilePath)
			for _, file := range attachedFiles(plan) {
				fmt.Printf("%s is now attached to the item and this connection no longer reads it; delete it only if nothing else uses it.\n", file)
			}
			for _, warning := range plan.Warnings {
				fmt.Printf("Warning: %s\n", warning)
			}
			return nil
		},
	}
}

// vaultMoveResult is one connection's outcome when several are moved in one run.
type vaultMoveResult struct {
	Name     string   `json:"name"`
	Status   string   `json:"status"`
	Link     string   `json:"bruin_external_vault,omitempty"`
	Attached []string `json:"attached,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
	Error    string   `json:"error,omitempty"`
}

// moveSeveralToVault plans every connection first and asks once, then moves them one after another in this process,
// so 1Password approves access once for the whole run. Each move reloads the config file, which the one before
// changed, and a failure doesn't stop the others.
func moveSeveralToVault(ctx context.Context, c *cli.Command, cm *config.Config, configFilePath string, names []string) error {
	output := c.String("output")
	environment, vault := c.String("environment"), c.String("vault")
	if c.Bool("all") {
		unlinked, err := cm.UnlinkedConnections(environment)
		if err != nil {
			printErrorForOutput(output, err)
			return cli.Exit("", 1)
		}
		names = unlinked
	}

	plans := []*config.VaultMovePlan{}
	skipped := []vaultMoveResult{}
	for _, name := range withoutRepeats(names) {
		plan, err := cm.PlanVaultMove(environment, name, vault)
		if err != nil {
			skipped = append(skipped, vaultMoveResult{Name: name, Status: "skipped", Error: err.Error()})
			continue
		}
		plans = append(plans, plan)
	}
	// Connections named on purpose that can't move are failures; with --all they are only reported.
	exitCode := 0
	if len(skipped) > 0 && !c.Bool("all") {
		exitCode = 1
	}

	if c.Bool("dry-run") {
		if output == "json" {
			return printJSONWithExit(map[string]any{"plans": plans, "skipped": skipped}, exitCode)
		}
		for i, plan := range plans {
			if i > 0 {
				fmt.Println()
			}
			printVaultMovePlan(os.Stdout, plan)
		}
		printSkippedMoves(skipped)
		return exitWith(exitCode)
	}

	// Nothing left to move is a success with --all, such as after an earlier run moved everything.
	if len(plans) == 0 {
		if output == "json" {
			return printJSONWithExit(map[string]any{"moved": []vaultMoveResult{}, "failed": []vaultMoveResult{}, "skipped": skipped}, exitCode)
		}
		printSkippedMoves(skipped)
		fmt.Println("Nothing to move.")
		return exitWith(exitCode)
	}

	if !c.Bool("yes") {
		if output == "json" || !term.IsTerminal(int(os.Stdin.Fd())) { //nolint:gosec // G115: safe uintptr->int for terminal check
			printErrorForOutput(output, errors.New("moving creates 1Password items and edits the config file, so it needs a confirmation: check the plans with --dry-run, then add --yes"))
			return cli.Exit("", 1)
		}
		for _, plan := range plans {
			printVaultMovePlan(os.Stdout, plan)
			fmt.Println()
		}
		printSkippedMoves(skipped)
		fmt.Printf("\nCreate %d items and link the connections to them? [y/N] ", len(plans))
		if !confirmed(os.Stdin) {
			fmt.Println("Nothing was moved.")
			return nil
		}
	}

	moved, failed := []vaultMoveResult{}, []vaultMoveResult{}
	for _, previewed := range plans {
		result, err := moveOneOfSeveral(ctx, configFilePath, previewed, vault)
		if err != nil {
			failed = append(failed, vaultMoveResult{Name: previewed.Name, Status: "error", Error: err.Error()})
			exitCode = 1
			continue
		}
		moved = append(moved, result)
	}

	if output == "json" {
		return printJSONWithExit(map[string]any{"moved": moved, "failed": failed, "skipped": skipped}, exitCode)
	}
	for _, result := range moved {
		fmt.Printf("Moved '%s' to %s\n", result.Name, result.Link)
		for _, file := range result.Attached {
			fmt.Printf("  %s is now attached to the item and this connection no longer reads it; delete it only if nothing else uses it.\n", file)
		}
		for _, warning := range result.Warnings {
			fmt.Printf("  Warning: %s\n", warning)
		}
	}
	for _, result := range failed {
		errorPrinter.Printf("Could not move '%s': %s\n", result.Name, result.Error)
	}
	printSkippedMoves(skipped)
	fmt.Printf("Moved %d of %d connections; %s is updated.\n", len(moved), len(plans)+len(skipped), configFilePath)
	return exitWith(exitCode)
}

// moveOneOfSeveral reloads the config file, which earlier moves changed, and moves the connection with a fresh plan.
func moveOneOfSeveral(ctx context.Context, configFilePath string, previewed *config.VaultMovePlan, vault string) (vaultMoveResult, error) {
	cm, err := config.LoadFromFileOrEnv(afero.NewOsFs(), configFilePath)
	if err != nil {
		return vaultMoveResult{}, errors2.Wrap(err, "failed to load the config file")
	}
	plan, err := cm.PlanVaultMove(previewed.Environment, previewed.Name, vault)
	if err != nil {
		return vaultMoveResult{}, err
	}
	// The file can change while the user confirms or earlier moves run; only the approved plan may run.
	if !plan.SameAs(previewed) {
		return vaultMoveResult{}, fmt.Errorf("connection '%s' changed after its plan was shown, so it wasn't moved; run the command again to see the new plan", previewed.Name)
	}
	if err := cm.MoveToVault(ctx, plan); err != nil {
		return vaultMoveResult{}, err
	}
	return vaultMoveResult{Name: plan.Name, Status: "success", Link: plan.Link, Attached: attachedFiles(plan), Warnings: plan.Warnings}, nil
}

// withoutRepeats keeps the first of each name, so a connection named twice is moved once.
func withoutRepeats(names []string) []string {
	unique := []string{}
	for _, name := range names {
		if !slices.Contains(unique, name) {
			unique = append(unique, name)
		}
	}
	return unique
}

func printSkippedMoves(skipped []vaultMoveResult) {
	if len(skipped) > 0 {
		fmt.Println()
	}
	for _, result := range skipped {
		fmt.Printf("Skipped '%s': %s\n", result.Name, result.Error)
	}
}

func printJSONWithExit(value any, exitCode int) error {
	js, err := json.Marshal(value)
	if err != nil {
		printErrorJSON(err)
		return cli.Exit("", 1)
	}
	fmt.Println(string(js))
	return exitWith(exitCode)
}

func exitWith(code int) error {
	if code == 0 {
		return nil
	}
	return cli.Exit("", code)
}

func confirmed(in io.Reader) bool {
	answer, _ := bufio.NewReader(in).ReadString('\n')
	answer = strings.ToLower(strings.TrimSpace(answer))
	return answer == "y" || answer == "yes"
}

// attachedFiles are the key files the move attaches to the item, as written in the config file.
func attachedFiles(plan *config.VaultMovePlan) []string {
	files := []string{}
	for _, setting := range plan.Moves {
		if setting.File != "" {
			files = append(files, setting.File)
		}
	}
	return files
}

func confirmVaultMove(in io.Reader, out io.Writer) bool {
	fmt.Fprint(out, "\nCreate the item and link the connection to it? [y/N] ")
	return confirmed(in)
}

func printVaultMovePlan(out io.Writer, plan *config.VaultMovePlan) {
	fmt.Fprintf(out, "Moving '%s' (%s) in environment '%s' would link it to %s\n", plan.Name, plan.Type, plan.Environment, plan.Link)

	fmt.Fprintln(out, "\nMoves to the item:")
	for _, setting := range plan.Moves {
		switch {
		case setting.File != "":
			fmt.Fprintf(out, "  %s (attaches %s)\n", setting.Name, setting.File)
		case setting.Secret:
			fmt.Fprintf(out, "  %s (secret)\n", setting.Name)
		default:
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
