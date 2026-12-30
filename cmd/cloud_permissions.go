package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/bruin-data/bruin/pkg/bruincloud"
	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/urfave/cli/v3"
)

var permissionLabelsTimeout = 5 * time.Second

func CloudPermissions() *cli.Command {
	return &cli.Command{
		Name:  "permissions",
		Usage: "Show what your token can do on the team (run 'permissions catalog' for every permission there is)",
		Flags: []cli.Flag{
			apiKeyFlag(),
			outputFlag(),
		},
		Commands: []*cli.Command{cloudPermissionsCatalog()},
		Action: func(ctx context.Context, c *cli.Command) error {
			defer RecoverFromPanic()
			output := c.String("output")

			if c.Args().Present() {
				printError(fmt.Errorf("unknown command %q (did you mean catalog?)", c.Args().First()), output, "Invalid command")
				return cli.Exit("", 1)
			}

			client, err := newCloudClient(ctx, c)
			if err != nil {
				printError(err, output, "Failed to create API client")
				return cli.Exit("", 1)
			}

			perms, err := client.GetTokenPermissions(ctx)
			if err != nil {
				printError(err, output, "Failed to get permissions")
				return cli.Exit("", 1)
			}

			if output == "json" {
				data, _ := json.MarshalIndent(perms, "", "  ")
				fmt.Println(string(data))
				return nil
			}

			printTokenPermissions(perms, permissionLabels(ctx, client))
			return nil
		},
	}
}

func cloudPermissionsCatalog() *cli.Command {
	return &cli.Command{
		Name:  "catalog",
		Usage: "List every permission a role or token can hold, with what it allows",
		Flags: []cli.Flag{
			apiKeyFlag(),
			outputFlag(),
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			defer RecoverFromPanic()
			output := c.String("output")

			client, err := newCloudClient(ctx, c)
			if err != nil {
				printError(err, output, "Failed to create API client")
				return cli.Exit("", 1)
			}

			catalog, err := client.ListPermissions(ctx)
			if err != nil {
				printError(err, output, "Failed to list permissions")
				return cli.Exit("", 1)
			}

			if output == "json" {
				data, _ := json.MarshalIndent(catalog, "", "  ")
				fmt.Println(string(data))
				return nil
			}

			t := table.NewWriter()
			t.SetOutputMirror(os.Stdout)
			t.AppendHeader(table.Row{"Permission", "Allows", "Note"})
			for _, p := range catalog {
				hint := ""
				if p.Hint != nil {
					hint = *p.Hint
				}
				t.AppendRow(table.Row{p.Key, p.Label, hint})
			}
			t.Render()
			return nil
		},
	}
}

// permissionLabels returns nil when the catalog can't be fetched; labels are only decoration.
func permissionLabels(ctx context.Context, client *bruincloud.APIClient) map[string]string {
	ctx, cancel := context.WithTimeout(ctx, permissionLabelsTimeout)
	defer cancel()
	catalog, err := client.ListPermissions(ctx)
	if err != nil {
		return nil
	}
	labels := make(map[string]string, len(catalog))
	for _, p := range catalog {
		labels[p.Key] = p.Label
	}
	return labels
}

func printTokenPermissions(perms *bruincloud.TokenPermissions, labels map[string]string) {
	if perms.ActingUser != nil {
		fmt.Printf("User: %s (%s)\n", perms.ActingUser.Name, perms.ActingUser.Email)
	}
	if perms.Team != nil {
		fmt.Printf("Team: %s (%s)\n", perms.Team.Name, perms.Team.CompanyPrefix)
	}
	if perms.Role != nil {
		fmt.Printf("Role: %s\n", perms.Role.Name)
	}
	for _, g := range perms.GroupRoles {
		fmt.Printf("Group role: %s (%s)\n", g.RoleName, g.Group)
	}

	if perms.CanAll {
		fmt.Println("This token can do everything on the team.")
		return
	}
	if len(perms.Abilities) == 0 {
		fmt.Println("This token can't do anything on the team.")
		return
	}

	t := table.NewWriter()
	t.SetOutputMirror(os.Stdout)
	t.AppendHeader(table.Row{"Permission", "Allows"})
	for _, a := range perms.Abilities {
		t.AppendRow(table.Row{a, labels[a]})
	}
	t.Render()
}
