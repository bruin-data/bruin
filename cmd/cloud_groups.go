package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/bruin-data/bruin/pkg/bruincloud"
	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/urfave/cli/v3"
)

func cloudTeamsGroups() *cli.Command {
	return &cli.Command{
		Name:  "groups",
		Usage: "Manage the team's groups and their team roles (needs a personal API token with team:member:manage)",
		Commands: []*cli.Command{
			cloudTeamsGroupsList(),
			cloudTeamsGroupsCreate(),
			cloudTeamsGroupsUpdate(),
			cloudTeamsGroupsDelete(),
		},
	}
}

func groupIDFlag() *cli.IntFlag {
	return &cli.IntFlag{Name: "group-id", Usage: "group ID (see: bruin cloud teams groups list)", Required: true}
}

func groupMemberFlag(usage string) *cli.StringSliceFlag {
	return &cli.StringSliceFlag{Name: "member", Usage: usage}
}

// groupRolesText is what someone gets through groups, e.g. "Operator (Finance), AI Admin (Data platform)".
func groupRolesText(lines []bruincloud.GroupRoleLine) string {
	parts := make([]string, 0, len(lines))
	for _, line := range lines {
		parts = append(parts, fmt.Sprintf("%s (%s)", line.RoleName, line.Group))
	}
	return strings.Join(parts, ", ")
}

func printGroup(group *bruincloud.TeamGroup, output, verb string) {
	if output == "json" {
		data, err := json.MarshalIndent(group, "", "  ")
		if err != nil {
			printError(err, output, "Failed to print group")
			return
		}
		fmt.Println(string(data))
		return
	}
	successPrinter.Printf("%s group %d (%s).\n", verb, group.ID, group.Name)
}

func cloudTeamsGroupsList() *cli.Command {
	return &cli.Command{
		Name:  "list",
		Usage: "List the team's groups with their team role and members",
		Flags: []cli.Flag{apiKeyFlag(), outputFlag()},
		Action: func(ctx context.Context, c *cli.Command) error {
			defer RecoverFromPanic()
			output := c.String("output")

			client, err := newCloudClient(ctx, c)
			if err != nil {
				printError(err, output, "Failed to create API client")
				return cli.Exit("", 1)
			}

			groups, err := client.ListTeamGroups(ctx)
			if err != nil {
				printError(err, output, "Failed to list groups")
				return cli.Exit("", 1)
			}

			if output == "json" {
				data, _ := json.MarshalIndent(groups, "", "  ")
				fmt.Println(string(data))
				return nil
			}

			t := table.NewWriter()
			t.SetOutputMirror(os.Stdout)
			t.AppendHeader(table.Row{"ID", "Name", "Team role", "Members"})
			for _, g := range groups {
				emails := make([]string, 0, len(g.Members))
				for _, m := range g.Members {
					emails = append(emails, m.Email)
				}
				t.AppendRow(table.Row{g.ID, g.Name, derefString(g.RoleName), strings.Join(emails, ", ")})
			}
			t.Render()
			return nil
		},
	}
}

func cloudTeamsGroupsCreate() *cli.Command {
	return &cli.Command{
		Name:  "create",
		Usage: "Create a group, optionally with members and a team role everyone in it gets on top of their own",
		Flags: []cli.Flag{
			apiKeyFlag(),
			outputFlag(),
			&cli.StringFlag{Name: "name", Usage: "group name", Required: true},
			groupMemberFlag("email of a team member to add (repeat for more)"),
			&cli.StringFlag{Name: "role", Usage: "team role key for the group (see: bruin cloud teams roles); roles that manage members or tokens can't be given to a group"},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			defer RecoverFromPanic()
			output := c.String("output")

			if c.IsSet("role") && c.String("role") == "" {
				printError(errors.New("--role can't be empty; leave it out for a group without a team role"), output, "Invalid flags")
				return cli.Exit("", 1)
			}

			changes := map[string]any{"name": c.String("name"), "members": nonNil(c.StringSlice("member"))}
			if c.IsSet("role") {
				changes["role"] = c.String("role")
			}
			return saveGroup(ctx, c, output, 0, changes, "Created")
		},
	}
}

func cloudTeamsGroupsUpdate() *cli.Command {
	return &cli.Command{
		Name:  "update",
		Usage: "Change a group: only what you pass changes",
		Flags: []cli.Flag{
			apiKeyFlag(),
			outputFlag(),
			groupIDFlag(),
			&cli.StringFlag{Name: "name", Usage: "new group name"},
			groupMemberFlag("email of a team member; replaces the whole member list (repeat for more)"),
			&cli.BoolFlag{Name: "clear-members", Usage: "take everyone out of the group"},
			&cli.StringSliceFlag{Name: "add-member", Usage: "email of a team member to add, keeping everyone else (repeat for more)"},
			&cli.StringSliceFlag{Name: "remove-member", Usage: "email of a member to take out, keeping everyone else (repeat for more)"},
			&cli.StringFlag{Name: "role", Usage: "new team role key for the group"},
			&cli.BoolFlag{Name: "no-role", Usage: "take the group's team role away"},
		},
		Action: func(ctx context.Context, c *cli.Command) error {
			defer RecoverFromPanic()
			output := c.String("output")

			id := c.Int("group-id")
			if id <= 0 {
				printError(fmt.Errorf("--group-id must be a positive integer, got %d", id), output, "Invalid --group-id")
				return cli.Exit("", 1)
			}
			if c.IsSet("member") && c.Bool("clear-members") {
				printError(errors.New("use either --member or --clear-members"), output, "Invalid flags")
				return cli.Exit("", 1)
			}
			if (c.IsSet("member") || c.Bool("clear-members")) && (c.IsSet("add-member") || c.IsSet("remove-member")) {
				printError(errors.New("use --add-member/--remove-member or --member/--clear-members, not both"), output, "Invalid flags")
				return cli.Exit("", 1)
			}
			if c.IsSet("role") && c.Bool("no-role") {
				printError(errors.New("use either --role or --no-role"), output, "Invalid flags")
				return cli.Exit("", 1)
			}

			if (c.IsSet("name") && c.String("name") == "") || (c.IsSet("role") && c.String("role") == "") {
				printError(errors.New("--name and --role can't be empty; use --no-role to take the role away"), output, "Invalid flags")
				return cli.Exit("", 1)
			}

			changes := map[string]any{}
			if c.IsSet("name") {
				changes["name"] = c.String("name")
			}
			if c.IsSet("member") {
				changes["members"] = c.StringSlice("member")
			}
			if c.Bool("clear-members") {
				changes["members"] = []string{}
			}
			if c.IsSet("add-member") {
				changes["add_members"] = c.StringSlice("add-member")
			}
			if c.IsSet("remove-member") {
				changes["remove_members"] = c.StringSlice("remove-member")
			}
			if c.IsSet("role") {
				changes["role"] = c.String("role")
			}
			if c.Bool("no-role") {
				changes["role"] = nil
			}
			if len(changes) == 0 {
				printError(errors.New("nothing to change: pass --name, --member, --clear-members, --add-member, --remove-member, --role or --no-role"), output, "Nothing to change")
				return cli.Exit("", 1)
			}
			return saveGroup(ctx, c, output, id, changes, "Updated")
		},
	}
}

func cloudTeamsGroupsDelete() *cli.Command {
	return &cli.Command{
		Name:  "delete",
		Usage: "Delete a group; its members stay in the team but lose what the group gave them",
		Flags: []cli.Flag{apiKeyFlag(), outputFlag(), groupIDFlag()},
		Action: func(ctx context.Context, c *cli.Command) error {
			defer RecoverFromPanic()
			output := c.String("output")

			id := c.Int("group-id")
			if id <= 0 {
				printError(fmt.Errorf("--group-id must be a positive integer, got %d", id), output, "Invalid --group-id")
				return cli.Exit("", 1)
			}

			client, err := newCloudClient(ctx, c)
			if err != nil {
				printError(err, output, "Failed to create API client")
				return cli.Exit("", 1)
			}
			if err := client.DeleteTeamGroup(ctx, id); err != nil {
				printError(err, output, "Failed to delete group")
				return cli.Exit("", 1)
			}

			if output == "json" {
				fmt.Println(`{"success": true}`)
				return nil
			}
			successPrinter.Printf("Deleted group %d.\n", id)
			return nil
		},
	}
}

func saveGroup(ctx context.Context, c *cli.Command, output string, id int, changes map[string]any, verb string) error {
	client, err := newCloudClient(ctx, c)
	if err != nil {
		printError(err, output, "Failed to create API client")
		return cli.Exit("", 1)
	}

	group, err := client.SaveTeamGroup(ctx, id, changes)
	if err != nil {
		printError(err, output, "Failed to save group")
		return cli.Exit("", 1)
	}
	printGroup(group, output, verb)
	return nil
}

// nonNil sends an empty list as [] rather than null.
func nonNil(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}
