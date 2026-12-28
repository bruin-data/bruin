package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/bruin-data/bruin/cmd"
	"github.com/bruin-data/bruin/cmd/mcp"
	_ "github.com/bruin-data/bruin/internal/bootstrap"
	"github.com/bruin-data/bruin/pkg/mask"
	"github.com/bruin-data/bruin/pkg/telemetry"
	v "github.com/bruin-data/bruin/pkg/version"
	"github.com/urfave/cli/v3"
)

var (
	version      = "dev"
	commit       = ""
	telemetryKey string
)

func main() {
	isDebug := false
	var optOut bool
	if os.Getenv("TELEMETRY_OPTOUT") != "" {
		optOut = true
	}

	v.Version = version
	v.Commit = commit
	if telemetryKey == "" {
		telemetryKey = os.Getenv("TELEMETRY_KEY")
	}
	telemetry.TelemetryKey = telemetryKey
	telemetry.OptOut = optOut
	telemetry.AppVersion = v.Version
	client := telemetry.Init()
	defer client.Close()

	versionCommand := cmd.VersionCmd(v.Commit)

	cli.VersionPrinter = func(cmd *cli.Command) {
		err := versionCommand.Action(context.Background(), cmd)
		if err != nil {
			panic(err)
		}
	}

	app := &cli.Command{
		Name:    "bruin",
		Version: version,
		Usage:   "The CLI used for managing Bruin-powered data pipelines",
		Flags: []cli.Flag{
			&cli.BoolFlag{
				Name:        "debug",
				Value:       false,
				Usage:       "show debug information",
				Destination: &isDebug,
			},
			cmd.SecretsBackendFlag(),
		},
		Before: cmd.WithSecretsBackendContext,
		Commands: []*cli.Command{
			cmd.Lint(&isDebug),
			cmd.Run(&isDebug),
			cmd.Backfill(&isDebug),
			cmd.Curl(),
			cmd.Render(),
			cmd.RenderDDL(),
			cmd.UnitTest(),
			cmd.Prove(),
			cmd.Lineage(),
			cmd.CleanCmd(),
			cmd.Format(&isDebug),
			cmd.AI(&isDebug),
			cmd.Docs(),
			cmd.Init(),
			cmd.Internal(),
			cmd.Environments(&isDebug),
			cmd.Connections(),
			cmd.Query(),
			cmd.Semantic(&isDebug),
			cmd.Dac(),
			cmd.Patch(),
			cmd.DataDiffCmd(),
			cmd.Import(&isDebug),
			cmd.Upgrade(),
			cmd.Cloud(&isDebug),
			mcp.MCPCmd(),
			versionCommand,
		},
		DisableSliceFlagSeparator: true,
	}

	err := app.Run(context.Background(), os.Args)
	if err != nil {
		printUnhandledError(err, os.Stderr)
		cli.HandleExitCoder(err)
		// Close the telemetry client manually as the defer is not called on os.Exit(1)
		client.Close()
		os.Exit(1) //nolint:gocritic
	}
}

func printUnhandledError(err error, writer io.Writer) {
	if err == nil {
		return
	}

	var exitCoder cli.ExitCoder
	if !errors.As(err, &exitCoder) {
		_, _ = fmt.Fprintf(writer, "error: %s\n", mask.String(err.Error()))
	}
}
