package cmd

import (
	"context"
	"errors"
	"os"

	"github.com/bruin-data/bruin/pkg/cloudauth"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/urfave/cli/v3"
)

const (
	cloudAuthGlobal         = "global"
	cloudAuthRepo           = "repo"
	defaultCloudEnvironment = "default"
)

type resolvedCloudAuth struct {
	token       string
	source      string
	team        string
	connection  string
	environment string
	// agent names the agent acted as, when the credential is an act-as session.
	agent string
}

// actingAsAgent is the agent this command's credential acts as, if any, so errors can say so.
var actingAsAgent string

func resolveCloudAuth(ctx context.Context, c *cli.Command) (resolvedCloudAuth, error) {
	return resolveCloudAuthIn(ctx, c, cloudauth.DefaultStore)
}

func resolveCloudAuthIn(ctx context.Context, c *cli.Command, openStore func() (cloudauth.Store, error)) (resolvedCloudAuth, error) {
	store, storeErr := openStore()
	var actAs func() (resolvedCloudAuth, bool, error)
	if storeErr == nil {
		actAs = func() (resolvedCloudAuth, bool, error) { return resolveActAs(c, store) }
	}
	auth, err := resolveCloudAuthWithStore(ctx, c, func() (*cloudauth.Credential, error) {
		if storeErr != nil {
			return nil, storeErr
		}
		return store.Read(cloudauth.APIURL())
	}, actAs)
	actingAsAgent = auth.agent
	return auth, err
}

func resolveCloudAuthWithStore(ctx context.Context, c *cli.Command, global func() (*cloudauth.Credential, error), actAs func() (resolvedCloudAuth, bool, error)) (resolvedCloudAuth, error) {
	if token := c.String("api-key"); token != "" {
		return resolvedCloudAuth{token: token, source: "flag or environment"}, nil
	}
	if token := os.Getenv("BRUIN_CLOUD_API_KEY"); token != "" {
		return resolvedCloudAuth{token: token, source: "environment"}, nil
	}
	if actAs != nil {
		if auth, ok, err := actAs(); ok {
			return auth, err
		}
	}
	cm, err := loadCloudConfig(c)
	if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, git.ErrNoGitRepoFound) {
		return resolvedCloudAuth{}, err
	}
	if cm != nil {
		ref, err := cm.ResolveCloudConnection(c.String("environment"))
		if err != nil {
			return resolvedCloudAuth{}, err
		}
		if ref != nil {
			resolved, err := cm.WithExternalVault(ctx, *ref)
			if err != nil {
				return resolvedCloudAuth{}, err
			}
			ref = &resolved
			if err := cloudauth.CheckDestination(ref.Connection.APIURL, cloudauth.APIURL()); err != nil {
				return resolvedCloudAuth{}, err
			}
			return resolvedCloudAuth{token: ref.Connection.APIToken, source: cloudAuthRepo, team: ref.Connection.Team, connection: ref.Connection.Name, environment: ref.Environment}, nil
		}
	}
	credential, err := global()
	if err != nil {
		return resolvedCloudAuth{}, err
	}
	if credential != nil {
		return resolvedCloudAuth{token: credential.Token, source: cloudAuthGlobal, team: credential.DefaultTeam}, nil
	}
	return resolvedCloudAuth{}, errors.New("API key is required: run 'bruin cloud login', use --api-key or BRUIN_CLOUD_API_KEY, or configure a bruin connection in .bruin.yml")
}

// effectiveTeam picks the team a cloud command acts on. An act-as session stays
// on its own team. Otherwise, in precedence order:
//  1. --team (or BRUIN_CLOUD_TEAM)
//  2. the team on the repository's bruin connection
//  3. cloud.default_team from the CLI config
//  4. the global login's default team
//  5. none — the API resolves the team from the token
func effectiveTeam(c *cli.Command, auth resolvedCloudAuth) string {
	if auth.source == cloudAuthActAs {
		return auth.team
	}
	if team := c.String("team"); team != "" {
		return team
	}
	if auth.source == cloudAuthRepo && auth.team != "" {
		return auth.team
	}
	if team := resolveTeam(c); team != "" {
		return team
	}
	if auth.source == cloudAuthGlobal {
		return auth.team
	}
	return ""
}

func emptyCloudConfig() *config.Config {
	return &config.Config{DefaultEnvironmentName: defaultCloudEnvironment, Environments: map[string]config.Environment{}}
}
