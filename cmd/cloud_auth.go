package cmd

import (
	"errors"
	"os"

	"github.com/bruin-data/bruin/pkg/cloudauth"
	"github.com/bruin-data/bruin/pkg/config"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/urfave/cli/v3"
)

const (
	cloudAuthGlobal         = "global"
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

func resolveCloudAuth(c *cli.Command) (resolvedCloudAuth, error) {
	return resolveCloudAuthIn(c, cloudauth.DefaultStore)
}

func resolveCloudAuthIn(c *cli.Command, openStore func() (cloudauth.Store, error)) (resolvedCloudAuth, error) {
	store, storeErr := openStore()
	var actAs func() (resolvedCloudAuth, bool, error)
	if storeErr == nil {
		actAs = func() (resolvedCloudAuth, bool, error) { return resolveActAs(c, store) }
	}
	auth, err := resolveCloudAuthWithStore(c, func() (*cloudauth.Credential, error) {
		if storeErr != nil {
			return nil, storeErr
		}
		return store.Read(cloudauth.APIURL())
	}, actAs)
	actingAsAgent = auth.agent
	return auth, err
}

func resolveCloudAuthWithStore(c *cli.Command, global func() (*cloudauth.Credential, error), actAs func() (resolvedCloudAuth, bool, error)) (resolvedCloudAuth, error) {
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
	cm, err := loadCloudConfig()
	if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, git.ErrNoGitRepoFound) {
		return resolvedCloudAuth{}, err
	}
	if cm != nil {
		ref, err := cm.ResolveCloudConnection(c.String("environment"))
		if err != nil {
			return resolvedCloudAuth{}, err
		}
		if ref != nil {
			if err := cloudauth.CheckDestination(ref.Connection.APIURL, cloudauth.APIURL()); err != nil {
				return resolvedCloudAuth{}, err
			}
			return resolvedCloudAuth{token: ref.Connection.APIToken, source: "repo", connection: ref.Connection.Name, environment: ref.Environment}, nil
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

func effectiveTeam(c *cli.Command, auth resolvedCloudAuth) string {
	if auth.source == cloudAuthActAs {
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
