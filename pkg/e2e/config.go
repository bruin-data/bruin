package e2e

import (
	"fmt"
	"os"

	"github.com/bruin-data/bruin/pkg/config"
	"github.com/spf13/afero"
)

// WriteTablePrefixConfig writes a config file with an environment named
// "prefixed": the default environment of the source file with a table prefix.
func WriteTablePrefixConfig(source, target, prefix string) error {
	cfg, err := config.Load(afero.NewOsFs(), source)
	if err != nil {
		return err
	}
	env, ok := cfg.Environments["default"]
	if !ok {
		return fmt.Errorf("%s has no default environment", source)
	}
	env.TablePrefix = prefix

	prefixed := &config.Config{
		DefaultEnvironmentName: "prefixed",
		Environments:           map[string]config.Environment{"prefixed": env},
	}
	out, err := prefixed.ToYAML()
	if err != nil {
		return err
	}
	return os.WriteFile(target, out, 0o600)
}
