package config

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	"golang.org/x/term"
)

type onePasswordCLI struct{}

func parseOnePasswordPath(path string) (string, string, error) {
	vault, item, ok := strings.Cut(path, "/")
	// A leading "-" would reach op as a flag rather than a name.
	if !ok || vault == "" || item == "" || strings.Contains(item, "/") ||
		strings.HasPrefix(vault, "-") || strings.HasPrefix(item, "-") {
		return "", "", errors.New("not a valid 1Password reference, expected op://<vault>/<item>")
	}
	return vault, item, nil
}

func (onePasswordCLI) checkPath(path string) error {
	_, _, err := parseOnePasswordPath(path)
	return err
}

type onePasswordItem struct {
	Fields []struct {
		Label string `json:"label"`
		Value string `json:"value"`
	} `json:"fields"`
}

// account is the account op uses when OP_ACCOUNT picks one; otherwise op uses the last one signed in to.
func (onePasswordCLI) account() string {
	return os.Getenv("OP_ACCOUNT")
}

func (onePasswordCLI) ListVaults(ctx context.Context) ([]vaultInfo, error) {
	stdout, err := runOnePassword(ctx, "vault", "list", "--format", "json")
	if err != nil {
		return nil, err
	}

	var vaults []vaultInfo
	if err := json.Unmarshal(stdout, &vaults); err != nil {
		return nil, errors.New("could not parse the output of op vault list")
	}
	return vaults, nil
}

func (onePasswordCLI) FetchItem(ctx context.Context, path string) (map[string]string, error) {
	vault, item, err := parseOnePasswordPath(path)
	if err != nil {
		return nil, err
	}

	stdout, err := runOnePassword(ctx, "item", "get", item, "--vault", vault, "--format", "json", "--reveal")
	if err != nil {
		return nil, err
	}

	var parsed onePasswordItem
	// The decode error is dropped because it can quote the item's contents.
	if err := json.Unmarshal(stdout, &parsed); err != nil {
		return nil, errors.New("could not parse the output of op item get")
	}

	fields := make(map[string]string, len(parsed.Fields))
	for _, f := range parsed.Fields {
		if f.Label == "" || f.Value == "" {
			continue
		}
		if _, ok := fields[f.Label]; ok {
			return nil, fmt.Errorf("the item has more than one field labelled %q", f.Label)
		}
		fields[f.Label] = f.Value
	}

	return fields, nil
}

// onePasswordTimeout bounds each op call, so a sign-in prompt nobody answers can't hold the command forever.
var onePasswordTimeout = 2 * time.Minute

func runOnePassword(parent context.Context, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(parent, onePasswordTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, "op", args...)
	cmd.Stdin = onePasswordInput()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, errors.New("the 1Password CLI (op) is not installed or not on PATH, see https://developer.1password.com/docs/cli/get-started/")
		}
		action := strings.Join(args[:min(2, len(args))], " ")
		if parentErr := parent.Err(); parentErr != nil {
			return nil, fmt.Errorf("op %s stopped: %w", action, parentErr)
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("op %s did not finish within %s: approve the 1Password prompt, sign in with 'op signin', or set OP_SERVICE_ACCOUNT_TOKEN", action, onePasswordTimeout)
		}
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return nil, fmt.Errorf("op %s failed: %s", action, msg)
		}
		return nil, fmt.Errorf("op %s failed: %w", action, err)
	}

	return stdout.Bytes(), nil
}

// onePasswordInput is the terminal when there is one. Without one op gets no input, so it fails at once
// instead of waiting for a password nobody can type.
func onePasswordInput() io.Reader {
	if term.IsTerminal(int(os.Stdin.Fd())) { //nolint:gosec // G115: safe uintptr->int for terminal check
		return os.Stdin
	}
	return nil
}
