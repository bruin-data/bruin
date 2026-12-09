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
	"unicode/utf8"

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
	ID    string `json:"id"`
	Vault struct {
		ID string `json:"id"`
	} `json:"vault"`
	Fields []struct {
		Label string `json:"label"`
		Value string `json:"value"`
	} `json:"fields"`
	Files []struct {
		Name string `json:"name"`
		Size int64  `json:"size"`
	} `json:"files"`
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

func (onePasswordCLI) CreateVault(ctx context.Context, name string) (vaultInfo, error) {
	stdout, err := runOnePassword(ctx, "vault", "create", name, "--format", "json")
	if err != nil {
		return vaultInfo{}, err
	}

	var vault vaultInfo
	if err := json.Unmarshal(stdout, &vault); err != nil || vault.ID == "" {
		return vaultInfo{}, errors.New("could not parse the output of op vault create")
	}
	return vault, nil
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
		if strings.HasPrefix(f.Label, attachmentPrefix) {
			return nil, fmt.Errorf("the item has a field labelled %q; labels starting with %q are kept for key files, rename it", f.Label, attachmentPrefix)
		}
		fields[f.Label] = f.Value
	}

	if err := readOnePasswordAttachments(ctx, vault, item, parsed, fields); err != nil {
		return nil, err
	}
	return fields, nil
}

const maxAttachmentSize = 1 << 20

// readOnePasswordAttachments replaces each key-file field that names one of the item's attachments, such as
// service_account_file: keyfile.json, with that attachment's contents, labelled attachmentPrefix and the field, so the
// field never becomes a path on this machine. Other attachments are never downloaded.
func readOnePasswordAttachments(ctx context.Context, vault, item string, parsed onePasswordItem, fields map[string]string) error {
	// IDs always fit in a reference, unlike some names.
	if parsed.Vault.ID != "" && parsed.ID != "" {
		vault, item = parsed.Vault.ID, parsed.ID
	}
	namedBy, err := attachmentsNamedByFields(parsed, fields)
	if err != nil {
		return err
	}
	for _, file := range parsed.Files {
		field, isNamed := namedBy[file.Name]
		if !isNamed {
			continue
		}
		if file.Size > maxAttachmentSize {
			return fmt.Errorf("the attachment %q is larger than 1 MiB", file.Name)
		}
		if !validReferencePart(file.Name) {
			return fmt.Errorf("the attachment %q can't be read: use only letters, digits, spaces, '-', '_' and '.' in its name", file.Name)
		}

		content, err := runOp(ctx, nil, maxAttachmentSize, "read", "--no-newline", "op://"+vault+"/"+item+"/"+file.Name)
		if errors.Is(err, errOutputTooLarge) {
			return fmt.Errorf("the attachment %q is larger than 1 MiB", file.Name)
		}
		if err != nil {
			return err
		}
		if !utf8.Valid(content) {
			return fmt.Errorf("the attachment %q is not text", file.Name)
		}
		delete(fields, field)
		fields[attachmentPrefix+field] = string(content)
	}
	return nil
}

// attachmentsNamedByFields maps each attachment that a key-file field names to that field's label.
func attachmentsNamedByFields(parsed onePasswordItem, fields map[string]string) (map[string]string, error) {
	files := map[string]bool{}
	for _, file := range parsed.Files {
		files[file.Name] = true
	}
	namedBy := map[string]string{}
	for label, value := range fields {
		key := normalizeLabel(label)
		value = strings.TrimSpace(value)
		if !files[value] || !isKeyFileSetting(key) {
			continue
		}
		if other, ok := namedBy[value]; ok {
			return nil, fmt.Errorf("the fields %q and %q both name the attachment %q", min(other, label), max(other, label), value)
		}
		namedBy[value] = label
	}
	return namedBy, nil
}

// validReferencePart reports whether a name can be written in an op:// reference.
func validReferencePart(name string) bool {
	return name != "" && strings.IndexFunc(name, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && !strings.ContainsRune("-_. ", r)
	}) < 0
}

func (onePasswordCLI) itemTitles(ctx context.Context, vault string) ([]string, error) {
	stdout, err := runOnePassword(ctx, "item", "list", "--vault", vault, "--format", "json")
	if err != nil {
		return nil, err
	}

	var items []struct {
		Title string `json:"title"`
	}
	if len(bytes.TrimSpace(stdout)) == 0 {
		return nil, nil
	}
	if err := json.Unmarshal(stdout, &items); err != nil {
		return nil, errors.New("could not parse the output of op item list")
	}
	titles := make([]string, 0, len(items))
	for _, item := range items {
		titles = append(titles, item.Title)
	}
	return titles, nil
}

func (onePasswordCLI) createItem(ctx context.Context, vault string, item newVaultItem) error {
	type field struct {
		ID      string `json:"id,omitempty"`
		Type    string `json:"type"`
		Purpose string `json:"purpose,omitempty"`
		Label   string `json:"label"`
		Value   string `json:"value"`
	}
	fields := make([]field, 0, 1+len(item.fields))
	fields = append(fields, field{ID: "notesPlain", Type: "STRING", Purpose: "NOTES", Label: "notesPlain", Value: item.note})
	for _, f := range item.fields {
		fieldType := "STRING"
		if f.secret {
			fieldType = "CONCEALED"
		}
		fields = append(fields, field{Type: fieldType, Label: f.label, Value: f.value})
	}
	template, err := json.Marshal(struct {
		Title    string   `json:"title"`
		Category string   `json:"category"`
		Tags     []string `json:"tags"`
		Fields   []field  `json:"fields"`
	}{Title: item.title, Category: "SECURE_NOTE", Tags: []string{"bruin"}, Fields: fields})
	if err != nil {
		return err
	}

	// Files can only be attached with assignments; only their paths reach the arguments, never their contents.
	args := []string{"item", "create", "--vault", vault, "--format", "json", "-"}
	for _, file := range item.files {
		args = append(args, assignmentName(file.name)+"[file]="+file.path)
	}
	_, err = runOnePasswordWithInput(ctx, template, args...)
	return err
}

// assignmentName escapes what op reads as part of an assignment in a field name, so "bq.json" stays one name.
func assignmentName(name string) string {
	return strings.NewReplacer(`\`, `\\`, ".", `\.`, "=", `\=`).Replace(name)
}

// onePasswordTimeout bounds each op call, so a sign-in prompt nobody answers can't hold the command forever.
var onePasswordTimeout = 2 * time.Minute

func runOnePassword(parent context.Context, args ...string) ([]byte, error) {
	return runOp(parent, nil, 0, args...)
}

// runOnePasswordWithInput gives op input instead of the terminal; values go there because arguments are visible to
// other processes.
func runOnePasswordWithInput(parent context.Context, input []byte, args ...string) ([]byte, error) {
	return runOp(parent, input, 0, args...)
}

var errOutputTooLarge = errors.New("op's output is too large")

// cappedBuffer stops taking output past limit, so op is cut off instead of filling memory. The buffer is a field,
// not embedded, because io.Copy would otherwise use bytes.Buffer's ReadFrom and skip the limit.
type cappedBuffer struct {
	buf      bytes.Buffer
	limit    int
	exceeded bool
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if b.limit > 0 && b.buf.Len()+len(p) > b.limit {
		b.exceeded = true
		return 0, errOutputTooLarge
	}
	return b.buf.Write(p)
}

// runOp runs op; with maxOutput above 0, more output than that fails with errOutputTooLarge.
func runOp(parent context.Context, input []byte, maxOutput int, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(parent, onePasswordTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, "op", args...)
	cmd.Stdin = onePasswordInput()
	if input != nil {
		cmd.Stdin = bytes.NewReader(input)
	}
	stdout := &cappedBuffer{limit: maxOutput}
	var stderr bytes.Buffer
	cmd.Stdout = stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if stdout.exceeded {
		return nil, errOutputTooLarge
	}
	if err != nil {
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

	return stdout.buf.Bytes(), nil
}

// onePasswordInput is the terminal when there is one. Without one op gets no input, so it fails at once
// instead of waiting for a password nobody can type.
func onePasswordInput() io.Reader {
	if term.IsTerminal(int(os.Stdin.Fd())) { //nolint:gosec // G115: safe uintptr->int for terminal check
		return os.Stdin
	}
	return nil
}
