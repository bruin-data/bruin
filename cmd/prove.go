package cmd

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/bruin-data/bruin/pkg/byname"
	"github.com/bruin-data/bruin/pkg/date"
	"github.com/bruin-data/bruin/pkg/git"
	"github.com/bruin-data/bruin/pkg/jinja"
	"github.com/bruin-data/bruin/pkg/path"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/query"
	"github.com/bruin-data/bruin/pkg/sqlparser"
	"github.com/pkg/errors"
	"github.com/urfave/cli/v3"
)

// Prove compares the pipelines in the working tree with another version of the repository and reports, from
// the SQL alone, which assets return the same result and which rows or columns can change.
func Prove() *cli.Command {
	return &cli.Command{
		Name:      "prove",
		Usage:     "prove which assets a change leaves untouched, and which columns it can affect, without running anything",
		ArgsUsage: "[path to a pipeline or a folder of pipelines]",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:        "base",
				Usage:       "the branch, tag or commit to compare the working tree with",
				DefaultText: "where the current branch left the default branch",
			},
			&cli.BoolFlag{
				Name:  "read-schema",
				Usage: "read the columns of the tables that no SQL asset builds from the database, for more precise answers; no asset query runs",
			},
			&cli.StringFlag{
				Name:    "environment",
				Aliases: []string{"env"},
				Usage:   "the environment whose connections --read-schema uses",
			},
			&cli.StringFlag{
				Name:    "config-file",
				Sources: cli.EnvVars("BRUIN_CONFIG_FILE"),
				Usage:   "the path to the .bruin.yml file",
			},
			SecretsBackendFlag(),
			startDateFlag,
			endDateFlag,
			&cli.StringSliceFlag{
				Name:  "var",
				Usage: "override pipeline variables with custom values",
			},
			&cli.StringFlag{
				Name:    "output",
				Aliases: []string{"o"},
				Usage:   "the output type, possible values are: plain, json",
			},
		},
		DisableSliceFlagSeparator: true,
		Action: func(ctx context.Context, c *cli.Command) error {
			output := c.String("output")
			inputPath := c.Args().Get(0)
			if inputPath == "" {
				inputPath = "."
			}
			startDate, err := date.ParseTime(c.String("start-date"))
			if err != nil {
				printError(err, output, "Please give a valid start date")
				return cli.Exit("", 1)
			}
			endDate, err := date.ParseTime(c.String("end-date"))
			if err != nil {
				printError(err, output, "Please give a valid end date")
				return cli.Exit("", 1)
			}
			if vars := c.StringSlice("var"); len(vars) > 0 {
				DefaultPipelineBuilder.AddPipelineMutator(variableOverridesMutator(vars))
			}

			var fetch byname.TypedFetcher
			if c.Bool("read-schema") {
				if ctx, err = WithSecretsBackendContext(ctx, c); err != nil {
					return err
				}
				fetch, err = schemaReader(query.WithQueryType(ctx, query.QueryTypeSchema), c.String("environment"), c.String("config-file"), makeLogger(false))
				if err != nil {
					printError(err, output, "Failed to read the connections")
					return cli.Exit("", 1)
				}
			}
			report, err := proveChanges(query.WithQueryType(ctx, query.QueryTypeSchema), inputPath, c.String("base"), startDate, endDate, fetch)
			if err != nil {
				printError(err, output, "Failed to compare the two versions")
				return cli.Exit("", 1)
			}
			if output == "json" {
				data, err := json.MarshalIndent(report, "", "  ")
				if err != nil {
					return err
				}
				fmt.Println(string(data))
				return nil
			}
			report.print(os.Stdout)
			return nil
		},
	}
}

type proveReport struct {
	Base     string `json:"base"`
	Compared int    `json:"compared_assets"`
	// Assets holds the assets that changed, and those that read a changed table. Every other one is untouched.
	Assets []*provenAsset `json:"assets"`
	// OtherFiles are changed files that belong to no asset, such as a module that Python assets import.
	OtherFiles []string `json:"other_changed_files,omitempty"`
	// Hidden are the assets with a statement whose effects are not known, so that nothing follows them.
	Hidden []hiddenCode `json:"not_followed,omitempty"`
	// UnreadTables are the tables whose columns --read-schema could not read.
	UnreadTables []unreadTable `json:"unread_tables,omitempty"`
}

type hiddenCode struct {
	Asset     string `json:"asset"`
	Statement string `json:"statement"`
}

const (
	proveAdded   sqlparser.QueryVerdict = "added"
	proveRemoved sqlparser.QueryVerdict = "removed"
)

type provenAsset struct {
	Pipeline string `json:"pipeline"`
	Variant  string `json:"variant,omitempty"`
	Name     string `json:"name"`
	Path     string `json:"path"`
	sqlparser.QueryComparison
	// Edited is false for an asset that is only affected by the tables it reads.
	Edited bool `json:"edited"`
	// Through lists the changed tables the asset reads.
	Through []string `json:"through,omitempty"`
	// Tables tells apart the tables that a script writes, when it writes more than the asset's own.
	Tables []provenTable `json:"tables,omitempty"`
}

type provenTable struct {
	Name string `json:"name"`
	sqlparser.QueryComparison
}

// proofRuns are the kinds of run to compare, as templates can differ between them: a regular one and a full refresh.
var proofRuns = []bool{false, true}

// provedAsset is one asset in both versions; one of them is nil when the asset was added or removed.
type provedAsset struct {
	path             string
	old, new         *pipeline.Asset
	oldPipe, newPipe *pipeline.Pipeline
	oldSQL, newSQL   []string // per proofRuns
	unreadable       error    // why its SQL, or the tables it reads, are not known
	settings         []string // what else changed that can affect the result
	typedColumns     []string // columns whose declared type changed
	files            []string // changed files that the asset's parameters point to
	tables           []string // the ones its SQL names
	script           bool     // it is more than one query, or writes tables itself
	writes           []string // the tables that a script writes
	hidden           string   // a statement of the script whose effects are not known, such as a CALL
	reads            []*provedAsset
	readTables       []tableOf                               // the tables behind reads that its SQL names
	unseenReads      []*provedAsset                          // the ones it declares, but whose table its SQL does not name
	result           []*sqlparser.QueryComparison            // per proofRuns, nil while nothing changes
	written          []map[string]*sqlparser.QueryComparison // what differs in each table that a script writes, per proofRuns
	resultFor        []*sqlparser.QueryComparison            // the results of reads that result was computed for
}

// tableOf is a table that an asset builds: its own, or one that its script writes under another name.
type tableOf struct {
	asset *provedAsset
	other string // empty for its own
}

func (t tableOf) name() string {
	if t.other != "" {
		return t.other
	}
	return t.asset.name()
}

// change returns what differs in the table, or nil while that is not known.
func (t tableOf) change(run int) *sqlparser.QueryComparison {
	if len(t.asset.written) > run {
		for name, change := range t.asset.written[run] {
			if name == t.other || (t.other == "" && sqlparser.SameTable(name, t.asset.name())) {
				return change
			}
		}
	}
	if len(t.asset.result) > run {
		return t.asset.result[run]
	}
	return nil
}

func (t tableOf) changed() bool {
	return slices.ContainsFunc([]int{0, 1}, func(run int) bool {
		change := t.change(run)
		return change != nil && change.Verdict != sqlparser.QueryEquivalent
	})
}

func (a *provedAsset) current() (*pipeline.Asset, *pipeline.Pipeline) {
	if a.new != nil {
		return a.new, a.newPipe
	}
	return a.old, a.oldPipe
}

func (a *provedAsset) name() string {
	asset, _ := a.current()
	return asset.Name
}

func (a *provedAsset) edited() bool {
	return a.old == nil || a.new == nil || len(a.settings)+len(a.typedColumns)+len(a.files) > 0 || !slices.Equal(a.oldSQL, a.newSQL) ||
		a.old.ExecutableFile.Content != a.new.ExecutableFile.Content || a.movedColumns()
}

// proveChanges compares the working tree with base. fetch reads a table's columns from the database, or is nil.
func proveChanges(ctx context.Context, inputPath, base string, startDate, endDate time.Time, fetch byname.TypedFetcher) (*proveReport, error) {
	inputPath, err := filepath.Abs(inputPath)
	if err != nil {
		return nil, err
	}
	if inputPath, err = filepath.EvalSymlinks(inputPath); err != nil {
		return nil, err
	}
	if isPathReferencingAsset(inputPath) {
		if inputPath, err = path.GetPipelineRootFromTask(inputPath, PipelineDefinitionFiles); err != nil {
			return nil, err
		}
	}
	repo, err := git.FindRepoFromPath(inputPath)
	if err != nil {
		return nil, err
	}
	commit, label, err := proofBase(ctx, repo.Path, base)
	if err != nil {
		return nil, err
	}
	baseDir, err := os.MkdirTemp("", "bruin-prove-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(baseDir)
	if baseDir, err = filepath.EvalSymlinks(baseDir); err != nil {
		return nil, err
	}
	if err := checkoutCommit(ctx, repo.Path, commit, baseDir); err != nil {
		return nil, err
	}
	changedFiles, err := filesChangedSince(ctx, repo.Path, commit)
	if err != nil {
		return nil, err
	}

	p := &prover{startDate: startDate, endDate: endDate, assets: map[string]*provedAsset{}, changedFiles: map[string]bool{}}
	for _, f := range changedFiles {
		p.changedFiles[f] = true
	}
	inside, err := filepath.Rel(repo.Path, inputPath)
	if err != nil {
		return nil, err
	}
	if err := p.load(ctx, baseDir, inside, false); err != nil {
		return nil, errors.Wrapf(err, "version %s", label)
	}
	if err := p.load(ctx, repo.Path, inside, true); err != nil {
		return nil, err
	}
	if len(p.order) == 0 {
		return nil, errors.Errorf("no assets found under %q", inputPath)
	}
	if err := p.prepare(ctx, baseDir, repo.Path); err != nil {
		return nil, err
	}
	p.schemas = &tableSchemas{p: p, fetch: fetch, read: map[tableKey]tableRead{}, built: map[*provedAsset]*sqlparser.TableColumns{}, named: map[string]bool{}}
	p.schemas.readAll(ctx, p.affected())
	p.run(ctx)
	return p.report(label), nil
}

// proofBase resolves the commit to compare with, and what to call it.
func proofBase(ctx context.Context, repoPath, base string) (commit, label string, err error) {
	if base != "" {
		out, err := gitOutput(ctx, repoPath, "rev-parse", "--verify", "--end-of-options", base+"^{commit}")
		return strings.TrimSpace(out), base, err
	}
	branch, err := git.DefaultBranch(repoPath)
	if err != nil {
		return "", "", errors.Wrap(err, "use --base to say what to compare with")
	}
	for _, ref := range []string{"origin/" + branch, branch} {
		if out, err := gitOutput(ctx, repoPath, "merge-base", ref, "HEAD"); err == nil {
			commit = strings.TrimSpace(out)
			return commit, fmt.Sprintf("%s (%s)", ref, commit[:min(8, len(commit))]), nil
		}
	}
	return "", "", errors.Errorf("the current branch shares no history with %s; use --base to say what to compare with", branch)
}

func gitOutput(ctx context.Context, repoPath string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = repoPath
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", errors.Errorf("git %s: %s", args[0], strings.TrimSpace(stderr.String()+" "+err.Error()))
	}
	return stdout.String(), nil
}

// checkoutCommit writes the files of a commit into dir without touching the repository.
func checkoutCommit(ctx context.Context, repoPath, commit, dir string) error {
	archive := filepath.Join(dir, "base.tar")
	if _, err := gitOutput(ctx, repoPath, "archive", "--format=tar", "--output="+archive, commit); err != nil {
		return err
	}
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer os.Remove(archive)
	defer f.Close()
	// Marks the root of the repository for the code that looks for it.
	if err := os.Mkdir(filepath.Join(dir, ".git"), 0o755); err != nil {
		return err
	}
	for r := tar.NewReader(f); ; {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if !filepath.IsLocal(h.Name) {
			continue
		}
		target := filepath.Join(dir, h.Name) //nolint:gosec // G305: IsLocal rules out leaving dir
		switch h.Typeflag {
		case tar.TypeDir:
			err = os.MkdirAll(target, 0o755)
		case tar.TypeReg:
			err = writeArchived(target, r)
		case tar.TypeSymlink:
			if filepath.IsLocal(filepath.Join(filepath.Dir(h.Name), h.Linkname)) { //nolint:gosec // G305: this is the check
				err = os.Symlink(h.Linkname, target)
			}
		}
		if err != nil {
			return err
		}
	}
}

func writeArchived(target string, r io.Reader) error {
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	f, err := os.Create(target)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, r)
	return err
}

// filesChangedSince lists the files that differ between commit and the working tree, with untracked ones.
func filesChangedSince(ctx context.Context, repoPath, commit string) ([]string, error) {
	diff, err := gitOutput(ctx, repoPath, "diff", "--name-only", "--no-renames", "-z", commit)
	if err != nil {
		return nil, err
	}
	untracked, err := gitOutput(ctx, repoPath, "ls-files", "--others", "--exclude-standard", "-z")
	if err != nil {
		return nil, err
	}
	files := strings.FieldsFunc(diff+untracked, func(r rune) bool { return r == 0 })
	slices.Sort(files)
	return slices.Compact(files), nil
}

type prover struct {
	startDate, endDate time.Time
	assets             map[string]*provedAsset
	order              []*provedAsset
	changedFiles       map[string]bool
	knownFiles         []string
	schemas            *tableSchemas
}

// affected returns the SQL assets that changed or that read, however indirectly, one that did.
func (p *prover) affected() []*provedAsset {
	affected := map[*provedAsset]bool{}
	for grew := true; grew; {
		grew = false
		for _, a := range p.order {
			if !affected[a] && (a.edited() || slices.ContainsFunc(a.reads, func(r *provedAsset) bool { return affected[r] })) {
				affected[a], grew = true, true
			}
		}
	}
	return slices.DeleteFunc(slices.Clone(p.order), func(a *provedAsset) bool {
		return !affected[a] || a.old == nil || a.new == nil || !a.new.IsSQLAsset()
	})
}

func (p *prover) load(ctx context.Context, root, inside string, isNew bool) error {
	dir := filepath.Join(root, inside)
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return nil
	}
	pipelinePaths, err := path.GetPipelinePaths(dir, PipelineDefinitionFiles)
	if err != nil {
		return err
	}
	for _, pipelinePath := range pipelinePaths {
		variants, err := DefaultPipelineBuilder.CreatePipelinesFromPath(ctx, pipelinePath, pipeline.WithMutate())
		if err != nil {
			return errors.Wrapf(err, "failed to build the pipeline at %q", pipelinePath)
		}
		for _, pl := range variants {
			pl.Commit = "" // differs between the versions by definition
			p.knownFiles = append(p.knownFiles, relativeTo(root, pl.DefinitionFile.Path))
			for _, asset := range pl.Assets {
				assetPath := relativeTo(root, asset.DefinitionFile.Path)
				p.knownFiles = append(p.knownFiles, assetPath, relativeTo(root, asset.ExecutableFile.Path))
				key := strings.Join([]string{relativeTo(root, pl.DefinitionFile.Path), pl.SelectedVariant, strings.ToLower(asset.Name)}, "\x00")
				a := p.assets[key]
				if a == nil {
					a = &provedAsset{}
					p.assets[key] = a
					p.order = append(p.order, a)
				}
				a.path = assetPath
				if isNew {
					a.new, a.newPipe = asset, pl
				} else {
					a.old, a.oldPipe = asset, pl
				}
			}
		}
	}
	return nil
}

func relativeTo(root, file string) string {
	if abs, err := filepath.Abs(file); err == nil {
		file = abs
	}
	if rel, err := filepath.Rel(root, file); err == nil {
		return filepath.ToSlash(rel)
	}
	return file
}

// prepare renders every asset, compares the settings and finds which assets read which.
func (p *prover) prepare(ctx context.Context, oldRoot, newRoot string) error {
	parser, err := sqlparser.NewSQLParser(false)
	if err != nil {
		return errors.Wrap(err, "failed to initialize the SQL parser")
	}
	defer parser.Close()

	upstreams := map[*provedAsset][]string{}
	for _, a := range p.order {
		declared, named := map[string]bool{}, map[string]bool{}
		for _, v := range []struct {
			asset *pipeline.Asset
			pl    *pipeline.Pipeline
			sql   *[]string
		}{{a.old, a.oldPipe, &a.oldSQL}, {a.new, a.newPipe, &a.newSQL}} {
			if v.asset == nil {
				continue
			}
			for _, u := range v.asset.Upstreams {
				if u.Type != "uri" {
					declared[u.Value] = true
				}
			}
			if !v.asset.IsSQLAsset() {
				*v.sql = []string{v.asset.ExecutableFile.Content}
				continue
			}
			for _, fullRefresh := range proofRuns {
				sql, err := p.render(ctx, v.pl, v.asset, fullRefresh)
				if err != nil {
					a.unreadable = errors.Wrap(err, "its template could not be rendered")
					break
				}
				*v.sql = append(*v.sql, sql)
				if dialect, err := sqlparser.AssetTypeToDialect(v.asset.Type); err == nil {
					var used []string
					if !sqlparser.IsScript(sql, dialect) {
						used, err = parser.UsedTables(sql, dialect)
					} else {
						var written []string
						var hidden string
						used, written, hidden, err = sqlparser.ScriptTables(sql, dialect)
						a.script = true
						a.writes = append(a.writes, written...)
						if hidden != "" {
							a.hidden = hidden
						}
					}
					if err != nil {
						a.unreadable = errors.Wrap(err, "its SQL could not be parsed")
					}
					for _, t := range used {
						named[t] = true
					}
				}
			}
		}
		a.tables = slices.Sorted(maps.Keys(named))
		slices.Sort(a.writes)
		a.writes = slices.Compact(a.writes)
		upstreams[a] = slices.Sorted(maps.Keys(declared))
		if a.old != nil && a.new != nil {
			if err := a.compareSettings(oldRoot, newRoot); err != nil {
				return err
			}
			a.files = p.changedParameterFiles(newRoot, a.new)
		}
	}
	for _, a := range p.order {
		a.readTables = p.tablesBehind(a)
		for _, t := range a.readTables {
			if !slices.Contains(a.reads, t.asset) {
				a.reads = append(a.reads, t.asset)
			}
		}
		for _, r := range p.tablesNamed(a, upstreams[a]) {
			if !slices.Contains(a.reads, r) {
				a.reads = append(a.reads, r)
				a.unseenReads = append(a.unseenReads, r)
			}
		}
	}
	return nil
}

// tablesBehind returns the tables that the SQL of an asset names and that an asset builds.
func (p *prover) tablesBehind(reader *provedAsset) (tables []tableOf) {
	for _, a := range p.tablesNamed(reader, reader.tables) {
		tables = append(tables, tableOf{asset: a})
	}
	for _, writer := range p.order {
		for _, written := range writer.writes {
			if !sqlparser.SameTable(written, writer.name()) && slices.ContainsFunc(reader.tables, func(name string) bool { return sqlparser.SameTable(name, written) }) {
				tables = append(tables, tableOf{asset: writer, other: written})
			}
		}
	}
	return tables
}

// tablesNamed returns the assets that the names used by reader can stand for. A name that matches one in full,
// first of all in the reader's own pipeline, means that one; otherwise every partial match counts.
func (p *prover) tablesNamed(reader *provedAsset, names []string) []*provedAsset {
	found := map[*provedAsset]bool{}
	_, pl := reader.current()
	for _, name := range names {
		var best []*provedAsset
		bestRank := 0
		for _, other := range p.order {
			if !sqlparser.SameTable(name, other.name()) {
				continue
			}
			rank := 1
			if strings.EqualFold(name, other.name()) {
				rank = 2
				if _, otherPl := other.current(); otherPl.DefinitionFile.Path == pl.DefinitionFile.Path && otherPl.SelectedVariant == pl.SelectedVariant {
					rank = 3
				}
			}
			if rank > bestRank {
				best, bestRank = nil, rank
			}
			if rank == bestRank {
				best = append(best, other)
			}
		}
		for _, other := range best {
			found[other] = true
		}
	}
	return slices.DeleteFunc(slices.Clone(p.order), func(a *provedAsset) bool { return !found[a] })
}

func (p *prover) render(ctx context.Context, pl *pipeline.Pipeline, asset *pipeline.Asset, fullRefresh bool) (string, error) {
	const runID = "prove"
	ctx = context.WithValue(ctx, pipeline.RunConfigStartDate, p.startDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigEndDate, p.endDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigExecutionDate, defaultExecutionDate)
	ctx = context.WithValue(ctx, pipeline.RunConfigRunID, runID)
	ctx = context.WithValue(ctx, pipeline.RunConfigFullRefresh, fullRefresh)
	renderer, err := jinja.NewRendererWithStartEndDates(&p.startDate, &p.endDate, &defaultExecutionDate, pl.Name, runID, pl.Variables.Value()).CloneForAsset(ctx, pl, asset)
	if err != nil {
		return "", err
	}
	return renderer.Render(asset.ExecutableFile.Content)
}

// changedParameterFiles returns the changed files the asset loads, such as the path of a seed.
func (p *prover) changedParameterFiles(root string, asset *pipeline.Asset) []string {
	var files []string
	for _, value := range asset.Parameters {
		file, ok := value.(string)
		if !ok || file == "" {
			continue
		}
		if !filepath.IsAbs(file) {
			file = filepath.Join(filepath.Dir(asset.DefinitionFile.Path), file)
		}
		if rel := relativeTo(root, file); p.changedFiles[rel] {
			files = append(files, rel)
			p.knownFiles = append(p.knownFiles, rel)
		}
	}
	slices.Sort(files)
	return files
}

// settingsWithoutEffect are the parts of an asset that don't decide which rows it returns. Any other part,
// including one added to Bruin later, counts as a change.
var settingsWithoutEffect = []string{
	"id", "name", "description", "tags", "domains", "meta", "metadata", "owner", "tier", "upstreams", "extends",
	"executable_file", "definition_file", "custom_checks", "unit_tests", "columns", "notifications", "instance",
	"rerun_cooldown", "retries", "smart_retries", "timeout", "retries_delay", "refresh_restricted",
}

var columnSettingsWithoutEffect = []string{
	"description", "tags", "owner", "domains", "meta", "checks", "upstreams", "entity_attribute", "inference", "foreign_key",
}

// replacesTable reports whether every run writes the whole result of the query and nothing else.
func replacesTable(m pipeline.Materialization) bool {
	switch m.Strategy { //nolint:exhaustive // the others build on the rows that are already there
	case pipeline.MaterializationStrategyNone, pipeline.MaterializationStrategyCreateReplace, pipeline.MaterializationStrategyTruncateInsert:
		return true
	default:
		return m.Type == pipeline.MaterializationTypeView
	}
}

func (a *provedAsset) compareSettings(oldRoot, newRoot string) error {
	settings := func(asset *pipeline.Asset, pl *pipeline.Pipeline, root string) (map[string]any, []map[string]any, error) {
		data, err := json.Marshal(asset)
		if err != nil {
			return nil, nil, err
		}
		out := map[string]any{}
		if err := json.Unmarshal(bytes.ReplaceAll(data, []byte(root), []byte("<root>")), &out); err != nil {
			return nil, nil, err
		}
		var columns []map[string]any
		list, _ := out["columns"].([]any)
		for _, item := range list {
			column, ok := item.(map[string]any)
			if !ok {
				continue
			}
			maps.DeleteFunc(column, func(k string, _ any) bool { return slices.Contains(columnSettingsWithoutEffect, k) })
			columns = append(columns, column)
		}
		maps.DeleteFunc(out, func(k string, _ any) bool { return slices.Contains(settingsWithoutEffect, k) })
		if m, ok := out["materialization"].(map[string]any); ok && replacesTable(asset.Materialization) {
			delete(m, "partition_by")
			delete(m, "cluster_by")
			if m["strategy"] == "" {
				m["strategy"] = string(pipeline.MaterializationStrategyCreateReplace)
			}
		}
		// The pipeline can set the connection.
		if connection, err := pl.GetConnectionNameForAsset(asset); err == nil {
			out["connection"] = connection
		}
		return out, columns, nil
	}
	before, oldColumns, err := settings(a.old, a.oldPipe, oldRoot)
	if err != nil {
		return err
	}
	after, newColumns, err := settings(a.new, a.newPipe, newRoot)
	if err != nil {
		return err
	}
	keys := slices.Collect(maps.Keys(before))
	keys = append(keys, slices.Collect(maps.Keys(after))...)
	slices.Sort(keys)
	for _, key := range slices.Compact(keys) {
		if !reflect.DeepEqual(before[key], after[key]) {
			a.settings = append(a.settings, key)
		}
	}
	if reflect.DeepEqual(oldColumns, newColumns) {
		return nil
	}
	if !a.new.IsSQLAsset() || !replacesTable(a.new.Materialization) {
		a.settings = append(a.settings, "columns")
		return nil
	}
	// Some platforms cast the query's result to the declared types.
	types := func(columns []map[string]any) map[string]string {
		out := map[string]string{}
		for _, c := range columns {
			name, _ := c["name"].(string)
			out[name] = fmt.Sprint(c["type"], c["precision"], c["scale"], c["length"], c["collation"], c["default"], c["nullable"], c["mask"])
		}
		return out
	}
	oldTypes, newTypes := types(oldColumns), types(newColumns)
	for _, asset := range []*pipeline.Asset{a.old, a.new} {
		for _, c := range asset.Columns {
			if oldTypes[c.Name] != newTypes[c.Name] && !slices.Contains(a.typedColumns, c.Name) {
				a.typedColumns = append(a.typedColumns, c.Name)
			}
		}
	}
	return nil
}

// maxProofPasses bounds the work on assets that read themselves or each other.
const maxProofPasses = 10

// run compares the assets until what each one reads is settled, whatever order they come in.
func (p *prover) run(ctx context.Context) {
	schemas := [2]sqlparser.Schema{{}, {}}
	for _, a := range p.order {
		for i, asset := range []*pipeline.Asset{a.old, a.new} {
			if asset == nil || len(asset.Columns) == 0 {
				continue
			}
			columns := map[string]string{}
			for _, c := range asset.Columns {
				columns[c.Name] = c.Type
			}
			schemas[i][asset.Name] = columns
		}
	}
	// Either version may be the one that declares a column.
	schema := schemas[1]
	for table, columns := range schemas[0] {
		if schema[table] == nil {
			schema[table] = columns
			continue
		}
		maps.Copy(schema[table], columns)
	}

	order := p.upstreamsFirst()
	for pass := 0; ; pass++ {
		settled := true
		for _, a := range order {
			var inputs []*sqlparser.QueryComparison
			for _, r := range a.reads {
				inputs = append(inputs, r.result...)
			}
			for _, t := range a.readTables { // a script can change one of its tables and nothing else
				inputs = append(inputs, t.change(0), t.change(1))
			}
			if a.result != nil && slices.Equal(inputs, a.resultFor) {
				continue
			}
			written := a.written
			a.written = nil
			var result []*sqlparser.QueryComparison
			if pass < maxProofPasses || a.old == nil || a.new == nil {
				result = a.compare(ctx, schema, p.schemas)
			} else {
				result = a.cannotTell("it reads a table that depends on it")
			}
			a.resultFor = inputs
			if reflect.DeepEqual(result, a.result) && reflect.DeepEqual(written, a.written) {
				a.written = written
				continue
			}
			a.result = result
			settled = false
		}
		if settled {
			return
		}
	}
}

// upstreamsFirst returns the assets so that each one comes after those it reads, as far as they don't read each other.
func (p *prover) upstreamsFirst() []*provedAsset {
	out := make([]*provedAsset, 0, len(p.order))
	visited := map[*provedAsset]bool{}
	var visit func(a *provedAsset)
	visit = func(a *provedAsset) {
		if visited[a] {
			return
		}
		visited[a] = true
		for _, r := range a.reads {
			visit(r)
		}
		out = append(out, a)
	}
	for _, a := range p.order {
		visit(a)
	}
	return out
}

func (a *provedAsset) cannotTell(reason string) []*sqlparser.QueryComparison {
	c := &sqlparser.QueryComparison{Verdict: sqlparser.QueryUnknown, Reason: reason}
	return []*sqlparser.QueryComparison{c, c}
}

// changedReads returns the names of the changed tables the asset reads.
func (a *provedAsset) changedReads() []string {
	names := a.changed(a.unseenReads)
	for _, t := range a.readTables {
		if t.asset != a && t.changed() {
			names = append(names, t.name())
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func (a *provedAsset) changed(assets []*provedAsset) []string {
	var names []string
	for _, r := range assets {
		if r != a && slices.ContainsFunc(r.result, func(c *sqlparser.QueryComparison) bool { return c.Verdict != sqlparser.QueryEquivalent }) {
			names = append(names, r.name())
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func (a *provedAsset) compare(ctx context.Context, declared sqlparser.Schema, schemas *tableSchemas) []*sqlparser.QueryComparison {
	equivalent := &sqlparser.QueryComparison{Verdict: sqlparser.QueryEquivalent}
	switch reads := a.changedReads(); {
	case a.old == nil:
		return []*sqlparser.QueryComparison{{Verdict: proveAdded}, {Verdict: proveAdded}}
	case a.new == nil:
		return []*sqlparser.QueryComparison{{Verdict: proveRemoved}, {Verdict: proveRemoved}}
	case a.unreadable != nil:
		return a.cannotTell(a.unreadable.Error())
	case len(reads) == 0 && !a.edited():
		return []*sqlparser.QueryComparison{equivalent, equivalent}
	case len(a.files) > 0:
		return a.cannotTell("it loads " + strings.Join(a.files, ", ") + ", which changed")
	case !a.new.IsSQLAsset() || !a.old.IsSQLAsset():
		switch {
		case !slices.Equal(a.oldSQL, a.newSQL):
			return a.cannotTell("its code changed, and only SQL can be compared")
		case a.edited():
			return a.cannotTell("its settings changed: " + strings.Join(a.settings, ", "))
		default:
			return a.cannotTell("it is not a SQL asset, and a table it depends on changed")
		}
	case len(a.settings) > 0:
		c := &sqlparser.QueryComparison{Verdict: sqlparser.QueryChanged, RowsChanged: true, Reason: "its settings changed: " + strings.Join(a.settings, ", ")}
		return []*sqlparser.QueryComparison{c, c}
	}

	if unseen := a.changed(a.unseenReads); len(unseen) > 0 {
		return a.cannotTell("it depends on " + strings.Join(unseen, ", ") + ", which changed, but its SQL does not say how")
	}
	dialect, err := sqlparser.AssetTypeToDialect(a.new.Type)
	if err != nil {
		return a.cannotTell(err.Error())
	}
	out := make([]*sqlparser.QueryComparison, len(proofRuns))
	tables := sqlparser.KnownTables{Declared: declared, Complete: schemas.known(ctx, a)}
	var returned []string // the columns of the query
	if declaresPositions(a.new) {
		if t := schemas.fromSQL(ctx, a); t != nil {
			returned = t.Columns
		}
	}
	for run := range proofRuns {
		upstreams := map[string]*sqlparser.QueryComparison{}
		for _, t := range a.readTables {
			change := t.change(run)
			if change == nil || change.Verdict == sqlparser.QueryEquivalent || (a.script && t.asset == a) {
				continue // a script's own earlier output is followed within it
			}
			if _, twice := upstreams[t.name()]; twice {
				change = &sqlparser.QueryComparison{Verdict: sqlparser.QueryChanged, RowsChanged: true}
			}
			upstreams[t.name()] = change
		}
		switch {
		case len(upstreams) == 0 && a.oldSQL[run] == a.newSQL[run] && !a.script:
			out[run] = a.afterWriting(equivalent, returned)
			a.written = append(a.written, nil)
		case len(upstreams) == 0 && a.oldSQL[run] == a.newSQL[run] && len(a.typedColumns) == 0 && !a.movedColumns():
			out[run] = equivalent
			a.written = append(a.written, nil)
		case a.script:
			script := sqlparser.CompareScripts(a.oldSQL[run], a.newSQL[run], dialect, tables, upstreams)
			a.written = append(a.written, script.Tables)
			var all []*sqlparser.QueryComparison
			if script.Result != nil {
				all = append(all, a.afterWriting(script.Result, returned))
			}
			for _, name := range slices.Sorted(maps.Keys(script.Tables)) {
				all = append(all, script.Tables[name])
			}
			merged := *equivalent
			if len(all) > 0 {
				merged = mergeComparisons(all)
			}
			out[run] = &merged
		default:
			out[run] = a.afterWriting(sqlparser.CompareQueries(a.oldSQL[run], a.newSQL[run], dialect, tables, upstreams), returned)
			a.written = append(a.written, nil)
		}
	}
	if hooks := a.new.Hooks; len(hooks.Pre)+len(hooks.Post) > 0 && (len(a.changedReads()) > 0 || slices.ContainsFunc(out, func(c *sqlparser.QueryComparison) bool { return c.Verdict != sqlparser.QueryEquivalent })) {
		a.written = nil // the hooks may write the tables of a script too
		return a.cannotTell("its hooks run SQL that may use what changed")
	}
	return out
}

// declaresPositions reports whether the first column of the query goes to the first declared column, and so on,
// whatever they are called. That is how SQL Server creates a table when every column has a type, which a full
// refresh does with any strategy.
func declaresPositions(asset *pipeline.Asset) bool {
	return asset.Type == pipeline.AssetTypeMsSQLQuery && asset.Materialization.Type == pipeline.MaterializationTypeTable && len(asset.Columns) > 0 &&
		!slices.ContainsFunc(asset.Columns, func(c pipeline.Column) bool {
			return strings.TrimSpace(c.Name) == "" || strings.TrimSpace(c.Type) == ""
		})
}

// movedColumns reports whether the declared columns alone put the values of the query in other columns.
func (a *provedAsset) movedColumns() bool {
	before, after := declaresPositions(a.old), declaresPositions(a.new)
	return before != after || (after && !slices.EqualFunc(a.old.Columns, a.new.Columns, func(x, y pipeline.Column) bool { return strings.EqualFold(x.Name, y.Name) }))
}

// misplaces reports whether what changed can put values in other columns than the ones that the query names.
// returned are the columns of the query, if they are known.
func (a *provedAsset) misplaces(c *sqlparser.QueryComparison, returned []string) bool {
	if c.Verdict == sqlparser.QueryEquivalent && !a.movedColumns() {
		return false
	}
	if declaresPositions(a.old) || declaresPositions(a.new) {
		return a.movedColumns() || !c.KeepsPositions() ||
			!slices.EqualFunc(returned, a.new.Columns, func(name string, c pipeline.Column) bool { return strings.EqualFold(name, c.Name) })
	}
	switch m := a.new.Materialization; m.Strategy { //nolint:exhaustive // the others create the table or name the columns
	case pipeline.MaterializationStrategyTruncateInsert, pipeline.MaterializationStrategyAppend, pipeline.MaterializationStrategyDeleteInsert, pipeline.MaterializationStrategyTimeInterval:
		return !m.SchemaEvolution.IsEnabled() && !c.KeepsPositions()
	default:
		return false
	}
}

// afterWriting turns what changed in the query's result into what changes in the table it is written to.
func (a *provedAsset) afterWriting(c *sqlparser.QueryComparison, returned []string) *sqlparser.QueryComparison {
	if c.Verdict == sqlparser.QueryUnknown {
		return c
	}
	if (!c.RowsChanged || c.RowsOnly != "") && a.misplaces(c, returned) {
		return &sqlparser.QueryComparison{
			Verdict: sqlparser.QueryChanged, RowsChanged: true, Added: c.Added, Removed: c.Removed,
			Reason: "its columns are written by position, and that may have changed",
		}
	}
	if c.RowsChanged {
		if c.RowsOnly != "" && (!replacesTable(a.new.Materialization) || len(a.typedColumns) > 0) {
			// The rows that earlier runs wrote stay, whatever the query returns now.
			out := *c
			out.RowsOnly, out.Changed = "", nil
			return &out
		}
		return c
	}
	if len(a.typedColumns) > 0 {
		out := *c
		out.Verdict = sqlparser.QueryChanged
		out.Changed = slices.Clone(c.Changed)
		for _, name := range a.typedColumns {
			if !slices.ContainsFunc(slices.Concat(out.Changed, out.Added, out.Removed), func(n string) bool { return strings.EqualFold(n, name) }) {
				out.Changed = append(out.Changed, name)
			}
		}
		c = &out
	}
	if c.Verdict == sqlparser.QueryEquivalent || replacesTable(a.new.Materialization) || a.new.Materialization.Strategy == pipeline.MaterializationStrategyAppend {
		return c
	}

	// The other strategies look at some columns to decide which rows to keep.
	m := a.new.Materialization
	keys := append(a.new.ColumnNamesWithPrimaryKey(), m.IncrementalKey)
	whole := m.IncrementalPredicate != "" || slices.ContainsFunc(a.new.Columns, func(c pipeline.Column) bool { return c.MergeSQL != "" })
	switch m.Strategy { //nolint:exhaustive // the rest may use any column
	case pipeline.MaterializationStrategyMerge, pipeline.MaterializationStrategyDeleteInsert, pipeline.MaterializationStrategyTimeInterval:
	default:
		whole = true
	}
	for _, name := range slices.Concat(c.Changed, c.Added, c.Removed) {
		if whole || slices.ContainsFunc(keys, func(k string) bool { return strings.EqualFold(k, name) }) {
			return &sqlparser.QueryComparison{
				Verdict: sqlparser.QueryChanged, RowsChanged: true, Added: c.Added, Removed: c.Removed,
				Reason: fmt.Sprintf("the %s strategy uses %s to decide which rows to keep", m.Strategy, name),
			}
		}
	}
	return c
}

func (p *prover) report(base string) *proveReport {
	out := &proveReport{Base: base, Compared: len(p.order), Assets: []*provenAsset{}}
	anyEdited := slices.ContainsFunc(p.order, (*provedAsset).edited)
	for _, a := range p.order {
		through := a.changedReads()
		if !a.edited() && len(through) == 0 && (a.unreadable == nil || !anyEdited) {
			continue
		}
		asset, pl := a.current()
		out.Assets = append(out.Assets, &provenAsset{
			Pipeline: pl.Name, Variant: pl.SelectedVariant, Name: asset.Name, Path: a.path, Edited: a.edited(), Through: through,
			QueryComparison: mergeComparisons(a.result), Tables: a.tablesWritten(),
		})
	}
	for _, a := range p.order {
		if a.hidden != "" && (anyEdited || len(p.changedFiles) > 0) {
			out.Hidden = append(out.Hidden, hiddenCode{a.name(), a.hidden})
		}
	}
	slices.SortStableFunc(out.Assets, func(a, b *provenAsset) int { return strings.Compare(a.Name, b.Name) })
	for file := range p.changedFiles {
		// Macros and glossaries reach the comparison through the assets that use them.
		if ext := filepath.Ext(file); ext == ".md" || strings.HasPrefix(filepath.Base(file), "glossary.y") || slices.Contains(p.knownFiles, file) || p.isMacro(file) {
			continue
		}
		out.OtherFiles = append(out.OtherFiles, file)
	}
	slices.Sort(out.OtherFiles)
	out.UnreadTables = p.schemas.unread()
	return out
}

// tablesWritten returns what differs in each table that a script writes, unless that is only the asset's own.
func (a *provedAsset) tablesWritten() (out []provenTable) {
	if a.old == nil || a.new == nil || !slices.ContainsFunc(a.writes, func(name string) bool { return !sqlparser.SameTable(name, a.name()) }) {
		return nil
	}
	for _, name := range a.writes {
		var changes []*sqlparser.QueryComparison
		for run := range proofRuns {
			change := &sqlparser.QueryComparison{Verdict: sqlparser.QueryEquivalent}
			if len(a.written) > run && a.written[run] == nil || len(a.written) == 0 {
				change = a.result[run]
			} else if known := a.written[run][name]; known != nil {
				change = known
			}
			changes = append(changes, change)
		}
		out = append(out, provenTable{Name: name, QueryComparison: mergeComparisons(changes)})
	}
	return out
}

func (p *prover) isMacro(file string) bool {
	return filepath.Ext(file) == ".sql" && slices.ContainsFunc(p.knownFiles, func(known string) bool {
		return slices.ContainsFunc(PipelineDefinitionFiles, func(name string) bool { return filepath.Base(known) == name }) &&
			strings.HasPrefix(file, strings.TrimPrefix(filepath.ToSlash(filepath.Dir(known))+"/macros/", "./"))
	})
}

// mergeComparisons sums up what can change in any kind of run.
func mergeComparisons(results []*sqlparser.QueryComparison) sqlparser.QueryComparison {
	out := *results[0]
	for _, r := range results[1:] {
		switch {
		case out.Verdict == sqlparser.QueryUnknown || r.Verdict == sqlparser.QueryEquivalent:
			continue
		case r.Verdict == sqlparser.QueryUnknown || out.Verdict == sqlparser.QueryEquivalent:
			out = *r
			continue
		}
		union := func(a, b []string) []string {
			both := slices.Concat(a, b)
			slices.Sort(both)
			return slices.Compact(both)
		}
		if out.Reason == "" {
			out.Reason = r.Reason
		}
		out.RowsExplained = (out.RowsExplained || !out.RowsChanged) && (r.RowsExplained || !r.RowsChanged)
		out.RowChanges = slices.Clone(out.RowChanges)
		for _, c := range r.RowChanges {
			if !slices.Contains(out.RowChanges, c) {
				out.RowChanges = append(out.RowChanges, c)
			}
		}
		oneWay := out.RowsOnly == r.RowsOnly || !out.RowsChanged || !r.RowsChanged
		if out.RowsOnly == "" {
			out.RowsOnly = r.RowsOnly
		}
		out.RowsChanged = out.RowsChanged || r.RowsChanged
		out.RowsExplained = out.RowsExplained && out.RowsChanged
		out.Reordered = out.Reordered || r.Reordered
		out.Changed, out.Added, out.Removed = union(out.Changed, r.Changed), union(out.Added, r.Added), union(out.Removed, r.Removed)
		if !oneWay {
			out.RowsOnly = ""
		}
		if out.RowsChanged && out.RowsOnly == "" {
			out.Changed = nil // any of them may
		}
	}
	return out
}

func (r *proveReport) print(w io.Writer) {
	fmt.Fprintf(w, "Compared %d assets with %s.\n", r.Compared, r.Base)
	unaffected := 0
	groups := []struct {
		title string
		has   func(a *provenAsset) bool
	}{
		{"Cannot tell", func(a *provenAsset) bool { return a.Verdict == sqlparser.QueryUnknown }},
		{"Rows may change", func(a *provenAsset) bool {
			return a.Verdict == sqlparser.QueryChanged && a.RowsChanged && !a.RowsExplained
		}},
		{"Rows may change, and only for these reasons", func(a *provenAsset) bool {
			return a.Verdict == sqlparser.QueryChanged && a.RowsChanged && a.RowsExplained
		}},
		{"Only these columns change", func(a *provenAsset) bool { return a.Verdict == sqlparser.QueryChanged && !a.RowsChanged }},
		{"Edited, and proven to return the same result", func(a *provenAsset) bool { return a.Verdict == sqlparser.QueryEquivalent && a.Edited }},
		{"Added", func(a *provenAsset) bool { return a.Verdict == proveAdded }},
		{"Removed", func(a *provenAsset) bool { return a.Verdict == proveRemoved }},
	}
	for _, g := range groups {
		first := true
		for _, a := range r.Assets {
			if !g.has(a) {
				continue
			}
			if first {
				fmt.Fprintf(w, "\n%s:\n", g.title)
				first = false
			}
			if len(a.Tables) > 0 {
				a.printTables(w)
				continue
			}
			fmt.Fprintf(w, "  %s%s\n", a.Name, a.details())
			printRowChanges(w, "    ", a.RowChanges)
		}
	}
	for _, a := range r.Assets {
		if a.Verdict == sqlparser.QueryEquivalent && !a.Edited {
			unaffected++
		}
	}
	fmt.Fprintln(w)
	if len(r.Assets) == 0 {
		fmt.Fprintln(w, "No asset changed.")
	}
	if unaffected > 0 {
		fmt.Fprintf(w, "%d more read a changed table and are proven to return the same result.\n", unaffected)
	}
	if untouched := r.Compared - len(r.Assets); untouched > 0 && len(r.Assets) > 0 {
		fmt.Fprintf(w, "The other %d neither changed nor read a changed table.\n", untouched)
	}
	if len(r.Hidden) > 0 {
		fmt.Fprintf(w, "\nNot followed: these assets run code that their SQL does not show. What that code reads and writes is not part of the answers.\n")
		for _, h := range r.Hidden {
			fmt.Fprintf(w, "  %s: %s\n", h.Asset, h.Statement)
		}
	}
	if len(r.UnreadTables) > 0 {
		fmt.Fprintf(w, "\nCould not read the columns of these tables, so the answers rely on the SQL alone there.\n")
		for _, t := range r.UnreadTables {
			fmt.Fprintf(w, "  %s: %s\n", t.Table, t.Reason)
		}
	}
	if len(r.OtherFiles) > 0 {
		fmt.Fprintf(w, "\nNot checked: these changed files belong to no asset. Code that uses them may behave differently.\n")
		const shown = 10
		for _, f := range r.OtherFiles[:min(shown, len(r.OtherFiles))] {
			fmt.Fprintf(w, "  %s\n", f)
		}
		if more := len(r.OtherFiles) - shown; more > 0 {
			fmt.Fprintf(w, "  and %d more\n", more)
		}
	}
}

func printRowChanges(w io.Writer, indent string, changes []sqlparser.RowChange) {
	for _, c := range changes {
		if c.In != "" {
			c.Detail = "in " + c.In + ": " + c.Detail
		}
		fmt.Fprintf(w, "%s- %s\n", indent, c.Detail)
	}
}

// printTables prints an asset whose script writes several tables, table by table.
func (a *provenAsset) printTables(w io.Writer) {
	fmt.Fprintf(w, "  %s, which writes:\n", a.Name)
	for _, t := range a.Tables {
		table := &provenAsset{QueryComparison: t.QueryComparison}
		verdict := "same result"
		switch {
		case t.Verdict == sqlparser.QueryUnknown:
			verdict = "cannot tell"
		case t.RowsChanged && t.RowsExplained:
			verdict = "rows may change, and only for these reasons"
		case t.RowsChanged:
			verdict = "rows may change"
		case t.Verdict == sqlparser.QueryChanged:
			verdict = "only these columns change"
		}
		fmt.Fprintf(w, "    %s: %s%s\n", t.Name, verdict, table.details())
		printRowChanges(w, "      ", t.RowChanges)
	}
}

func (a *provenAsset) details() string {
	var parts []string
	changed := ""
	switch a.RowsOnly {
	case sqlparser.RowsOnlyAdded:
		parts, changed = append(parts, "only adds rows, or repeats some"), "in the others only these columns change: "
	case sqlparser.RowsOnlyRemoved:
		parts, changed = append(parts, "only removes rows"), "in the others only these columns change: "
	}
	if changed != "" && len(a.Changed) == 0 {
		parts[0] += ", and keeps the values of the others"
	}
	for _, list := range []struct {
		label string
		names []string
	}{{changed, a.Changed}, {"added ", a.Added}, {"removed ", a.Removed}} {
		if len(list.names) > 0 {
			parts = append(parts, list.label+strings.Join(list.names, ", "))
		}
	}
	if a.Reordered {
		parts = append(parts, "columns in another order")
	}
	if a.Reason != "" {
		parts = append(parts, a.Reason)
	}
	if len(a.Through) > 0 && len(a.RowChanges) == 0 && a.Verdict != proveAdded && a.Verdict != proveRemoved {
		parts = append(parts, "reads "+strings.Join(a.Through, ", "))
	}
	if a.Variant != "" {
		parts = append(parts, "variant "+a.Variant)
	}
	if len(parts) == 0 {
		return ""
	}
	return ": " + strings.Join(parts, "; ")
}
