package scheduler

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bruin-data/bruin/pkg/helpers"
	"github.com/bruin-data/bruin/pkg/logger"
	"github.com/bruin-data/bruin/pkg/pipeline"
	"github.com/bruin-data/bruin/pkg/version"
	"github.com/google/uuid"
	"github.com/spf13/afero"
	"go.uber.org/zap"
)

type TaskInstanceStatus int

func (s TaskInstanceStatus) String() string {
	switch s {
	case Pending:
		return "pending"
	case Queued:
		return "queued"
	case Running:
		return "running"
	case Failed:
		return "failed"
	case UpstreamFailed:
		return "upstream_failed"
	case Succeeded:
		return "succeeded"
	case Skipped:
		return "skipped"
	}
	return "unknown"
}

func StatusFromString(status string) TaskInstanceStatus {
	switch strings.ToLower(status) {
	case "pending":
		return Pending
	case "queued":
		return Queued
	case "running":
		return Running
	case "failed":
		return Failed
	case "upstream_failed":
		return UpstreamFailed
	case "succeeded":
		return Succeeded
	case "skipped":
		return Skipped
	default:
		return -1
	}
}

type TaskInstanceType int

func (s TaskInstanceType) String() string {
	switch s {
	case TaskInstanceTypeMain:
		return "main"
	case TaskInstanceTypeColumnCheck:
		return "column_test"
	case TaskInstanceTypeCustomCheck:
		return "custom_test"
	case TaskInstanceTypeMetadataPush:
		return "metadata_push"
	}
	return "unknown"
}

const (
	Pending TaskInstanceStatus = iota
	Queued
	Running
	Failed
	UpstreamFailed
	Succeeded
	Skipped
)

const (
	TaskInstanceTypeMain TaskInstanceType = iota
	TaskInstanceTypeColumnCheck
	TaskInstanceTypeCustomCheck
	TaskInstanceTypeMetadataPush
)

type TaskInstance interface {
	GetPipeline() *pipeline.Pipeline
	GetAsset() *pipeline.Asset
	GetType() TaskInstanceType
	GetHumanID() string
	GetHumanReadableDescription() string

	GetStatus() TaskInstanceStatus
	MarkAs(status TaskInstanceStatus)
	Completed() bool
	Blocking() bool

	GetUpstream() []TaskInstance
	GetDownstream() []TaskInstance
	AddUpstream(t TaskInstance)
	AddDownstream(t TaskInstance)
}

type PipelineState struct {
	Cmdline    []string  `json:"cmdline"`
	Parameters RunConfig `json:"parameters"`
	Metadata   Metadata  `json:"metadata"`
	// Summary counts the run's tasks by type, then by status.
	Summary           map[string]map[string]int `json:"summary,omitempty"`
	State             []*PipelineAssetState     `json:"state"`
	Version           string                    `json:"version"`
	TimeStamp         time.Time                 `json:"timestamp"`
	RunID             string                    `json:"run_id"`
	CompatibilityHash string                    `json:"compatibility_hash"`
	// BackfillID groups the per-run logs of one backfill (--backfill-id).
	BackfillID string `json:"backfill_id,omitempty"`
	// BackfillTotal is the backfill's chunk count, for progress (--backfill-total).
	BackfillTotal int `json:"backfill_total,omitempty"`
}

type RunConfig struct {
	Downstream             bool     `json:"downstream"`
	StartDate              string   `json:"startDate"`
	EndDate                string   `json:"endDate"`
	Workers                int      `json:"workers"`
	Environment            string   `json:"environment"`
	Force                  bool     `json:"force"`
	PushMetadata           bool     `json:"pushMetadata"`
	NoLogFile              bool     `json:"noLogFile"`
	FullRefresh            bool     `json:"fullRefresh"`
	Selector               string   `json:"selector"`
	Tag                    string   `json:"tag"`
	ExcludeTag             string   `json:"excludeTag,omitempty"`
	ExcludeTags            []string `json:"excludeTags,omitempty"`
	Only                   []string `json:"only"`
	Output                 string   `json:"output"`
	ExpUseWingetForUv      bool     `json:"expUseWingetForUv"`
	ConfigFilePath         string   `json:"configFilePath"`
	SensorMode             string   `json:"sensorMode"`
	ApplyIntervalModifiers bool     `json:"applyIntervalModifiers"`
	Annotations            string   `json:"annotations"`
	VariableOverrides      []string `json:"variableOverrides,omitempty"`
	// ExecutionDate keeps time-dependent templates stable across retries.
	ExecutionDate time.Time `json:"executionDate,omitzero"`
	// ConnectionOverride is the connection the asset was run on instead of its own, so continuing
	// the run doesn't go back to its own connection.
	ConnectionOverride string `json:"connectionOverride,omitempty"`
}

type PipelineAssetState struct {
	Name   string               `json:"name"`
	Status string               `json:"status"`
	Tasks  []*PipelineTaskState `json:"tasks,omitempty"`
	// SucceededEarlier marks an asset --continue skipped because an earlier run succeeded it.
	SucceededEarlier bool `json:"succeeded_earlier,omitempty"`
}

// PipelineTaskState is the outcome of one of an asset's tasks: the asset itself or one of its checks.
type PipelineTaskState struct {
	Type   string `json:"type"`
	Name   string `json:"name,omitempty"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

type Metadata struct {
	Version string `json:"version"`
	OS      string `json:"os"`
}

type AssetInstance struct {
	ID       string
	HumanID  string
	Pipeline *pipeline.Pipeline
	Asset    *pipeline.Asset

	status     TaskInstanceStatus
	upstream   []TaskInstance
	downstream []TaskInstance
}

type CheckUniqueID struct {
	ID    string
	Asset *pipeline.Asset
}

func (t *AssetInstance) GetHumanID() string {
	return t.HumanID
}

func (t *AssetInstance) GetHumanReadableDescription() string {
	return t.Asset.Name
}

func (t *AssetInstance) GetStatus() TaskInstanceStatus {
	return t.status
}

func (t *AssetInstance) Completed() bool {
	return t.status == Failed || t.status == Succeeded || t.status == UpstreamFailed || t.status == Skipped
}

func (t *AssetInstance) Blocking() bool {
	return true
}

func (t *AssetInstance) MarkAs(status TaskInstanceStatus) {
	t.status = status
}

func (t *AssetInstance) GetPipeline() *pipeline.Pipeline {
	return t.Pipeline
}

func (t *AssetInstance) GetAsset() *pipeline.Asset {
	return t.Asset
}

func (t *AssetInstance) GetType() TaskInstanceType {
	return TaskInstanceTypeMain
}

func (t *AssetInstance) GetUpstream() []TaskInstance {
	return t.upstream
}

func (t *AssetInstance) GetDownstream() []TaskInstance {
	return t.downstream
}

func (t *AssetInstance) AddUpstream(task TaskInstance) {
	t.upstream = append(t.upstream, task)
}

func (t *AssetInstance) AddDownstream(task TaskInstance) {
	t.downstream = append(t.downstream, task)
}

type ColumnCheckInstance struct {
	*AssetInstance

	parentID      string
	Column        *pipeline.Column
	Check         *pipeline.ColumnCheck
	ExecutedQuery string
}

func (t *ColumnCheckInstance) GetType() TaskInstanceType {
	return TaskInstanceTypeColumnCheck
}

func (t *ColumnCheckInstance) GetHumanReadableDescription() string {
	return fmt.Sprintf("%s - Column '%s' / Check '%s'", t.Asset.Name, t.Column.Name, t.Check.Name)
}

func (t *ColumnCheckInstance) Blocking() bool {
	return t.Check.Blocking.Bool()
}

type CustomCheckInstance struct {
	*AssetInstance

	Check         *pipeline.CustomCheck
	ExecutedQuery string
}

func (t *CustomCheckInstance) GetType() TaskInstanceType {
	return TaskInstanceTypeCustomCheck
}

func (t *CustomCheckInstance) GetHumanReadableDescription() string {
	return fmt.Sprintf("%s - Custom Check '%s'", t.Asset.Name, t.Check.Name)
}

func (t *CustomCheckInstance) Blocking() bool {
	return t.Check.Blocking.Bool()
}

type MetadataPushInstance struct {
	*AssetInstance
}

func (t *MetadataPushInstance) GetType() TaskInstanceType {
	return TaskInstanceTypeMetadataPush
}

func (t *MetadataPushInstance) GetHumanReadableDescription() string {
	return t.Asset.Name + " - Metadata Push"
}

func (t *MetadataPushInstance) Blocking() bool {
	return false
}

type TaskExecutionResult struct {
	Instance TaskInstance
	Error    error
}

type InstancesByType map[TaskInstanceType][]TaskInstance

func (i InstancesByType) AddUpstreamByType(instanceType TaskInstanceType, upstream TaskInstance) {
	foundInstances := i[instanceType]
	for _, instance := range foundInstances {
		instance.AddUpstream(upstream)
		upstream.AddDownstream(instance)
	}
}

func (i InstancesByType) AddDownstreamByType(instanceType TaskInstanceType, downstream TaskInstance) {
	foundInstances := i[instanceType]
	for _, instance := range foundInstances {
		instance.AddDownstream(downstream)
		downstream.AddUpstream(instance)
	}
}

// StatusChangeEvent is emitted when a task instance's status changes.
type StatusChangeEvent struct {
	Instance  TaskInstance
	OldStatus TaskInstanceStatus
	NewStatus TaskInstanceStatus
}

type Scheduler struct {
	logger           logger.Logger
	taskScheduleLock sync.Mutex
	pipeline         *pipeline.Pipeline

	taskInstances []TaskInstance
	taskNameMap   map[string]InstancesByType

	connectionLimits    map[string]int
	taskConnectionNames map[TaskInstance][]string

	WorkQueue chan TaskInstance
	Results   chan *TaskExecutionResult

	// stopped is set under taskScheduleLock when Run exits due to context
	// cancellation. Tick checks it before pushing to WorkQueue to avoid
	// sending on a channel that Run has closed.
	stopped bool

	runID          string
	onStatusChange func(StatusChangeEvent)

	// succeededEarlier holds the assets RestoreState skipped because an earlier run succeeded them.
	succeededEarlier map[string]bool

	taskErrors map[TaskInstance]error
	// MaskError redacts credentials from the failure reasons written to the run state.
	MaskError func(string) string
}

func (s *Scheduler) recordError(result *TaskExecutionResult) {
	if result.Error == nil {
		return
	}
	if s.taskErrors == nil {
		s.taskErrors = make(map[TaskInstance]error)
	}
	s.taskErrors[result.Instance] = result.Error
}

type ConnectionDetailsGetter interface {
	GetConnectionDetails(name string) any
}

type MaxConcurrentAssetsGetter interface {
	GetMaxConcurrentAssets() *int
}

// SetOnStatusChange registers a callback that fires whenever a task instance status changes.
func (s *Scheduler) SetOnStatusChange(fn func(StatusChangeEvent)) {
	s.onStatusChange = fn
}

// GetTaskInstances returns all task instances for read-only access (e.g. TUI initialization).
func (s *Scheduler) GetTaskInstances() []TaskInstance {
	return s.taskInstances
}

// GetAssetCountWithTasksPending returns the number of assets that have tasks (wether checks, main or metadata pushes) pending.
func (s *Scheduler) GetAssetCountWithTasksPending() int {
	assets := make(map[string]bool)
	for _, instance := range s.taskInstances {
		if instance.GetStatus() == Pending {
			assets[instance.GetAsset().ID] = true
		}
	}

	return len(assets)
}

func (s *Scheduler) InstanceCount() int {
	return len(s.taskInstances)
}

func (s *Scheduler) InstanceCountByStatus(status TaskInstanceStatus) int {
	count := 0
	for _, i := range s.taskInstances {
		if i.GetStatus() == status {
			count++
		}
	}

	return count
}

func (s *Scheduler) SetConnectionLimits(limits map[string]int) error {
	if len(limits) == 0 {
		return s.setConnectionLimits(nil, nil)
	}

	taskConnectionNames, err := s.resolveConnectionNamesForActiveTasks()
	if err != nil {
		return err
	}

	return s.setConnectionLimits(limits, taskConnectionNames)
}

func (s *Scheduler) SetConnectionLimitsFromDetails(baseLimits map[string]int, getter ConnectionDetailsGetter) error {
	if len(baseLimits) == 0 && getter == nil {
		return s.setConnectionLimits(nil, nil)
	}

	taskConnectionNames, err := s.resolveConnectionNamesForActiveTasks()
	if err != nil {
		return err
	}

	limits, err := s.connectionLimitsFromDetails(baseLimits, getter, taskConnectionNames)
	if err != nil {
		return err
	}

	return s.setConnectionLimits(limits, taskConnectionNames)
}

func (s *Scheduler) setConnectionLimits(limits map[string]int, taskConnectionNames map[TaskInstance][]string) error {
	if len(limits) == 0 {
		s.connectionLimits = nil
		s.taskConnectionNames = nil
		return nil
	}

	connectionLimits := make(map[string]int, len(limits))
	for name, limit := range limits {
		if limit <= 0 {
			return fmt.Errorf("connection %q has concurrency limit %d, must be greater than 0", name, limit)
		}
		connectionLimits[name] = limit
	}

	s.connectionLimits = connectionLimits
	s.taskConnectionNames = taskConnectionNames

	return nil
}

func (s *Scheduler) ConnectionLimitsFromDetails(baseLimits map[string]int, getter ConnectionDetailsGetter) (map[string]int, error) {
	var taskConnectionNames map[TaskInstance][]string
	if getter != nil {
		var err error
		taskConnectionNames, err = s.resolveConnectionNamesForActiveTasks()
		if err != nil {
			return nil, err
		}
	}

	return s.connectionLimitsFromDetails(baseLimits, getter, taskConnectionNames)
}

func (s *Scheduler) connectionLimitsFromDetails(baseLimits map[string]int, getter ConnectionDetailsGetter, taskConnectionNames map[TaskInstance][]string) (map[string]int, error) {
	limits := make(map[string]int, len(baseLimits))
	for name, limit := range baseLimits {
		if limit <= 0 {
			return nil, fmt.Errorf("connection %q has concurrency limit %d, must be greater than 0", name, limit)
		}
		limits[name] = limit
	}

	if getter == nil {
		return limits, nil
	}

	seen := make(map[string]struct{})
	for _, names := range taskConnectionNames {
		for _, name := range names {
			if name == "" {
				continue
			}
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}

			details := getter.GetConnectionDetails(name)
			limited, ok := details.(MaxConcurrentAssetsGetter)
			if !ok {
				continue
			}
			limit := limited.GetMaxConcurrentAssets()
			if limit == nil {
				continue
			}
			if *limit <= 0 {
				return nil, fmt.Errorf("connection %q has max_concurrent_assets %d, must be greater than 0", name, *limit)
			}
			limits[name] = *limit
		}
	}

	return limits, nil
}

func (s *Scheduler) MarkAll(status TaskInstanceStatus) {
	for _, instance := range s.taskInstances {
		instance.MarkAs(status)
	}
}

func (s *Scheduler) MarkAsset(task *pipeline.Asset, status TaskInstanceStatus, downstream bool) bool {
	instancesByType := s.taskNameMap[task.Name]
	if len(instancesByType) == 0 {
		return false
	}
	visited := make(map[TaskInstance]struct{})
	for _, instance := range instancesByType {
		for _, i := range instance {
			s.markTaskInstance(i, status, downstream, visited)
		}
	}
	return true
}

func (s *Scheduler) MarkPendingInstancesByType(instanceType TaskInstanceType, status TaskInstanceStatus) {
	for _, instance := range s.taskInstances {
		if instance.GetStatus() != Pending {
			continue
		}

		if instance.GetType() != instanceType {
			continue
		}

		s.MarkTaskInstance(instance, status, false)
	}
}

func (s *Scheduler) MarkCheckInstancesByID(checkID string, asset *pipeline.Asset, status TaskInstanceStatus) error {
	for _, instance := range s.taskInstances {
		columnCheck, ok := instance.(*ColumnCheckInstance)
		if ok {
			if columnCheck.Check.ID == checkID && (asset == nil || columnCheck.Asset.ID == asset.ID) {
				s.MarkTaskInstance(instance, status, false)
				return nil
			}
		}
		customCheck, ok := instance.(*CustomCheckInstance)

		if ok {
			if customCheck.Check.ID == checkID && (asset == nil || customCheck.Asset.ID == asset.ID) {
				s.MarkTaskInstance(instance, status, false)
				return nil
			}
		}
	}
	return errors.New("cannot find check with the given ID")
}

func (s *Scheduler) MarkByTag(tag string, status TaskInstanceStatus, downstream bool) {
	visited := make(map[TaskInstance]struct{})
	for _, instance := range s.taskInstances {
		asset := instance.GetAsset()
		if len(asset.Tags) == 0 {
			continue
		}

		if !slices.Contains(asset.Tags, tag) {
			continue
		}

		s.markTaskInstance(instance, status, downstream, visited)
	}
}

func (s *Scheduler) MarkTaskInstance(instance TaskInstance, status TaskInstanceStatus, downstream bool) {
	s.markTaskInstance(instance, status, downstream, make(map[TaskInstance]struct{}))
}

func (s *Scheduler) markTaskInstance(instance TaskInstance, status TaskInstanceStatus, downstream bool, visited map[TaskInstance]struct{}) {
	if _, seen := visited[instance]; seen {
		return
	}
	visited[instance] = struct{}{}

	oldStatus := instance.GetStatus()
	instance.MarkAs(status)
	if s.onStatusChange != nil && oldStatus != status {
		s.onStatusChange(StatusChangeEvent{Instance: instance, OldStatus: oldStatus, NewStatus: status})
	}
	if !downstream {
		return
	}

	downstreams := instance.GetDownstream()
	if len(downstreams) == 0 {
		return
	}

	for _, d := range downstreams {
		s.markTaskInstance(d, status, downstream, visited)
	}
}

func (s *Scheduler) MarkTaskInstanceIfNotSkipped(instance TaskInstance, status TaskInstanceStatus, markDownstream bool) {
	s.markTaskInstanceIfNotSkipped(instance, status, markDownstream, make(map[TaskInstance]struct{}))
}

func (s *Scheduler) markTaskInstanceIfNotSkipped(instance TaskInstance, status TaskInstanceStatus, markDownstream bool, visited map[TaskInstance]struct{}) {
	if _, seen := visited[instance]; seen {
		return
	}
	visited[instance] = struct{}{}

	if instance.GetStatus() == Skipped {
		return
	}
	oldStatus := instance.GetStatus()
	instance.MarkAs(status)
	if s.onStatusChange != nil && oldStatus != status {
		s.onStatusChange(StatusChangeEvent{Instance: instance, OldStatus: oldStatus, NewStatus: status})
	}
	if !markDownstream {
		return
	}

	downstreams := instance.GetDownstream()
	if len(downstreams) == 0 {
		return
	}

	for _, d := range downstreams {
		s.markTaskInstanceIfNotSkipped(d, status, markDownstream, visited)
	}
}

func (s *Scheduler) markTaskInstanceFailedWithDownstream(instance TaskInstance) {
	s.MarkTaskInstanceIfNotSkipped(instance, UpstreamFailed, true)
	s.MarkTaskInstanceIfNotSkipped(instance, Failed, false)
}

func (s *Scheduler) GetTaskInstancesByStatus(status TaskInstanceStatus) []TaskInstance {
	instances := make([]TaskInstance, 0)
	for _, i := range s.taskInstances {
		if i.GetStatus() != status {
			continue
		}

		instances = append(instances, i)
	}

	return instances
}

func (s *Scheduler) WillRunTaskOfType(taskType pipeline.AssetType) bool {
	instances := s.GetTaskInstancesByStatus(Pending)
	for _, instance := range instances {
		asset := instance.GetAsset()
		assetType := asset.Type
		if assetType == taskType {
			return true
		}
		// Ingestr and inference assets run their checks on the destination platform.
		if assetType == pipeline.AssetTypeIngestr || assetType == pipeline.AssetTypeInference {
			if checkType, err := helpers.GetIngestrCheckType(asset); err == nil && checkType == taskType {
				return true
			}
		}
	}

	return false
}

func (s *Scheduler) FindMajorityOfTypes(defaultIfNone pipeline.AssetType) pipeline.AssetType {
	return s.pipeline.GetMajorityAssetTypesFromSQLAssets(defaultIfNone)
}

func NewScheduler(logger logger.Logger, p *pipeline.Pipeline, runID string) *Scheduler {
	instances := make([]TaskInstance, 0)
	for _, task := range p.Assets {
		parentID := uuid.New().String()
		instance := &AssetInstance{
			ID:         parentID,
			HumanID:    task.Name,
			Pipeline:   p,
			Asset:      task,
			status:     Pending,
			upstream:   make([]TaskInstance, 0),
			downstream: make([]TaskInstance, 0),
		}
		instances = append(instances, instance)

		for _, col := range task.Columns {
			for _, t := range col.Checks {
				testInstance := &ColumnCheckInstance{
					AssetInstance: &AssetInstance{
						ID:         uuid.New().String(),
						HumanID:    fmt.Sprintf("%s:%s:%s", task.Name, col.Name, t.Name),
						Pipeline:   p,
						Asset:      task,
						status:     Pending,
						upstream:   make([]TaskInstance, 0),
						downstream: make([]TaskInstance, 0),
					},
					parentID: parentID,
					Column:   &col,
					Check:    &t,
				}
				instances = append(instances, testInstance)
			}
		}

		for _, c := range task.CustomChecks {
			humanIDName := strings.ReplaceAll(strings.ToLower(c.Name), " ", "_")
			testInstance := &CustomCheckInstance{
				AssetInstance: &AssetInstance{
					ID:         uuid.New().String(),
					HumanID:    fmt.Sprintf("%s:custom-check:%s", task.Name, humanIDName),
					Pipeline:   p,
					Asset:      task,
					status:     Pending,
					upstream:   make([]TaskInstance, 0),
					downstream: make([]TaskInstance, 0),
				},
				Check: &c,
			}
			instances = append(instances, testInstance)
		}

		if p.MetadataPush.HasAnyEnabled() {
			instances = append(instances, &MetadataPushInstance{
				AssetInstance: &AssetInstance{
					ID:         uuid.New().String(),
					HumanID:    task.Name + ":metadata-push",
					Pipeline:   p,
					Asset:      task,
					status:     Pending,
					upstream:   make([]TaskInstance, 0),
					downstream: make([]TaskInstance, 0),
				},
			})
		}
	}

	// Size WorkQueue to fit every task instance so Tick can never block under
	// taskScheduleLock — a bounded send there deadlocks the scheduler loop.
	s := &Scheduler{
		logger:           logger,
		pipeline:         p,
		taskInstances:    instances,
		taskScheduleLock: sync.Mutex{},
		WorkQueue:        make(chan TaskInstance, len(instances)+1),
		Results:          make(chan *TaskExecutionResult),
		runID:            runID,
	}
	s.initialize()

	return s
}

func (s *Scheduler) initialize() {
	s.constructTaskNameMap()
	s.constructInstanceRelationships()
}

// useful for debugging sessions.
// func (s *Scheduler) printTaskInstances() {
// 	fmt.Println("\n\nTask Instances")
// 	for _, types := range s.taskNameMap {
// 		for _, instances := range types {
// 			if len(instances) == 0 {
// 				continue
// 			}
// 			for _, instance := range instances {
// 				upstream := instance.GetUpstream()
// 				upstreamNames := make([]string, 0)
// 				for _, u := range upstream {
// 					upstreamNames = append(upstreamNames, u.GetHumanID())
// 				}
//
// 				downstreamNames := make([]string, 0)
// 				downstream := instance.GetDownstream()
// 				for _, d := range downstream {
// 					downstreamNames = append(downstreamNames, d.GetHumanID())
// 				}
//
// 				fmt.Println(instance.GetAsset().Name, instance.GetType(), upstreamNames, downstreamNames, instance.GetStatus())
// 			}
//
// 		}
// 	}
//
// 	fmt.Println("=================")
// }

func (s *Scheduler) constructTaskNameMap() {
	s.taskNameMap = make(map[string]InstancesByType)
	for _, ti := range s.taskInstances {
		assetName := ti.GetAsset().Name
		if _, ok := s.taskNameMap[assetName]; !ok {
			s.taskNameMap[assetName] = InstancesByType{}
		}

		s.taskNameMap[assetName][ti.GetType()] = append(s.taskNameMap[assetName][ti.GetType()], ti)
	}
}

func (s *Scheduler) constructInstanceRelationships() {
	for _, ti := range s.taskInstances {
		if ti.GetType() != TaskInstanceTypeMain {
			continue
		}

		assetName := ti.GetAsset().Name

		// add the upstream-downstream relationships for the main task to its quality checks
		s.taskNameMap[assetName].AddUpstreamByType(TaskInstanceTypeColumnCheck, ti)
		s.taskNameMap[assetName].AddUpstreamByType(TaskInstanceTypeCustomCheck, ti)
		s.taskNameMap[assetName].AddUpstreamByType(TaskInstanceTypeMetadataPush, ti)

		for _, dep := range ti.GetAsset().Upstreams {
			if dep.Mode == pipeline.UpstreamModeSymbolic {
				continue
			}

			if dep.Type != "asset" {
				continue
			}

			upstreamInstances, ok := s.taskNameMap[dep.Value]
			if !ok {
				continue
			}

			for _, instances := range upstreamInstances {
				for _, upstream := range instances {
					if !upstream.Blocking() {
						continue
					}

					ti.AddUpstream(upstream)
					upstream.AddDownstream(ti)
				}
			}
		}
	}
}

// CheckPendingCycles checks the execution graph after filtering. Even when
// lint is disabled, a cycle would leave pending tasks waiting indefinitely.
func (s *Scheduler) CheckPendingCycles() error {
	// An entry is true while visiting a task and false once it is complete.
	visiting := make(map[TaskInstance]bool, len(s.taskInstances))
	var visit func(TaskInstance) error
	visit = func(task TaskInstance) error {
		if task.GetStatus() != Pending {
			return nil
		}
		if active, seen := visiting[task]; seen {
			if active {
				return fmt.Errorf("dependency cycle involving %q", task.GetHumanID())
			}
			return nil
		}
		visiting[task] = true
		for _, dep := range task.GetUpstream() {
			if err := visit(dep); err != nil {
				return err
			}
		}
		visiting[task] = false
		return nil
	}
	for _, task := range s.taskInstances {
		if err := visit(task); err != nil {
			return err
		}
	}
	return nil
}

func (s *Scheduler) Run(ctx context.Context) []*TaskExecutionResult {
	results := make([]*TaskExecutionResult, 0)
	if len(s.GetTaskInstancesByStatus(Pending)) == 0 {
		s.logger.Debug("no tasks to run, finishing the scheduler loop")
		return nil
	}

	go s.Kickstart()

	s.logger.Debug("started the scheduler loop")
	for {
		select {
		case <-ctx.Done():
			s.logger.Debug("scheduler context cancelled, stopping and draining in-flight results")
			s.stopAndCloseWorkQueue()
			results = append(results, s.drainInFlightResults(drainTimeoutOnCancel)...)
			return results
		case result := <-s.Results:
			s.logger.Debug("received task result: ", result.Instance.GetAsset().Name)
			results = append(results, result)
			finished := s.Tick(result)
			if finished {
				s.logger.Debug("pipeline has completed, finishing the scheduler loop")
				return results
			}
		}
	}
}

// drainTimeoutOnCancel bounds how long Run will wait for in-flight worker
// results after the run is cancelled, so a non-cancellable task can't block
// the summary indefinitely.
const drainTimeoutOnCancel = 30 * time.Second

// sinkTimeoutOnCancel bounds the background sink that absorbs late results
// from straggler workers after Run has already returned. Without this bound,
// a worker that never sends would leave the sink goroutine blocked forever
// on the unbuffered Results channel.
const sinkTimeoutOnCancel = 5 * time.Minute

// stopAndCloseWorkQueue marks the scheduler stopped and closes WorkQueue,
// holding the lock so a concurrent Tick (e.g. from Kickstart) cannot push
// to the channel after it has been closed.
func (s *Scheduler) stopAndCloseWorkQueue() {
	s.taskScheduleLock.Lock()
	defer s.taskScheduleLock.Unlock()
	if s.stopped {
		return
	}
	s.stopped = true
	close(s.WorkQueue)
}

// drainInFlightResults collects results from workers that were already
// executing a task when the context was cancelled, so the final summary
// reflects them. It returns once every task has left the Queued state or
// the timeout elapses; any later sends are absorbed by a background sink
// so workers can exit cleanly when WorkQueue closes.
func (s *Scheduler) drainInFlightResults(timeout time.Duration) []*TaskExecutionResult {
	drained := make([]*TaskExecutionResult, 0)
	deadline := time.After(timeout)
	for {
		if s.InstanceCountByStatus(Queued) == 0 {
			return drained
		}
		select {
		case res := <-s.Results:
			drained = append(drained, res)
			s.recordError(res)
			// Record the task's final state but do not propagate failures
			// to downstream — the run is aborting, downstream should remain
			// in their pre-abort state (typically Pending/Queued) so the
			// summary can report them as not-completed.
			if res.Instance.GetStatus() != Skipped {
				if res.Error != nil {
					s.MarkTaskInstance(res.Instance, Failed, false)
				} else {
					s.MarkTaskInstance(res.Instance, Succeeded, false)
				}
			}
		case <-deadline:
			// Absorb any further sends so stuck workers can return once
			// they observe the closed WorkQueue, avoiding a permanent
			// blocked send on the unbuffered Results channel. Bound the
			// sink: expect at most one send per still-Queued instance, and
			// give up after sinkTimeoutOnCancel so a worker that never
			// returns can't keep this goroutine alive forever.
			remaining := s.InstanceCountByStatus(Queued)
			if remaining > 0 {
				go func() {
					sinkDeadline := time.After(sinkTimeoutOnCancel)
					for range remaining {
						select {
						case <-s.Results:
						case <-sinkDeadline:
							return
						}
					}
				}()
			}
			return drained
		}
	}
}

// Tick marks an iteration of the scheduler loop. It is called when a result is received.
// The results are mainly fed from a channel, but Tick allows implementing additional methods of passing
// Asset results and simulating scheduler loops, e.g. time travel. It is also useful for testing purposes.
func (s *Scheduler) Tick(result *TaskExecutionResult) bool {
	s.taskScheduleLock.Lock()
	defer s.taskScheduleLock.Unlock()
	s.recordError(result)
	if result.Instance.GetStatus() != Skipped {
		s.MarkTaskInstance(result.Instance, Succeeded, false)
	}
	if result.Error != nil {
		s.markTaskInstanceFailedWithDownstream(result.Instance)
	}

	// Run has already closed WorkQueue (cancellation); don't schedule more.
	if s.stopped {
		return false
	}

	if s.hasPipelineFinished() {
		s.stopped = true
		close(s.WorkQueue)
		return true
	}

	tasks := s.getScheduleableTasks()
	if len(tasks) == 0 {
		return false
	}

	for _, task := range tasks {
		oldStatus := task.GetStatus()
		task.MarkAs(Queued)
		if s.onStatusChange != nil && oldStatus != Queued {
			s.onStatusChange(StatusChangeEvent{Instance: task, OldStatus: oldStatus, NewStatus: Queued})
		}
		s.WorkQueue <- task
	}

	return false
}

// Kickstart initiates the scheduler process by sending a "start" task for the processing.
func (s *Scheduler) Kickstart() {
	s.Tick(&TaskExecutionResult{
		Instance: &AssetInstance{
			Asset: &pipeline.Asset{
				Name: "start",
			},
			status: Succeeded,
		},
	})
}

func (s *Scheduler) getScheduleableTasks() []TaskInstance {
	tasks := make([]TaskInstance, 0)
	connectionUsage := s.currentConnectionUsage()
	for _, task := range s.taskInstances {
		if task.GetStatus() != Pending {
			continue
		}

		if !s.allDependenciesSucceededForTask(task) {
			continue
		}

		if !s.canAcquireConnectionSlots(task, connectionUsage) {
			continue
		}

		tasks = append(tasks, task)
		s.reserveConnectionSlots(task, connectionUsage)
	}

	return tasks
}

func (s *Scheduler) currentConnectionUsage() map[string]int {
	usage := make(map[string]int)
	if len(s.connectionLimits) == 0 {
		return usage
	}

	for _, task := range s.taskInstances {
		status := task.GetStatus()
		if status != Queued && status != Running {
			continue
		}
		s.reserveConnectionSlots(task, usage)
	}

	return usage
}

func (s *Scheduler) canAcquireConnectionSlots(task TaskInstance, usage map[string]int) bool {
	for _, connName := range s.limitedConnectionNamesForTask(task) {
		limit := s.connectionLimits[connName]
		if usage[connName] >= limit {
			return false
		}
	}

	return true
}

func (s *Scheduler) reserveConnectionSlots(task TaskInstance, usage map[string]int) {
	for _, connName := range s.limitedConnectionNamesForTask(task) {
		usage[connName]++
	}
}

func (s *Scheduler) limitedConnectionNamesForTask(task TaskInstance) []string {
	if len(s.connectionLimits) == 0 {
		return nil
	}

	names := s.taskConnectionNames[task]
	if len(names) == 0 {
		return nil
	}

	limited := make([]string, 0, len(names))
	for _, name := range names {
		if _, ok := s.connectionLimits[name]; ok {
			limited = append(limited, name)
		}
	}

	return limited
}

func (s *Scheduler) resolveConnectionNamesForTask(task TaskInstance) ([]string, error) {
	return ResolveConnectionNamesForTask(task.GetPipeline(), task)
}

func ResolveConnectionNamesForTask(p *pipeline.Pipeline, task TaskInstance) ([]string, error) {
	if task.GetType() == TaskInstanceTypeMain {
		return p.GetAllConnectionNamesForAsset(task.GetAsset())
	}

	connName, err := p.GetConnectionNameForAsset(task.GetAsset())
	if err != nil {
		if task.GetType() == TaskInstanceTypeMetadataPush {
			return nil, nil
		}
		return nil, err
	}

	return []string{connName}, nil
}

func (s *Scheduler) resolveConnectionNamesForActiveTasks() (map[TaskInstance][]string, error) {
	taskConnectionNames := make(map[TaskInstance][]string, len(s.taskInstances))
	for _, instance := range s.taskInstances {
		if !connectionSlotStatus(instance.GetStatus()) {
			continue
		}

		names, err := s.resolveConnectionNamesForTask(instance)
		if err != nil {
			return nil, fmt.Errorf("could not resolve connection names for task %q: %w", instance.GetHumanID(), err)
		}
		taskConnectionNames[instance] = uniqueNonEmptyStrings(names)
	}

	return taskConnectionNames, nil
}

func connectionSlotStatus(status TaskInstanceStatus) bool {
	return status == Pending || status == Queued || status == Running
}

func uniqueNonEmptyStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func (s *Scheduler) allDependenciesSucceededForTask(t TaskInstance) bool {
	if len(t.GetUpstream()) == 0 {
		return true
	}

	for _, upstream := range t.GetUpstream() {
		status := upstream.GetStatus()
		if status == Pending || status == Queued || status == Running {
			return false
		}
	}

	return true
}

func (s *Scheduler) hasPipelineFinished() bool {
	for _, task := range s.taskInstances {
		if !task.Completed() {
			return false
		}
	}

	return true
}

func (s *Scheduler) SavePipelineState(fs afero.Fs, cmd []string, param *RunConfig, backfillID string, backfillTotal int, runID, statePath string) error {
	dict := make(map[string][]TaskInstanceStatus)
	tasks := make(map[string][]*PipelineTaskState)
	summary := make(map[string]map[string]int)
	for _, task := range s.taskInstances {
		dict[task.GetAsset().Name] = append(dict[task.GetAsset().Name], task.GetStatus())

		taskState := s.taskState(task)
		tasks[task.GetAsset().Name] = append(tasks[task.GetAsset().Name], taskState)
		if summary[taskState.Type] == nil {
			summary[taskState.Type] = make(map[string]int)
		}
		summary[taskState.Type][taskState.Status]++
	}

	state := make([]*PipelineAssetState, 0, len(dict))
	for key, status := range dict {
		result := GetStatusForTask(status)
		state = append(state, &PipelineAssetState{
			Name:             key,
			Status:           result.String(),
			Tasks:            tasks[key],
			SucceededEarlier: result == Skipped && s.succeededEarlier[key],
		})
	}

	pipelineState := &PipelineState{
		Cmdline:    cmd,
		Parameters: *param,
		Metadata: Metadata{
			Version: version.Version,
			OS:      runtime.GOOS,
		},
		Summary:           summary,
		State:             state,
		Version:           "1.0.0",
		TimeStamp:         time.Now(),
		RunID:             runID,
		CompatibilityHash: s.pipeline.GetCompatibilityHash(),
		BackfillID:        backfillID,
		BackfillTotal:     backfillTotal,
	}
	file := filepath.Join(statePath, runID+".json")
	if err := helpers.WriteJSONToFile(fs, pipelineState, file); err != nil {
		s.logger.Error("failed to write pipeline state to file", zap.Error(err))
		return err
	}
	return nil
}

func (s *Scheduler) taskState(task TaskInstance) *PipelineTaskState {
	taskState := &PipelineTaskState{Type: task.GetType().String(), Status: task.GetStatus().String()}
	switch t := task.(type) {
	case *ColumnCheckInstance:
		taskState.Name = t.Column.Name + "." + t.Check.Name
	case *CustomCheckInstance:
		taskState.Name = t.Check.Name
	}
	if err := s.taskErrors[task]; err != nil {
		taskState.Error = err.Error()
		if s.MaskError != nil {
			taskState.Error = s.MaskError(taskState.Error)
		}
	}
	return taskState
}

func (s *Scheduler) RestoreState(state *PipelineState) error {
	if s.pipeline.GetCompatibilityHash() != state.CompatibilityHash {
		return errors.New("the pipeline has changed since the last run; please rerun the pipeline")
	}
	stateMap := make(map[string]string)
	s.succeededEarlier = make(map[string]bool)
	for _, state := range state.State {
		stateMap[state.Name] = state.Status
		if state.Status == Succeeded.String() || state.SucceededEarlier {
			s.succeededEarlier[state.Name] = true
		}
	}

	for _, task := range s.taskInstances {
		taskName := task.GetAsset().Name
		if status, exists := stateMap[taskName]; exists {
			switch status {
			case Failed.String(), UpstreamFailed.String(), Running.String(), Queued.String():
				task.MarkAs(Pending)
			case Skipped.String(), Succeeded.String():
				task.MarkAs(Skipped)
			default:
				return fmt.Errorf("unknown status: %s. Please report this issue at https://github.com/bruin-data/bruin/issues/new", status)
			}
		}
	}

	return nil
}

func GetStatusForTask(tasks []TaskInstanceStatus) TaskInstanceStatus {
	dict := make(map[TaskInstanceStatus]bool)
	for _, status := range tasks {
		if _, ok := dict[status]; !ok {
			dict[status] = true
			continue
		}
	}
	if dict[Failed] || dict[UpstreamFailed] {
		return Failed
	}

	if dict[Skipped] && len(dict) == 1 {
		return Skipped
	}

	if dict[Succeeded] && !dict[Running] {
		return Succeeded
	}

	return Pending
}

func ReadState(fs afero.Fs, statePath string) (*PipelineState, error) {
	latestRunID, err := helpers.GetLatestFileInDir(fs, statePath)
	if err != nil {
		return nil, err
	}
	pipelineState := &PipelineState{}
	if err := helpers.ReadJSONToFile(fs, latestRunID, pipelineState); err != nil {
		return nil, err
	}

	return pipelineState, nil
}
