package workflow

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base32"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/deepnoodle-ai/workflow/script"
)

// NewExecutionID returns a new opaque ID suitable for identifying an
// execution. Format: "exec_" followed by 16 bytes of base32-encoded
// entropy (26 chars, lowercased, no padding).
func NewExecutionID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Errorf("workflow: reading entropy for execution ID: %w", err))
	}
	enc := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b[:])
	return "exec_" + strings.ToLower(enc)
}

// ExecutionStatus represents the execution status
type ExecutionStatus string

const (
	ExecutionStatusPending ExecutionStatus = "pending"
	ExecutionStatusRunning ExecutionStatus = "running"
	// ExecutionStatusWaiting is for branches that arrived at a join and wait
	// for the others. They have no goroutine; the join either continues them
	// or ends them. Waiting is not a terminal state.
	ExecutionStatusWaiting ExecutionStatus = "waiting"
	// ExecutionStatusSuspended is for branches hard-suspended on a durable
	// wait (signal-wait, durable sleep). Their goroutine has exited and
	// they only live in the checkpoint. The execution cannot make
	// progress without external input (signal, wall-clock). When all
	// active branches are suspended, the execution loop exits and the
	// execution's final status is Suspended.
	ExecutionStatusSuspended ExecutionStatus = "suspended"
	// ExecutionStatusPaused is for branches parked by an explicit pause —
	// either an external PauseBranch call or a declarative Pause step.
	// Unlike Suspended, a paused branch has no declared resumption
	// condition; an external actor must clear the flag via UnpauseBranch
	// before the branch can continue. Paused is reported independently
	// from Suspended in SuspensionInfo so operators can distinguish the
	// two when deciding what action to take.
	ExecutionStatusPaused    ExecutionStatus = "paused"
	ExecutionStatusCompleted ExecutionStatus = "completed"
	ExecutionStatusFailed    ExecutionStatus = "failed"
)

// ExecutionOption is a functional option for NewExecution.
type ExecutionOption func(*executionConfig)

// executionConfig collects all optional parameters. It is an internal
// implementation detail; consumers compose it through With* options.
type executionConfig struct {
	inputs             map[string]any
	activityLogger     ActivityLogger
	checkpointer       Checkpointer
	logger             *slog.Logger
	executionID        string
	scriptCompiler     script.Compiler
	executionCallbacks ExecutionCallbacks
	stepProgressStore  StepProgressStore
	signalStore        SignalStore
}

// WithInputs sets the workflow input values for this execution. Values
// not present here fall back to the Input.Default declared on the
// workflow. Extra keys not declared on the workflow are rejected.
func WithInputs(m map[string]any) ExecutionOption {
	return func(c *executionConfig) { c.inputs = m }
}

// WithCheckpointer configures where checkpoint snapshots are saved.
// Defaults to a null checkpointer that discards everything.
func WithCheckpointer(cp Checkpointer) ExecutionOption {
	return func(c *executionConfig) { c.checkpointer = cp }
}

// WithSignalStore configures the signal delivery rendezvous used by
// workflow.Wait and declarative WaitSignal steps. Required for any
// workflow that uses signals.
func WithSignalStore(ss SignalStore) ExecutionOption {
	return func(c *executionConfig) { c.signalStore = ss }
}

// WithLogger sets the structured logger. Defaults to a discard logger.
func WithLogger(l *slog.Logger) ExecutionOption {
	return func(c *executionConfig) { c.logger = l }
}

// WithExecutionID sets a fixed execution ID. When omitted, a new ID is
// generated via NewExecutionID. Use this when your orchestration layer
// (queue, DB) needs to know the ID before NewExecution is called.
func WithExecutionID(id string) ExecutionOption {
	return func(c *executionConfig) { c.executionID = id }
}

// WithExecutionCallbacks installs lifecycle callbacks. Defaults to no-op.
func WithExecutionCallbacks(cb ExecutionCallbacks) ExecutionOption {
	return func(c *executionConfig) { c.executionCallbacks = cb }
}

// WithStepProgressStore configures a store that receives progress
// updates as steps transition between states. Calls are async and
// store latency does not affect execution speed.
func WithStepProgressStore(s StepProgressStore) ExecutionOption {
	return func(c *executionConfig) { c.stepProgressStore = s }
}

// WithActivityLogger configures where per-activity invocation logs
// are written. Defaults to a null logger.
func WithActivityLogger(al ActivityLogger) ExecutionOption {
	return func(c *executionConfig) { c.activityLogger = al }
}

// WithScriptCompiler overrides the default script compiler used to
// evaluate parameter templates and edge conditions. Defaults to the
// built-in expr compiler.
func WithScriptCompiler(sc script.Compiler) ExecutionOption {
	return func(c *executionConfig) { c.scriptCompiler = sc }
}

// ExecuteOption configures a single call to Execution.Execute.
type ExecuteOption func(*executeConfig)

type executeConfig struct {
	priorExecutionID string
}

// ResumeFrom tells Execute to load the checkpoint for priorID and
// resume. If no checkpoint is found, Execute proceeds with a fresh
// run — the semantics of the deleted RunOrResume.
func ResumeFrom(priorID string) ExecuteOption {
	return func(c *executeConfig) { c.priorExecutionID = priorID }
}

// Execution represents a simplified workflow execution with checkpointing
type Execution struct {
	workflow *Workflow

	// Unified state management - replaces scattered fields
	state *executionState

	// Runtime branch tracking (not checkpointed). activeBranches is
	// written by the orchestrator goroutine (runBranches,
	// processBranchSnapshot, loadCheckpoint) and read by external
	// callers of PauseBranch/UnpauseBranch. All reads and writes go
	// through the activeBranchesMu-protected helpers defined below so
	// concurrent external pause calls cannot race with orchestrator
	// mutations.
	activeBranchesMu sync.Mutex
	activeBranches   map[string]*branch
	branchSnapshots  chan branchSnapshot

	// Branch options template (reused for all branches)
	branchOptions branchOptions

	// Infrastructure dependencies
	activityLogger     ActivityLogger
	compiler           script.Compiler
	checkpointer       Checkpointer
	activities         map[string]Activity
	executionCallbacks ExecutionCallbacks
	signalStore        SignalStore
	adapter            *executionAdapter

	logger *slog.Logger

	// Step progress tracking
	stepProgressTracker *stepProgressTracker

	// Single mutex for orchestration data
	mutex             sync.RWMutex
	doneWg            sync.WaitGroup
	started           bool
	ran               bool // true once run() begins; distinguishes start() reuse from run() failure
	checkpointCounter int
	// checkpointMu serialises saveCheckpoint calls so concurrent
	// writers (activity goroutines under executeActivity + the
	// orchestrator goroutine under processBranchSnapshot) cannot race
	// on checkpointCounter or the underlying Checkpointer. Distinct
	// from mutex to avoid interacting with the existing RWMutex
	// protocol around activeBranches and started/ran.
	checkpointMu sync.Mutex
}

// NewExecution creates a new execution for the given workflow and
// activity registry. Every configurable knob is a functional option.
func NewExecution(wf *Workflow, reg *ActivityRegistry, opts ...ExecutionOption) (*Execution, error) {
	if wf == nil {
		return nil, fmt.Errorf("workflow: workflow is required")
	}
	if reg == nil {
		return nil, fmt.Errorf("workflow: activity registry is required")
	}

	cfg := &executionConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	if cfg.scriptCompiler == nil {
		cfg.scriptCompiler = DefaultScriptCompiler()
	}
	if cfg.logger == nil {
		cfg.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.activityLogger == nil {
		cfg.activityLogger = NewNullActivityLogger()
	}
	if cfg.checkpointer == nil {
		cfg.checkpointer = NewNullCheckpointer()
	}
	if cfg.executionID == "" {
		cfg.executionID = NewExecutionID()
	}
	if cfg.executionCallbacks == nil {
		cfg.executionCallbacks = &BaseExecutionCallbacks{}
	}

	// Binding-level validation: activity references, templates,
	// expressions, and store-path shape. Runs after defaults are
	// applied so the compiler and logger are always present.
	if err := wf.validateBinding(reg, cfg.scriptCompiler, cfg.signalStore != nil, cfg.logger); err != nil {
		return nil, err
	}

	// Determine input values from inputs map or defaults.
	inputs := make(map[string]any, len(cfg.inputs))
	for _, input := range wf.Inputs() {
		if v, ok := cfg.inputs[input.Name]; ok {
			inputs[input.Name] = v
		} else {
			if input.Default == nil {
				return nil, fmt.Errorf("input %q is required", input.Name)
			}
			inputs[input.Name] = input.Default
		}
	}
	for k := range cfg.inputs {
		if _, ok := inputs[k]; !ok {
			return nil, fmt.Errorf("unknown input %q", k)
		}
	}

	activities := reg.asMap()
	state := newExecutionState(cfg.executionID, wf.Name(), inputs)
	for _, step := range wf.Steps() {
		if step.Join == nil {
			continue
		}
		for _, id := range step.Join.Branches {
			if state.originNames == nil {
				state.originNames = map[string]bool{}
			}
			state.originNames[id] = true
		}
		for key := range step.Join.BranchMappings {
			if state.originNames == nil {
				state.originNames = map[string]bool{}
			}
			state.originNames[strings.SplitN(key, ".", 2)[0]] = true
		}
	}

	execution := &Execution{
		workflow:           wf,
		state:              state,
		activityLogger:     cfg.activityLogger,
		checkpointer:       cfg.checkpointer,
		activeBranches:     map[string]*branch{},
		branchSnapshots:    make(chan branchSnapshot, 100),
		activities:         activities,
		logger:             cfg.logger.With("execution_id", cfg.executionID),
		compiler:           cfg.scriptCompiler,
		executionCallbacks: cfg.executionCallbacks,
		signalStore:        cfg.signalStore,
	}
	execution.adapter = &executionAdapter{execution: execution}

	// Wire step progress tracker if a store is configured.
	if cfg.stepProgressStore != nil {
		tracker := newStepProgressTracker(cfg.executionID, cfg.stepProgressStore, execution.logger)
		execution.stepProgressTracker = tracker
		chain := NewCallbackChain(execution.executionCallbacks, tracker)
		execution.executionCallbacks = chain
	}

	// Set up branch options template. ExecutionID is populated per-call in
	// createBranch* from e.state.ID() so that a resumed execution whose ID
	// was restored from a checkpoint sees the right value.
	execution.branchOptions = branchOptions{
		Workflow:         wf,
		ActivityRegistry: activities,
		Logger:           cfg.logger,
		Inputs:           copyMap(inputs),
		Variables:        copyMap(wf.InitialState()),
		activityExecutor: execution.adapter,
		UpdatesChannel:   execution.branchSnapshots,
		ScriptCompiler:   cfg.scriptCompiler,
		SignalStore:      cfg.signalStore,
		// Hand the (chain-wrapped) execution callbacks to every branch
		// so branch-level failures that never reach the activity adapter
		// — e.g. a parameter-template evaluation error in
		// executeStepOnce — can still synthesise an
		// AfterActivityExecution(error) event and keep the
		// step-progress tracker honest.
		ExecutionCallbacks: execution.executionCallbacks,
	}

	return execution, nil
}

// --- activeBranches helpers (mutex-protected) ---

// addActiveBranch registers a running branch under activeBranchesMu.
func (e *Execution) addActiveBranch(branchID string, p *branch) {
	e.activeBranchesMu.Lock()
	defer e.activeBranchesMu.Unlock()
	e.activeBranches[branchID] = p
}

// removeActiveBranch removes a branch under activeBranchesMu.
func (e *Execution) removeActiveBranch(branchID string) {
	e.activeBranchesMu.Lock()
	defer e.activeBranchesMu.Unlock()
	delete(e.activeBranches, branchID)
}

// getActiveBranch looks up a running branch by ID under activeBranchesMu.
func (e *Execution) getActiveBranch(branchID string) (*branch, bool) {
	e.activeBranchesMu.Lock()
	defer e.activeBranchesMu.Unlock()
	p, ok := e.activeBranches[branchID]
	return p, ok
}

// activeBranchCount returns the number of running branches under
// activeBranchesMu. Used by the orchestrator loop condition and by
// callbacks that report branch counts.
func (e *Execution) activeBranchCount() int {
	e.activeBranchesMu.Lock()
	defer e.activeBranchesMu.Unlock()
	return len(e.activeBranches)
}

// activeBranchesSnapshot returns a slice of the current active branches
// suitable for iteration without holding activeBranchesMu. Used by the
// resume branch to hand off branches to runBranches.
func (e *Execution) activeBranchesSnapshot() []*branch {
	e.activeBranchesMu.Lock()
	defer e.activeBranchesMu.Unlock()
	out := make([]*branch, 0, len(e.activeBranches))
	for _, p := range e.activeBranches {
		out = append(out, p)
	}
	return out
}

// resetActiveBranches reinitialises the active branches map under
// activeBranchesMu. Used by loadCheckpoint.
func (e *Execution) resetActiveBranches() {
	e.activeBranchesMu.Lock()
	defer e.activeBranchesMu.Unlock()
	e.activeBranches = make(map[string]*branch)
}

// ID returns the execution ID
func (e *Execution) ID() string {
	return e.state.ID()
}

// Status returns the current execution status
func (e *Execution) Status() ExecutionStatus {
	return e.state.GetStatus()
}

// GetOutputs returns the current execution outputs
func (e *Execution) GetOutputs() map[string]any {
	return e.state.GetOutputs()
}

// saveCheckpoint saves the current execution state. Safe to call
// concurrently from the orchestrator goroutine and from activity
// goroutines; calls are serialised via checkpointMu so writers cannot
// race on the counter or the backing Checkpointer.
func (e *Execution) saveCheckpoint(ctx context.Context) error {
	e.checkpointMu.Lock()
	defer e.checkpointMu.Unlock()
	e.checkpointCounter++
	checkpoint := e.state.ToCheckpoint()
	checkpoint.ID = fmt.Sprintf("%d", e.checkpointCounter)
	checkpoint.SchemaVersion = CheckpointSchemaVersion
	return e.checkpointer.SaveCheckpoint(ctx, checkpoint)
}

// loadCheckpoint loads execution state from the latest checkpoint.
//
// The checkpoint's execution ID is preserved as the execution's identity.
// Callers that need to resume into a specific ID should pass it via
// ExecutionOptions.ExecutionID when constructing the execution; that ID must
// match the checkpoint's ID. Rotating the ID on resume would silently break
// SignalStore lookups keyed on (executionID, topic).
func (e *Execution) loadCheckpoint(ctx context.Context, priorExecutionID string) error {
	// Load state from checkpoint
	checkpoint, err := e.checkpointer.LoadCheckpoint(ctx, priorExecutionID)
	if err != nil {
		return fmt.Errorf("loading checkpoint: %w", err)
	}
	if checkpoint == nil {
		return fmt.Errorf("%w: execution %q", ErrNoCheckpoint, priorExecutionID)
	}
	if checkpoint.SchemaVersion < 1 || checkpoint.SchemaVersion > CheckpointSchemaVersion {
		return fmt.Errorf("checkpoint schema version %d is not supported (supported: 1..%d)",
			checkpoint.SchemaVersion, CheckpointSchemaVersion)
	}
	e.state.FromCheckpoint(checkpoint)

	// Preserve the checkpoint's execution ID so signals keyed on
	// (executionID, topic) remain discoverable across resumes.

	lastStatus := e.state.GetStatus()

	// If the prior execution completed, there's nothing to do
	if lastStatus == ExecutionStatusCompleted {
		return nil
	}

	// Handle failed executions
	if lastStatus == ExecutionStatusFailed {
		// Reset failed branches for resumption
		if err := e.resetFailedBranches(); err != nil {
			return fmt.Errorf("failed to reset failed branches for resumption: %w", err)
		}

		originalErr := e.state.GetError()
		if originalErr != nil {
			e.logger.Info("resuming execution from failure", "original_error", originalErr.Error())
		}

		// Clear any previous error and reset status to running
		e.state.SetError(nil)
		e.state.SetStatus(ExecutionStatusRunning)
	}

	// Rebuild active branches for branches that should be running. Suspended
	// and Paused branches rejoin the run loop too: a suspended branch can
	// replay its activity and either consume a pending signal or
	// re-suspend; a paused branch immediately re-parks at its first
	// step boundary unless UnpauseBranch has cleared the flag prior
	// to the Resume call.
	branchStates := e.state.GetBranchStates()
	e.resetActiveBranches()
	for id, branchState := range branchStates {
		switch branchState.Status {
		case ExecutionStatusRunning, ExecutionStatusPending, ExecutionStatusWaiting, ExecutionStatusSuspended, ExecutionStatusPaused:
			currentStep, ok := e.workflow.GetStep(branchState.CurrentStep)
			if !ok {
				return fmt.Errorf("step %q not found in workflow for branch %s", branchState.CurrentStep, id)
			}
			// Restore branch with its stored variables from checkpoint
			e.addActiveBranch(id, e.createBranchWithVariables(id, currentStep, branchState.Variables))
		}
	}

	e.logger.Info("loaded execution from checkpoint",
		"status", e.state.GetStatus(),
		"branches", len(branchStates),
		"active_paths", e.activeBranchCount(),
		"branch_counter", e.state.pathCounter)

	return nil
}

func (e *Execution) start() error {
	e.mutex.Lock()
	defer e.mutex.Unlock()

	if e.started {
		return ErrAlreadyStarted
	}
	e.started = true
	return nil
}

// Execute runs the workflow and returns a structured ExecutionResult.
//
// By default, Execute starts a fresh run. Pass ResumeFrom(priorID) to
// resume from a previous execution's checkpoint. If ResumeFrom is set
// and no checkpoint exists for priorID, Execute proceeds with a fresh
// run.
//
// An error return means the execution could not be attempted
// (infrastructure failure). When error is nil, result is non-nil and
// contains the execution outcome — including workflow-level failures,
// which are represented in result.Error rather than the error return.
func (e *Execution) Execute(ctx context.Context, opts ...ExecuteOption) (*ExecutionResult, error) {
	cfg := &executeConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	err := e.runExecution(ctx, cfg.priorExecutionID)
	return e.buildResult(err)
}

// runExecution is the internal run-or-resume implementation.
func (e *Execution) runExecution(ctx context.Context, priorExecutionID string) error {
	e.ran = false

	if priorExecutionID != "" {
		err := e.resumeFromCheckpoint(ctx, priorExecutionID)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrNoCheckpoint) {
			return err
		}
		// No checkpoint found — fall through to a fresh run.
	}

	if err := e.start(); err != nil {
		return err
	}
	return e.run(ctx)
}

// resumeFromCheckpoint loads the prior checkpoint, marks the execution
// as started, and runs it to completion. Returns ErrNoCheckpoint if no
// checkpoint exists for priorExecutionID.
func (e *Execution) resumeFromCheckpoint(ctx context.Context, priorExecutionID string) error {
	// Load checkpoint FIRST, before marking as started.
	// This way a failed load (e.g., no checkpoint) leaves the execution
	// object clean for a subsequent fresh run.
	if err := e.loadCheckpoint(ctx, priorExecutionID); err != nil {
		return err
	}

	// Return early if already completed.
	if e.state.GetStatus() == ExecutionStatusCompleted {
		e.logger.Info("execution already completed from checkpoint")
		e.mutex.Lock()
		e.started = true
		e.mutex.Unlock()
		return nil
	}

	if err := e.start(); err != nil {
		return err
	}
	return e.run(ctx)
}

// allBranchesCompleted reports whether there is at least one branch and all
// of them ended without failing.
func (e *Execution) allBranchesCompleted() bool {
	states := e.state.GetBranchStates()
	for _, b := range states {
		if b.Status != ExecutionStatusCompleted {
			return false
		}
	}
	return len(states) > 0
}

func (e *Execution) buildResult(runErr error) (*ExecutionResult, error) {
	// If the execution was never started, this is an infrastructure error.
	if !e.started {
		return nil, runErr
	}

	// If start() succeeded on a prior call but run() never executed in this
	// call, the error is an infrastructure failure (e.g., "already started").
	if runErr != nil && !e.ran {
		return nil, runErr
	}

	result := &ExecutionResult{
		WorkflowName: e.workflow.Name(),
		Status:       e.state.GetStatus(),
		Outputs:      e.state.GetOutputs(),
		Timing: ExecutionTiming{
			StartedAt:  e.state.GetStartTime(),
			FinishedAt: e.state.GetEndTime(),
		},
	}

	// If execution returned an error but didn't reach a terminal state
	// (e.g., context canceled during run), classify it as failed.
	if runErr != nil && result.Status != ExecutionStatusCompleted && result.Status != ExecutionStatusFailed {
		result.Status = ExecutionStatusFailed
		result.Error = ClassifyError(runErr)
		if result.Timing.FinishedAt.IsZero() {
			result.Timing.FinishedAt = time.Now()
		}
	} else if result.Status == ExecutionStatusFailed && runErr != nil {
		result.Error = ClassifyError(runErr)
		if result.Timing.FinishedAt.IsZero() {
			result.Timing.FinishedAt = time.Now()
		}
	}

	// Populate SuspensionInfo for dormant terminations (hard-suspended
	// on a wait, or paused) so the consumer can schedule resume
	// without re-reading the checkpoint.
	if result.Status == ExecutionStatusSuspended || result.Status == ExecutionStatusPaused {
		result.Suspension = e.buildSuspensionInfo()
	}

	result.Timing.Duration = result.Timing.FinishedAt.Sub(result.Timing.StartedAt)

	return result, nil
}

// buildSuspensionInfo collects the suspension state of every hard-
// suspended or paused branch into a SuspensionInfo. Returns nil if no
// branches are in a dormant state.
//
// Dominant-reason precedence when multiple branches are dormant for
// different reasons: Paused > Sleeping > WaitingSignal. Operators care
// most about "someone has to unpause this"; wall-clock wakeups are
// next; signal waits are the most passive.
func (e *Execution) buildSuspensionInfo() *SuspensionInfo {
	branchStates := e.state.GetBranchStates()
	info := &SuspensionInfo{}
	topicSet := map[string]struct{}{}
	reasonRank := map[SuspensionReason]int{
		SuspensionReasonWaitingSignal: 1,
		SuspensionReasonSleeping:      2,
		SuspensionReasonPaused:        3,
	}
	for _, ps := range branchStates {
		if ps.Status != ExecutionStatusSuspended && ps.Status != ExecutionStatusPaused {
			continue
		}
		sp := SuspendedBranch{
			BranchID: ps.ID,
			StepName: ps.CurrentStep,
		}
		switch ps.Status {
		case ExecutionStatusPaused:
			sp.Reason = SuspensionReasonPaused
			sp.PauseReason = ps.PauseReason
		case ExecutionStatusSuspended:
			if ps.Wait != nil {
				switch ps.Wait.Kind {
				case WaitKindSignal:
					sp.Reason = SuspensionReasonWaitingSignal
					sp.Topic = ps.Wait.Topic
					if ps.Wait.Topic != "" {
						topicSet[ps.Wait.Topic] = struct{}{}
					}
				case WaitKindSleep:
					sp.Reason = SuspensionReasonSleeping
				}
				sp.WakeAt = ps.Wait.WakeAt
				if !ps.Wait.WakeAt.IsZero() && (info.WakeAt.IsZero() || ps.Wait.WakeAt.Before(info.WakeAt)) {
					info.WakeAt = ps.Wait.WakeAt
				}
			}
		}
		if reasonRank[sp.Reason] > reasonRank[info.Reason] {
			info.Reason = sp.Reason
		}
		info.SuspendedBranches = append(info.SuspendedBranches, sp)
	}
	if len(info.SuspendedBranches) == 0 {
		return nil
	}
	for t := range topicSet {
		info.Topics = append(info.Topics, t)
	}
	return info
}

// run the workflow execution, blocking until completion or error
func (e *Execution) run(ctx context.Context) error {
	e.ran = true
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Set initial running status and start time
	e.state.SetStatus(ExecutionStatusRunning)
	if e.state.GetStartTime().IsZero() {
		e.state.SetTiming(time.Now(), time.Time{})
	}

	// Trigger workflow start callback
	e.executionCallbacks.BeforeWorkflowExecution(ctx, &WorkflowExecutionEvent{
		ExecutionID:  e.state.ID(),
		WorkflowName: e.workflow.Name(),
		Status:       e.state.GetStatus(),
		StartTime:    e.state.GetStartTime(),
		Inputs:       copyMap(e.state.GetInputs()),
		PathCount:    e.activeBranchCount(),
	})

	// Start execution branches. A run whose last join ended it is saved as
	// running with every branch completed: nothing is left to start, and it
	// ends the normal way below.
	if e.activeBranchCount() == 0 && e.allBranchesCompleted() {
		e.logger.Info("resuming execution from checkpoint", "active_paths", 0)
	} else if e.activeBranchCount() == 0 {
		// Starting fresh - create initial branch
		startStep := e.workflow.Start()
		e.runBranches(ctx, e.createBranch("main", startStep))
	} else {
		// Resuming from checkpoint - restart active branches
		resumingBranches := e.activeBranchesSnapshot()
		e.logger.Info("resuming execution from checkpoint", "active_paths", len(resumingBranches))
		for _, branch := range resumingBranches {
			e.runBranches(ctx, branch)
		}
	}

	// Process branch snapshots
	var executionErr error
	for e.activeBranchCount() > 0 && executionErr == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case snapshot := <-e.branchSnapshots:
			if err := e.processBranchSnapshot(ctx, snapshot); err != nil {
				executionErr = err
				cancel() // cancel any other branches
			}
		}
	}

	// Nothing is left that could complete these joins.
	if executionErr == nil && len(e.state.GetSuspendedBranchIDs()) == 0 && len(e.state.GetPausedBranchIDs()) == 0 {
		executionErr = e.stuckJoinError()
	}

	// Wait for all branches to complete
	e.doneWg.Wait()

	endTime := time.Now()
	duration := endTime.Sub(e.state.GetStartTime())

	// Check for failed branches
	failedIDs := e.state.GetFailedBranchIDs()

	// Check for branches hard-suspended on a durable wait (signal/sleep).
	suspendedIDs := e.state.GetSuspendedBranchIDs()

	// Check for branches paused by an explicit pause trigger.
	pausedIDs := e.state.GetPausedBranchIDs()

	// Update final status. Precedence: Failed > Paused > Suspended >
	// Completed. Paused outranks Suspended because a paused branch
	// requires explicit operator action to clear, while a suspended
	// branch has a declared resumption trigger (signal or wall-clock).
	//
	// An orchestrator-side error (e.g., a checkpoint save failure in
	// processBranchSnapshot) forces Failed regardless of branch-level
	// state — we must never silently drop an internal error by
	// reporting Paused/Suspended/Completed.
	finalErr := executionErr
	var finalStatus ExecutionStatus
	switch {
	case finalErr != nil && len(failedIDs) == 0:
		// Orchestrator-side failure with no per-branch failure recorded
		// (e.g., checkpoint save error). Classify as Failed.
		finalStatus = ExecutionStatusFailed
		e.logger.Error("execution failed",
			"error", finalErr,
			"paused_paths", pausedIDs,
			"suspended_paths", suspendedIDs)
	case len(failedIDs) > 0:
		finalStatus = ExecutionStatusFailed
		if finalErr == nil {
			finalErr = fmt.Errorf("execution failed: %v", failedIDs)
		}
		e.logger.Error("execution failed", "failed_paths", failedIDs, "error", finalErr)
	case len(pausedIDs) > 0:
		// Execution is dormant on an explicit pause. Do not extract
		// outputs, do not mark failed. Caller clears the pause via
		// UnpauseBranch and resumes.
		finalStatus = ExecutionStatusPaused
		e.logger.Info("execution paused",
			"paused_paths", pausedIDs,
			"suspended_paths", suspendedIDs,
			"duration", duration)
	case len(suspendedIDs) > 0:
		// Execution is dormant: one or more branches are parked on a durable
		// wait. Do not extract outputs, do not mark failed. Caller resumes
		// when an external trigger (signal, wall-clock) arrives.
		finalStatus = ExecutionStatusSuspended
		e.logger.Info("execution suspended",
			"suspended_paths", suspendedIDs,
			"duration", duration)
	default:
		finalStatus = ExecutionStatusCompleted
		// Extract workflow outputs from final branch variables
		if err := e.extractWorkflowOutputs(); err != nil {
			e.logger.Error("failed to extract workflow outputs", "error", err)
			finalErr = err
			finalStatus = ExecutionStatusFailed
		}
		e.logger.Info("execution completed",
			"outputs", e.state.GetOutputs(),
			"duration", duration)
	}
	e.state.SetFinished(finalStatus, time.Now(), finalErr)

	// Trigger workflow completion/failure callback
	e.executionCallbacks.AfterWorkflowExecution(ctx, &WorkflowExecutionEvent{
		ExecutionID:  e.state.ID(),
		WorkflowName: e.workflow.Name(),
		Status:       finalStatus,
		StartTime:    e.state.GetStartTime(),
		EndTime:      endTime,
		Duration:     duration,
		Inputs:       e.state.GetInputs(),
		Outputs:      e.state.GetOutputs(),
		PathCount:    len(e.state.GetBranchStates()),
		Error:        finalErr,
	})

	// Final checkpoint
	if checkpointErr := e.saveCheckpoint(ctx); checkpointErr != nil {
		e.logger.Error("failed to save final checkpoint", "error", checkpointErr)
	}

	return finalErr
}

// extractWorkflowOutputs extracts workflow outputs from final branch variables.
func (e *Execution) extractWorkflowOutputs() error {
	branchStates := e.state.GetBranchStates()
	outputs := e.workflow.Outputs()

	for _, outputDef := range outputs {
		outputName := outputDef.Name
		variableName := outputDef.Variable
		if variableName == "" {
			variableName = outputName
		}

		targetBranch, branchState := outputBranch(outputDef, branchStates)
		if branchState == nil {
			return fmt.Errorf("output branch %q not found for output %q", targetBranch, outputName)
		}

		if value, exists := getNestedField(branchState.Variables, variableName); exists {
			e.state.SetOutput(outputName, value)
		} else {
			return fmt.Errorf("workflow output variable %q not found in branch %q", variableName, targetBranch)
		}
	}
	return nil
}

// outputBranch picks the branch an output is read from: of the candidates
// that exist, the one that finished last, and on a tie the later one. When
// none exists it returns the first candidate's name and a nil state.
func outputBranch(out *Output, states map[string]*BranchState) (string, *BranchState) {
	candidates := slices.Clone(out.Branches)
	if out.Branch != "" {
		candidates = append(candidates, out.Branch)
	}
	if len(candidates) == 0 {
		candidates = []string{"main"}
	}
	var (
		name string
		best *BranchState
	)
	for _, id := range candidates {
		state := states[id]
		if state == nil {
			continue
		}
		if best == nil || !state.EndTime.Before(best.EndTime) {
			name, best = id, state
		}
	}
	if best == nil {
		return candidates[0], nil
	}
	return name, best
}

// runBranches begins executing one or more new execution branches in goroutines.
// It does not wait for the branches to complete.
func (e *Execution) runBranches(ctx context.Context, branches ...*branch) {
	_ = e.registerBranches(startResume, "", "", nil, false, nil, branches...)
	e.launchBranches(ctx, true, branches...)
}

// startKind says why branches are registered. It decides what happens to the
// late branches of the joins, and a parent that is empty does not say it.
type startKind int

const (
	// startResume registers the branches of a run that starts again. They
	// are what a checkpoint had, so nothing about them is late or new.
	startResume startKind = iota
	// startFork registers the branches that a branch starts when it ends a step.
	startFork
	// startAfterJoin registers the branches that go on after a join.
	startAfterJoin
)

// registerBranches writes the states of all the branches in one step, with
// what with changes before them, so that no checkpoint sees one without the
// other. A branch that is started again after a restart keeps what it had
// recorded; a fresh one takes nothing over from a branch of the same id.
// A fresh branch whose name a branch that has not completed holds is refused,
// and none is registered.
//
// joined holds the branches that arrived at the join that the branches go on
// after (startAfterJoin only). at is the step that starts them.
func (e *Execution) registerBranches(kind startKind, parentID, at string, joined []string, fresh bool, with func(s *executionState), branches ...*branch) (err error) {
	e.state.apply(func(s *executionState) {
		if with != nil {
			with(s)
		}
		if fresh {
			for _, br := range branches {
				if err = s.nameFree(br.ID(), br.ID()); err != nil {
					return
				}
			}
		}
		// The parent is read before any branch is registered: a branch can
		// take the name of its parent. Registering replaces a state and never
		// changes one, so the fields that are read stay as they are.
		var parent *BranchState
		if p := s.branchStates[parentID]; p != nil {
			parent = &BranchState{ID: p.ID, Start: p.Start, Origins: p.Origins, Forks: maps.Clone(p.Forks)}
			// commonForkSteps asks only for the starts that ancestorStarts
			// finds. The others would pile up, one for each round of a loop.
			known := ancestorStarts(p, s.branchStates)
			for _, start := range p.Origins {
				known[start] = true
			}
			maps.DeleteFunc(parent.Forks, func(start int, _ string) bool { return !known[start] })
		}
		// Registering can replace the state of a parent that a branch of the
		// same name takes over, so what a join can count is read first.
		var lineage map[string]map[string]bool
		if kind != startResume {
			lineage = map[string]map[string]bool{}
			for _, id := range append([]string{parentID}, joined...) {
				lineage[id] = ancestorsOf(id, s.branchStates)
			}
		}
		var origins map[string]int
		var forks map[int]string
		if kind == startAfterJoin {
			origins, forks = s.joinedLineage(at, joined)
		}
		for _, br := range branches {
			s.registerBranch(parent, at, fresh, br)
			s.branchStates[br.ID()].addLineage(origins, forks)
		}
		switch kind {
		case startFork:
			e.carryLateness(s, []string{parentID}, lineage, branches)
		case startAfterJoin:
			e.carryLateness(s, joined, lineage, branches)
		}
	})
	return err
}

// joinedLineage returns the origins and forks of a branch that goes on after a
// join at the step at: it follows every branch that arrived there, not only the
// one whose id it has. A later join that names one of them then waits for it.
func (s *executionState) joinedLineage(at string, joined []string) (map[string]int, map[int]string) {
	origins, forks := map[string]int{}, map[int]string{}
	for _, id := range joined {
		state := s.branchStates[id]
		if state == nil || state.Start == 0 {
			continue
		}
		for name, start := range state.Origins {
			if other := s.branchStates[name]; other == nil || other.Start != start {
				continue // the name started again
			}
			origins[name] = start
			if step, ok := state.Forks[start]; ok && forks[start] == "" {
				forks[start] = step
			}
		}
	}
	for _, id := range joined {
		if state := s.branchStates[id]; state != nil && state.Start != 0 && s.originNames[id] {
			origins[id] = state.Start
			forks[state.Start] = at
		}
	}
	return origins, forks
}

// addLineage adds what joinedLineage returned. The branch is no ancestor of
// itself, and what it knows about the steps of its own ancestors stays.
func (p *BranchState) addLineage(origins map[string]int, forks map[int]string) {
	for name, start := range origins {
		if name == p.ID {
			continue
		}
		if p.Origins == nil {
			p.Origins = map[string]int{}
		}
		if p.Forks == nil {
			p.Forks = map[int]string{}
		}
		if old, ok := p.Origins[name]; ok && old != start {
			delete(p.Forks, old) // one entry for each name, not for each round
		}
		p.Origins[name] = start
		if step, ok := forks[start]; ok && p.Forks[start] == "" {
			p.Forks[start] = step
		}
	}
}

// carryLateness keeps the late branches of the joins up to date when branches
// start. The branches that start from a late branch are late too, while they
// can reach the join. parents are the branches they start from: the one that
// ended a step, or those that arrived at a join that is completing. Where a
// late branch meets one that is not late, what goes on is not late: it has the
// work of the other one too. That holds only for a branch that the join could
// count (see couldCount). A branch of a late name that no late branch started
// belongs to a new round. A late branch that ended without arriving is
// dropped.
func (e *Execution) carryLateness(s *executionState, parents []string, lineage map[string]map[string]bool, branches []*branch) {
	for name, js := range s.joinStates {
		if len(js.Late) == 0 {
			continue
		}
		step, _ := e.workflow.GetStep(name)
		parentLate := false
		for _, id := range parents {
			if !slices.Contains(js.Late, id) && couldCount(step, id, lineage[id]) {
				parentLate = false
				break
			}
			parentLate = parentLate || slices.Contains(js.Late, id)
		}
		late := slices.Clone(js.Late)
		for _, br := range branches {
			late = slices.DeleteFunc(late, func(id string) bool { return id == br.ID() })
			if parentLate && e.canReach(br.currentStep.Name, name) {
				late = append(late, br.ID())
			}
		}
		late = slices.DeleteFunc(late, func(id string) bool {
			st := s.branchStates[id]
			return st == nil || st.Status == ExecutionStatusCompleted || st.Status == ExecutionStatusFailed
		})
		js.Late = late
	}
}

// couldCount reports whether the join could count the branch: it names no
// branches, or it names the branch or one of its ancestors. ancestors are
// those of the branch.
func couldCount(step *Step, id string, ancestors map[string]bool) bool {
	if step == nil || step.Join == nil || len(step.Join.Branches) == 0 {
		return true
	}
	if slices.Contains(step.Join.Branches, id) {
		return true
	}
	for ancestor := range ancestors {
		if slices.Contains(step.Join.Branches, ancestor) {
			return true
		}
	}
	return false
}

// registerBranch preserves prior BranchState fields (step outputs, pending
// Wait, pause flag, activity history) when a resumed branch is being
// restarted. A freshly-created branch has no prior state, so this collapses to
// the initial set. parent is the state of the branch that starts it, if any.
func (s *executionState) registerBranch(parent *BranchState, at string, fresh bool, br *branch) {
	branchID := br.ID()
	existing := s.branchStates[branchID]
	if fresh {
		existing = nil
	}
	var (
		stepOutputs         map[string]any
		pendingWait         *WaitState
		priorStart          time.Time
		pauseRequested      bool
		pauseReason         string
		activityHistory     map[string]any
		activityHistoryStep string
		parentID            string
		start, parentStart  int
		origins             map[string]int
		forks               map[int]string
	)
	if existing != nil {
		parentID, start, parentStart, origins, forks = existing.ParentID, existing.Start, existing.ParentStart, existing.Origins, existing.Forks
		stepOutputs = existing.StepOutputs
		pendingWait = existing.Wait
		priorStart = existing.StartTime
		pauseRequested = existing.PauseRequested
		pauseReason = existing.PauseReason
		activityHistory = existing.ActivityHistory
		activityHistoryStep = existing.ActivityHistoryStep
	} else {
		s.startCounter++
		start = s.startCounter
		if parent != nil {
			parentID = parent.ID
			origins = maps.Clone(parent.Origins)
			forks = maps.Clone(parent.Forks)
			if parent.Start != 0 {
				parentStart = parent.Start
				if at != "" {
					if forks == nil {
						forks = map[int]string{}
					}
					forks[parent.Start] = at
				}
				if s.originNames[parent.ID] {
					if origins == nil {
						origins = map[string]int{}
					}
					origins[parent.ID] = parent.Start
				}
			}
		}
	}
	if stepOutputs == nil {
		stepOutputs = map[string]any{}
	}
	if priorStart.IsZero() {
		priorStart = time.Now()
	}

	s.branchStates[branchID] = (&BranchState{
		ID:                  branchID,
		ParentID:            parentID,
		Start:               start,
		ParentStart:         parentStart,
		Origins:             origins,
		Forks:               forks,
		Status:              ExecutionStatusRunning,
		CurrentStep:         br.CurrentStep().Name,
		StartTime:           priorStart,
		StepOutputs:         stepOutputs,
		Variables:           br.Variables(), // Store branch's current variables
		Wait:                pendingWait,
		PauseRequested:      pauseRequested,
		PauseReason:         pauseReason,
		ActivityHistory:     activityHistory,
		ActivityHistoryStep: activityHistoryStep,
	}).Copy()
}

// launchBranches starts registered branches in goroutines. starting is false
// for a branch that goes on after a join: its start was reported before.
func (e *Execution) launchBranches(ctx context.Context, starting bool, branches ...*branch) {
	for _, br := range branches {
		e.addActiveBranch(br.ID(), br)

		// Trigger branch start callback
		if starting {
			e.executionCallbacks.BeforeBranchExecution(ctx, &BranchExecutionEvent{
				ExecutionID:  e.state.ID(),
				WorkflowName: e.workflow.Name(),
				BranchID:     br.ID(),
				Status:       ExecutionStatusRunning,
				StartTime:    time.Now(),
				CurrentStep:  br.CurrentStep().Name,
				StepOutputs:  map[string]any{},
			})
		}

		e.doneWg.Add(1)
		go func(p *branch) {
			defer e.doneWg.Done()
			p.Run(ctx)
		}(br)
	}
}

// reportJoinedBranch triggers the end callback of a branch that ended at a
// join. state is what it had when it arrived there.
func (e *Execution) reportJoinedBranch(ctx context.Context, state *BranchState) {
	end := time.Now()
	e.executionCallbacks.AfterBranchExecution(ctx, &BranchExecutionEvent{
		ExecutionID:  e.state.ID(),
		WorkflowName: e.workflow.Name(),
		BranchID:     state.ID,
		Status:       ExecutionStatusCompleted,
		StartTime:    state.StartTime,
		EndTime:      end,
		Duration:     end.Sub(state.StartTime),
		CurrentStep:  state.CurrentStep,
		StepOutputs:  copyMap(state.StepOutputs),
	})
}

// recordSnapshot applies a branch's snapshot to its state.
func recordSnapshot(state *BranchState, snapshot branchSnapshot) {
	state.StepOutputs[snapshot.StepName] = snapshot.StepOutput
	state.Status = snapshot.Status
	if snapshot.Status == ExecutionStatusCompleted {
		state.EndTime = snapshot.EndTime
	}
	// A snapshot behind the progress that the branch recorded itself must
	// not move it back, nor clear what a later step owns.
	if snapshot.Seq <= state.progressSeq {
		return
	}
	state.progressSeq = snapshot.Seq
	// Advancing past a wait clears any pending wait state on the branch.
	state.Wait = nil
	// Advancing past a step clears the activity history: no
	// cross-step leakage per FR-16. The step-name scope check in
	// executeActivity is the primary correctness guarantee; this
	// clear keeps checkpoints from accumulating stale history.
	state.ActivityHistory = nil
	state.ActivityHistoryStep = ""

	// The next step comes with the variables the branch had when it
	// moved there, so the two never come from different moments.
	state.Variables = snapshot.Variables
	if snapshot.NextStep != "" {
		state.CurrentStep = snapshot.NextStep
	}
}

func (e *Execution) processBranchSnapshot(ctx context.Context, snapshot branchSnapshot) error {
	if snapshot.Error != nil {
		e.state.UpdateBranchState(snapshot.BranchID, func(state *BranchState) {
			state.Status = ExecutionStatusFailed
			state.ErrorMessage = snapshot.Error.Error()
			state.EndTime = snapshot.EndTime
		})

		// Trigger branch failure callback
		duration := snapshot.EndTime.Sub(snapshot.StartTime)
		branchState := e.state.GetBranchStates()[snapshot.BranchID]
		e.executionCallbacks.AfterBranchExecution(ctx, &BranchExecutionEvent{
			ExecutionID:  e.state.ID(),
			WorkflowName: e.workflow.Name(),
			BranchID:     snapshot.BranchID,
			Status:       ExecutionStatusFailed,
			StartTime:    snapshot.StartTime,
			EndTime:      snapshot.EndTime,
			Duration:     duration,
			CurrentStep:  snapshot.StepName,
			StepOutputs:  copyMap(branchState.StepOutputs),
			Error:        snapshot.Error,
		})
		return snapshot.Error
	}

	// Handle join requests
	if snapshot.joinRequest != nil {
		return e.processJoinRequest(ctx, snapshot)
	}

	// Handle wait requests: branch parking on a durable wait (signal/sleep).
	if snapshot.waitRequest != nil {
		e.state.UpdateBranchState(snapshot.BranchID, func(state *BranchState) {
			state.Status = ExecutionStatusSuspended
			state.CurrentStep = snapshot.waitRequest.StepName
			state.Wait = snapshot.waitRequest.Wait
			state.EndTime = snapshot.EndTime
			if activeBranch, exists := e.getActiveBranch(snapshot.BranchID); exists {
				state.Variables = activeBranch.Variables()
			}
		})
		// Hard-suspend: remove from active branches so the run loop exits
		// once no running branches remain.
		e.removeActiveBranch(snapshot.BranchID)
		// A join may have waited for this branch to move on.
		if err := e.checkAndResumeJoins(ctx); err != nil {
			return err
		}
		// Checkpoint the parked state synchronously so resume can find it.
		if err := e.saveCheckpoint(ctx); err != nil {
			e.logger.Error("failed to save wait checkpoint", "error", err)
			return err
		}
		return nil
	}

	// Handle pause requests: branch parking due to a pause trigger
	// (external PauseBranch or declarative Pause step). The branch's
	// pause flag stays set across the checkpoint so a subsequent
	// Resume re-parks the branch until UnpauseBranch clears it.
	if snapshot.pauseRequest != nil {
		e.state.UpdateBranchState(snapshot.BranchID, func(state *BranchState) {
			state.Status = ExecutionStatusPaused
			state.CurrentStep = snapshot.pauseRequest.StepName
			state.PauseRequested = true
			state.PauseReason = snapshot.pauseRequest.Reason
			state.EndTime = snapshot.EndTime
			if snapshot.Seq > state.progressSeq {
				// The pause came with a move to another step.
				state.progressSeq = snapshot.Seq
				state.Wait = nil
				state.ActivityHistory = nil
				state.ActivityHistoryStep = ""
				state.Variables = snapshot.Variables
			} else if activeBranch, exists := e.getActiveBranch(snapshot.BranchID); exists {
				state.Variables = activeBranch.Variables()
			}
		})
		e.removeActiveBranch(snapshot.BranchID)
		if err := e.checkAndResumeJoins(ctx); err != nil {
			return err
		}
		if err := e.saveCheckpoint(ctx); err != nil {
			e.logger.Error("failed to save pause checkpoint", "error", err)
			return err
		}
		return nil
	}

	// A move to another step with no step finished: record where the
	// branch is, and the variables it has there.
	if snapshot.Advance {
		e.state.UpdateBranchState(snapshot.BranchID, func(state *BranchState) {
			if snapshot.Seq <= state.progressSeq {
				return
			}
			state.progressSeq = snapshot.Seq
			state.CurrentStep = snapshot.NextStep
			state.Variables = snapshot.Variables
			// The step that was left took its wait and history with it.
			state.Wait = nil
			state.ActivityHistory = nil
			state.ActivityHistoryStep = ""
		})
		return nil
	}

	// Create the branches that this one starts, so that its end and their
	// states can be recorded in one step.
	newBranches := make([]*branch, 0, len(snapshot.NewBranches))
	for _, spec := range snapshot.NewBranches {
		branchID := e.state.NewBranchID(snapshot.BranchID, spec.Name)
		// Use the specific variables from the branch spec (copied from parent branch)
		newBranches = append(newBranches, e.createFreshBranch(branchID, spec.Step, spec.Variables))
	}

	// Store step output and update status
	step, hasStep := e.workflow.GetStep(snapshot.StepName)
	err := e.registerBranches(startFork, snapshot.BranchID, snapshot.StepName, nil, true, func(s *executionState) {
		if state, ok := s.branchStates[snapshot.BranchID]; ok {
			recordSnapshot(state, snapshot)
		}
		if hasStep {
			s.markStaleBranches(step, snapshot.NewBranches)
		}
	}, newBranches...)
	if err != nil {
		return fmt.Errorf("failed to generate branch ID: %w", err)
	}

	// Remove completed or failed branches, but keep waiting branches
	isCompleted := snapshot.Status == ExecutionStatusCompleted || snapshot.Status == ExecutionStatusFailed

	if isCompleted {
		e.removeActiveBranch(snapshot.BranchID)

		// Trigger branch completion callback for successful completion
		if snapshot.Status == ExecutionStatusCompleted {
			duration := snapshot.EndTime.Sub(snapshot.StartTime)
			branchState := e.state.GetBranchStates()[snapshot.BranchID]
			e.executionCallbacks.AfterBranchExecution(ctx, &BranchExecutionEvent{
				ExecutionID:  e.state.ID(),
				WorkflowName: e.workflow.Name(),
				BranchID:     snapshot.BranchID,
				Status:       ExecutionStatusCompleted,
				StartTime:    snapshot.StartTime,
				EndTime:      snapshot.EndTime,
				Duration:     duration,
				CurrentStep:  snapshot.StepName,
				StepOutputs:  copyMap(branchState.StepOutputs),
			})
		}
	}

	e.launchBranches(ctx, true, newBranches...)

	// A finished branch can be the last one that a join waits for. This comes
	// after the start of the branches it forked into: they may arrive too.
	if snapshot.Status == ExecutionStatusCompleted {
		if err := e.checkAndResumeJoins(ctx); err != nil {
			return err
		}
	}

	e.logger.Debug("branch snapshot processed",
		"active_paths", e.activeBranchCount(),
		"completed_path", isCompleted,
		"new_paths", len(snapshot.NewBranches))

	return nil
}

// checkAndResumeJoins completes every join that can now proceed. Completing
// one ends branches, which can make another one ready.
//
// The order of the steps in the workflow decides nothing. A join that is
// ready as it is goes first. Only when none is, a join is ready with the
// branches that wait at a join outside of it left out (see blockedWaiters),
// and the innermost such join goes first.
func (e *Execution) checkAndResumeJoins(ctx context.Context) error {
	for {
		// One read serves the whole pass; a completed join changes the states,
		// so the next pass reads again.
		states := e.state.GetBranchStatesForJoins()
		var ready *Step
		for _, step := range e.workflow.Steps() {
			if step.Join != nil && e.joinReady(step, false, states) {
				ready = step
				break
			}
		}
		blocked := false
		if ready == nil {
			ready, blocked = e.innermostBlockedJoin(states), true
		}
		if ready == nil {
			return nil
		}
		if err := e.processJoinCompletion(ctx, ready, blocked); err != nil {
			return err
		}
	}
}

// innermostBlockedJoin returns the first join that is ready once the waiters
// that it blocks are left out (see blockedWaiters). Two joins cannot both be
// ready that way unless neither has to wait for the other.
func (e *Execution) innermostBlockedJoin(states map[string]*BranchState) *Step {
	for _, step := range e.workflow.Steps() {
		if step.Join != nil && e.joinReady(step, true, states) {
			return step
		}
	}
	return nil
}

// scopeStart returns the start number of the nearest branch that started all
// of the branches that wait at a join, or 0 when that is not known. It works
// on start numbers, which stay known when a name starts again and its earlier
// start is gone from the states.
func scopeStart(waiting []string, states map[string]*BranchState) int {
	var common map[int]bool
	for _, id := range waiting {
		state := states[id]
		if state == nil || state.Start == 0 {
			return 0
		}
		starts := ancestorStarts(state, states)
		for _, other := range waiting {
			delete(starts, states[other].Start)
		}
		if common == nil {
			common = starts
			continue
		}
		for start := range common {
			if !starts[start] {
				delete(common, start)
			}
		}
	}
	newest := 0
	for start := range common {
		newest = max(newest, start)
	}
	return newest
}

// ancestorStarts returns the start numbers of the branches that led to state.
func ancestorStarts(state *BranchState, states map[string]*BranchState) map[int]bool {
	starts := map[int]bool{}
	for name, start := range state.Origins {
		if name != state.ID {
			starts[start] = true
		}
	}
	// The chain of parents ends where a state was replaced or is missing, but
	// the start number of its last parent is still known.
	for cur, depth := state, 0; cur.ParentStart != 0 && depth <= len(states); depth++ {
		starts[cur.ParentStart] = true
		parent := states[cur.ParentID]
		if parent == nil || parent.Start != cur.ParentStart {
			break
		}
		cur = parent
	}
	return starts
}

// processJoinRequest handles the arrival of a branch at a join
func (e *Execution) processJoinRequest(ctx context.Context, snapshot branchSnapshot) error {
	joinReq := snapshot.joinRequest
	stepName := joinReq.StepName
	e.removeActiveBranch(snapshot.BranchID)

	// Arriving and the join's record of it are saved together.
	status := ExecutionStatusWaiting
	e.state.apply(func(s *executionState) {
		if js := s.joinStates[stepName]; js != nil && slices.Contains(js.Late, snapshot.BranchID) {
			status = ExecutionStatusCompleted // the join went on without it
			// In a loop, the next branch of this name is not late.
			s.setLateBranches(stepName, slices.DeleteFunc(slices.Clone(js.Late), func(id string) bool { return id == snapshot.BranchID }))
		} else {
			s.addBranchToJoin(stepName, snapshot.BranchID, joinReq.Config)
		}
		if state, ok := s.branchStates[snapshot.BranchID]; ok {
			state.Status = status
			state.CurrentStep = stepName // a resumed execution arrives here again
			state.EndTime = snapshot.Timestamp
			state.Variables = joinReq.Variables
			state.Wait = nil
		}
	})
	if status == ExecutionStatusCompleted {
		e.reportJoinedBranch(ctx, e.state.GetBranchStates()[snapshot.BranchID])
	}
	if err := e.checkAndResumeJoins(ctx); err != nil {
		return err
	}
	return e.saveCheckpoint(ctx)
}

// arrivedBranches returns the ids of the branches that wait at a join, in the
// order in which they are considered to continue after it: first one that the
// join does not name, so a branch made only to wait, then the named ones in
// their order. The choice does not depend on which one arrived first.
func (e *Execution) arrivedBranches(step *Step) []string {
	return arrivedIn(step, e.state.GetBranchStates())
}

func arrivedIn(step *Step, states map[string]*BranchState) []string {
	var ids []string
	for id, state := range states {
		if state.Status == ExecutionStatusWaiting && state.CurrentStep == step.Name {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b string) int {
		return cmp.Or(
			cmp.Compare(slices.Index(step.Join.Branches, a), slices.Index(step.Join.Branches, b)),
			cmp.Compare(states[a].Start, states[b].Start),
			cmp.Compare(a, b),
		)
	})
	return ids
}

// joinReady reports whether a join has all it waits for. A branch is there
// when it arrived at the join or when it ended.
func (e *Execution) joinReady(step *Step, blocked bool, states map[string]*BranchState) bool {
	waiting := false
	for _, b := range states {
		if b.Status == ExecutionStatusWaiting && b.CurrentStep == step.Name {
			waiting = true
			break
		}
	}
	if !waiting {
		return false
	}
	view := e.newJoinView(step, states, blocked)
	arrived := view.arrived
	if len(arrived) == 0 {
		return false
	}
	count := step.Join.Count
	if count == 0 {
		// A branch that has only the join ahead of it is about to arrive. Without
		// it another branch would go on, and it would wait here for ever.
		for _, state := range states {
			if state.CurrentStep == step.Name && state.Status != ExecutionStatusWaiting &&
				state.Status != ExecutionStatusCompleted && state.Status != ExecutionStatusFailed {
				return false
			}
		}
	}

	if named := step.Join.Branches; len(named) > 0 {
		there := 0
		for _, id := range named {
			if view.there(id) {
				there++
			}
		}
		return there == len(named) || (count > 0 && there >= count)
	}

	if count > 0 {
		ended := 0
		for id := range states {
			if view.finished(id) {
				ended++
			}
		}
		return len(arrived) >= count || ended >= count
	}

	if len(e.comingBranches(step, blocked, states)) > 0 {
		return false
	}
	if len(arrived) == 1 {
		// A branch that waits alone, while the others end instead of leading
		// here, waits for all of them.
		for id, state := range states {
			if id != arrived[0] && state.Status != ExecutionStatusCompleted && state.Status != ExecutionStatusWaiting {
				return false
			}
		}
	}
	return true
}

// ancestorsOf returns the ids of the branches that started the branch, directly
// or not, and that are still the ones that did: a name that started again does
// not own what its earlier start began. A branch without a start number has no
// known ancestors.
func ancestorsOf(id string, states map[string]*BranchState) map[string]bool {
	state := states[id]
	if state == nil || state.Start == 0 {
		return nil
	}
	ancestors := map[string]bool{}
	for name, start := range state.Origins {
		if other := states[name]; other != nil && other.Start == start && name != id {
			ancestors[name] = true
		}
	}
	// The chain of parents reaches ancestors that no join names. Start numbers
	// grow along it, so it ends; the bound guards against a damaged checkpoint.
	for cur, depth := state, 0; cur.ParentID != "" && cur.ParentStart != 0 && depth <= len(states); depth++ {
		parent := states[cur.ParentID]
		if parent == nil || parent.Start != cur.ParentStart {
			break
		}
		if parent.ID != id {
			ancestors[parent.ID] = true
		}
		cur = parent
	}
	return ancestors
}

// joinView is what a join check knows about the branches around one join. It
// is built in one pass over the branches, with no walk per branch.
type joinView struct {
	step    *Step
	states  map[string]*BranchState
	arrived []string
	// arrivedUnder lists, per branch, the arrived branches that it started.
	arrivedUnder map[string][]string
	// comingUnder holds the branches that started a branch that is unfinished,
	// did not arrive and can reach the join.
	comingUnder map[string]bool
}

func (e *Execution) newJoinView(step *Step, states map[string]*BranchState, useBlocked bool) *joinView {
	v := &joinView{
		step:         step,
		states:       states,
		arrived:      arrivedIn(step, states),
		arrivedUnder: map[string][]string{},
		comingUnder:  map[string]bool{},
	}
	named := func(id string) bool { return slices.Contains(step.Join.Branches, id) }
	for _, id := range v.arrived {
		if named(id) {
			continue // a branch the join names stands for itself only
		}
		for ancestor := range ancestorsOf(id, states) {
			v.arrivedUnder[ancestor] = append(v.arrivedUnder[ancestor], id)
		}
	}
	var blocked map[string]bool
	if useBlocked {
		blocked = e.blockedWaiters(step, states, v.arrived)
	}
	for id, state := range states {
		switch state.Status {
		case ExecutionStatusCompleted, ExecutionStatusFailed:
			continue
		}
		if slices.Contains(v.arrived, id) || named(id) || blocked[id] || !e.canReach(state.CurrentStep, step.Name) {
			continue
		}
		for ancestor := range ancestorsOf(id, states) {
			v.comingUnder[ancestor] = true
		}
	}
	for _, ids := range v.arrivedUnder {
		slices.SortFunc(ids, func(a, b string) int {
			return cmp.Or(cmp.Compare(states[a].Start, states[b].Start), cmp.Compare(a, b))
		})
	}
	return v
}

// finished reports whether a branch ended and left nothing behind that can
// still arrive at the join: none of the branches it started waits at it or is
// unfinished and able to reach it.
func (v *joinView) finished(id string) bool {
	state := v.states[id]
	if state == nil || state.Status != ExecutionStatusCompleted || state.Stale {
		return false
	}
	return len(v.arrivedUnder[id]) == 0 && !v.comingUnder[id]
}

// arrivedFor returns the branches that stand for a named one at a join: the
// branch itself when it arrived, then the branches it started that did, in
// the order of their ids.
func (v *joinView) arrivedFor(id string) []string {
	var ids []string
	if slices.Contains(v.arrived, id) {
		ids = append(ids, id)
	}
	return append(ids, v.arrivedUnder[id]...)
}

// there reports whether a named branch is there. It is when it or a branch it
// started arrived, or when it ended, and no branch it started can still
// arrive. A branch that is unfinished and did not arrive is not there, whatever
// it started.
func (v *joinView) there(id string) bool {
	if len(v.arrivedFor(id)) > 0 {
		state := v.states[id]
		if state == nil || (state.Status != ExecutionStatusCompleted && !slices.Contains(v.arrived, id)) {
			return false
		}
		return !v.comingUnder[id]
	}
	return v.finished(id)
}

// comingBranches returns the unfinished branches that can still arrive at a join.
func (e *Execution) comingBranches(step *Step, useBlocked bool, states map[string]*BranchState) []string {
	var ids []string
	var blocked map[string]bool
	if useBlocked {
		blocked = e.blockedWaiters(step, states, arrivedIn(step, states))
	}
	for id, state := range states {
		if blocked[id] {
			continue
		}
		switch state.Status {
		case ExecutionStatusCompleted, ExecutionStatusFailed:
			continue
		case ExecutionStatusWaiting:
			if state.CurrentStep == step.Name {
				continue
			}
		}
		if e.canReach(state.CurrentStep, step.Name) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// blockedWaiters returns the branches that wait at another join which cannot
// complete without a branch that is at this join or on its way to it. Such a
// branch cannot move before this join does, so it is not coming to it.
//
// The graph of the steps tells which join is the inner one (see
// reachesInRound). A waiter at a join that leads here in a round is coming. A
// waiter at a join that this one leads to can be blocked, and so can one at a
// join that neither leads to the other: it can only get here by going round
// the loop, which needs this join first. Where each leads to the other, the
// start numbers of the branches decide, and where they tie or are not known the
// waiter stays, and the run ends with an error that says what waits.
func (e *Execution) blockedWaiters(step *Step, states map[string]*BranchState, arrived []string) map[string]bool {
	var waiters []string
	for id, state := range states {
		if state.Status != ExecutionStatusWaiting || state.CurrentStep == step.Name {
			continue
		}
		if other, ok := e.workflow.GetStep(state.CurrentStep); ok && other.Join != nil {
			waiters = append(waiters, id)
		}
	}
	if len(waiters) == 0 {
		return nil
	}
	// here are the branches that are at this join or on their way to it, with
	// the branches that started them.
	type member struct {
		step  string
		names map[string]bool
	}
	var here []member
	for id, state := range states {
		switch state.Status {
		case ExecutionStatusCompleted, ExecutionStatusFailed:
			continue
		case ExecutionStatusWaiting:
			if !slices.Contains(arrived, id) {
				continue
			}
		}
		if !e.canReach(state.CurrentStep, step.Name) {
			continue
		}
		names := ancestorsOf(id, states)
		if names == nil {
			names = map[string]bool{}
		}
		names[id] = true
		here = append(here, member{state.CurrentStep, names})
	}
	blocked := map[string]bool{}
	hereScope := -1
	var hereIDs []string
	scopes := map[string][]string{}
	for _, id := range waiters {
		other, _ := e.workflow.GetStep(states[id].CurrentStep)
		scope, ok := scopes[other.Name]
		if !ok {
			scope = commonForkSteps(append(slices.Clone(arrived), arrivedIn(other, states)...), states)
			scopes[other.Name] = scope
		}
		leads := func(from, to string) bool { return e.workflow.reachesInRoundScoped(from, to, scope) }
		// A join that leads to this one in a round is the inner one. Only when
		// each leads to the other, the branches that started them tell.
		if !leads(other.Name, step.Name) && !leads(step.Name, other.Name) {
			blocked[id] = true
			continue
		}
		if leads(other.Name, step.Name) {
			if !leads(step.Name, other.Name) {
				continue
			}
			if hereScope < 0 {
				hereIDs = e.scopeBranches(step, arrived, states)
				hereScope = scopeStart(hereIDs, states)
			}
			otherIDs := e.scopeBranches(other, arrivedIn(other, states), states)
			scope := scopeStart(otherIDs, states)
			common := scopeStart(append(slices.Clone(hereIDs), otherIDs...), states)
			// This join is the inner one only when its branches lie inside the
			// scope of the other. Where neither lies inside the other, they
			// belong to two sides of one fork: then a step that both sides pass
			// does not make one wait for the other.
			if hereScope == 0 || scope == 0 || hereScope <= scope || common != scope {
				inside := hereScope != 0 && scope > hereScope && common == hereScope
				if !inside && !e.workflow.reachesInRound(other.Name, step.Name) && !e.workflow.reachesInRound(step.Name, other.Name) {
					blocked[id] = true
				}
				continue
			}
		}
		for _, m := range here {
			if !e.canReach(m.step, other.Name) {
				continue
			}
			if len(other.Join.Branches) == 0 {
				blocked[id] = true
				break
			}
			if slices.ContainsFunc(other.Join.Branches, func(n string) bool { return m.names[n] }) {
				blocked[id] = true
				break
			}
		}
	}
	return blocked
}

// scopeBranches returns the branches whose common ancestor tells which round a
// join belongs to: those that the join names, or the ones that arrived when it
// names none. The named ones are there even while only some have arrived.
func (e *Execution) scopeBranches(step *Step, arrived []string, states map[string]*BranchState) []string {
	var named []string
	for _, id := range step.Join.Branches {
		if states[id] != nil {
			named = append(named, id)
		}
	}
	if len(named) == 0 {
		return arrived
	}
	return named
}

// commonForkSteps returns the steps at which the nearest common ancestor of the
// branches started the ones that lead to them. It is nil when that is not
// known: they have no common ancestor, or they come from a checkpoint without
// the steps.
func commonForkSteps(ids []string, states map[string]*BranchState) []string {
	nearest := scopeStart(ids, states)
	if nearest == 0 {
		return nil
	}
	var steps []string
	for _, id := range ids {
		at, ok := states[id].Forks[nearest]
		if !ok {
			return nil
		}
		if !slices.Contains(steps, at) {
			steps = append(steps, at)
		}
	}
	slices.Sort(steps)
	return steps
}

// canReach reports whether a branch at step from can get to step to.
func (e *Execution) canReach(from, to string) bool {
	key := [2]string{from, to}
	o := &e.workflow.order
	o.canMu.Lock()
	hit, ok := o.canHit[key]
	o.canMu.Unlock()
	if ok {
		return hit
	}
	hit = e.canReachUncached(from, to)
	o.canMu.Lock()
	if o.canHit == nil {
		o.canHit = map[[2]string]bool{}
	}
	o.canHit[key] = hit
	o.canMu.Unlock()
	return hit
}

func (e *Execution) canReachUncached(from, to string) bool {
	seen := map[string]bool{}
	next := []string{from}
	for len(next) > 0 {
		name := next[0]
		next = next[1:]
		if name == to {
			return true
		}
		step, ok := e.workflow.GetStep(name)
		if !ok || seen[name] {
			continue
		}
		seen[name] = true
		next = append(next, step.successors()...)
	}
	return false
}

// stuckJoinError describes the joins that wait for branches that never come,
// or returns nil when no branch waits at a join.
func (e *Execution) stuckJoinError() error {
	states := e.state.GetBranchStates()
	for _, step := range e.workflow.Steps() {
		if step.Join == nil {
			continue
		}
		arrived := e.arrivedBranches(step)
		if len(arrived) == 0 {
			continue
		}
		var missing []string
		for _, id := range step.Join.Branches {
			if states[id] == nil || states[id].Stale {
				missing = append(missing, id)
			}
		}
		if len(missing) > 0 {
			return fmt.Errorf("join %q waits for branches that never started: %s", step.Name, strings.Join(missing, ", "))
		}
		// Branches that wait at other joins are what it cannot tell apart from
		// those that are coming.
		var elsewhere []string
		for _, other := range e.workflow.Steps() {
			if other.Join == nil || other.Name == step.Name {
				continue
			}
			if ids := e.arrivedBranches(other); len(ids) > 0 {
				elsewhere = append(elsewhere, fmt.Sprintf("%s at join %q", strings.Join(ids, ", "), other.Name))
			}
		}
		if len(elsewhere) > 0 {
			return fmt.Errorf("join %q cannot complete: only %s arrived and no other branch is left; %s wait and cannot be told from branches that come here: name the branches of every one of these joins", step.Name, strings.Join(arrived, ", "), strings.Join(elsewhere, "; "))
		}
		return fmt.Errorf("join %q cannot complete: only %s arrived and no other branch is left", step.Name, strings.Join(arrived, ", "))
	}
	return nil
}

// processJoinCompletion merges the state of the joined branches into one of
// the branches that arrived, which goes on after the join. The others end.
func (e *Execution) processJoinCompletion(ctx context.Context, step *Step, blocked bool) error {
	arrived := e.arrivedBranches(step)
	// A late branch comes from an earlier round and has the variables of it.
	continuing := arrived[0]
	if lateAt := e.state.lateJoins(arrived[0]); len(lateAt) > 0 {
		states := e.state.GetBranchStatesForJoins()
		i := slices.IndexFunc(arrived, func(id string) bool {
			if e.state.isLate(id) {
				return false
			}
			ancestors := ancestorsOf(id, states)
			return !slices.ContainsFunc(lateAt, func(name string) bool {
				other, _ := e.workflow.GetStep(name)
				return !couldCount(other, id, ancestors)
			})
		})
		if i > 0 {
			continuing = arrived[i]
		}
	}
	merged := e.mergeJoinedBranchState(step, arrived, blocked)
	before := e.state.GetBranchStates()
	variables := copyMap(before[continuing].Variables)
	if variables == nil {
		variables = map[string]any{}
	}
	for key, value := range merged {
		variables[key] = value
	}
	e.logger.Info("join completed", "step_name", step.Name, "arrived", arrived, "continuing_branch", continuing)

	specs, err := e.evaluateJoinNextSteps(ctx, step, variables)
	if err != nil {
		return fmt.Errorf("failed to evaluate next steps for join %q: %w", step.Name, err)
	}

	// The branches that go on are registered with the end of the ones that
	// waited, so that a checkpoint has either the join or what follows it.
	var (
		newBranches []*branch
		parent      string
		fresh       bool
	)
	if len(specs) == 1 && specs[0].Name == "" {
		// A single unnamed edge: the same branch goes on.
		newBranches = []*branch{e.createBranchWithVariables(continuing, specs[0].Step, variables)}
	} else {
		parent, fresh = continuing, true
		for _, spec := range specs {
			branchID := e.state.NewBranchID(continuing, spec.Name)
			newBranches = append(newBranches, e.createFreshBranch(branchID, spec.Step, spec.Variables))
		}
	}
	// Only a join with a Count can complete while a branch is on its way.
	late := e.lateBranches(step, blocked)
	err = e.registerBranches(startAfterJoin, parent, step.Name, arrived, fresh, func(s *executionState) {
		now := time.Now()
		for _, id := range arrived {
			if state, ok := s.branchStates[id]; ok {
				state.Status = ExecutionStatusCompleted
				state.EndTime = now
				if id == continuing {
					state.Variables = variables
				}
			}
		}
		// Branches that came too late for an earlier round can still be on
		// their way.
		if js := s.joinStates[step.Name]; js != nil {
			for _, id := range js.Late {
				state := s.branchStates[id]
				if state != nil && state.Status != ExecutionStatusCompleted && state.Status != ExecutionStatusFailed && !slices.Contains(late, id) {
					late = append(late, id)
				}
			}
		}
		if len(late) > 0 {
			s.setLateBranches(step.Name, late)
		} else {
			s.removeJoinState(step.Name)
		}
		s.markStaleBranches(step, specs)
	}, newBranches...)
	if err != nil {
		return fmt.Errorf("failed to generate branch ID for joined branch: %w", err)
	}
	for _, id := range arrived {
		if fresh || id != continuing {
			e.reportJoinedBranch(ctx, before[id])
		}
	}
	e.launchBranches(ctx, fresh, newBranches...)
	return nil
}

// lateBranches returns the branches that a completed join did not wait for:
// the named ones and what they started, or without names all that can still
// arrive.
func (e *Execution) lateBranches(step *Step, blocked bool) []string {
	if step.Join.Count == 0 {
		return nil
	}
	states := e.state.GetBranchStatesForJoins()
	coming := e.comingBranches(step, blocked, states)
	if len(step.Join.Branches) == 0 {
		return coming
	}
	// A branch that a named one started before the join went on is late too.
	return slices.DeleteFunc(coming, func(id string) bool {
		if slices.Contains(step.Join.Branches, id) {
			return false
		}
		for ancestor := range ancestorsOf(id, states) {
			if slices.Contains(step.Join.Branches, ancestor) {
				return false
			}
		}
		return true
	})
}

// mergeJoinedBranchState stores the variables of each joined branch under its
// mapped keys, or under the branch id when it has no mapping.
func (e *Execution) mergeJoinedBranchState(step *Step, arrived []string, blocked bool) map[string]any {
	states := e.state.GetBranchStates()
	view := e.newJoinView(step, states, blocked)
	there := view.there
	// source returns the variables that stand for id: its own, or when it did
	// not arrive, those of the branches it started that did. With several, the
	// variables of the branch itself come first, then those of the branches it
	// started in the order of their ids. A later one replaces an earlier one
	// where they share a name.
	source := func(id string) map[string]any {
		if !e.joinNamesBranch(step, id) {
			return states[id].Variables
		}
		from := view.arrivedFor(id)
		if len(from) == 0 {
			return states[id].Variables
		}
		if len(from) == 1 {
			return states[from[0]].Variables
		}
		vars := make(map[string]any)
		for _, f := range from {
			maps.Copy(vars, states[f].Variables)
		}
		return vars
	}

	joined := step.Join.Branches
	if len(joined) == 0 {
		for id := range states {
			// A branch that alone waited for others that ended is not one of them.
			if there(id) && (len(arrived) > 1 || id != arrived[0]) {
				joined = append(joined, id)
			}
		}
		slices.Sort(joined)
	}

	strip := e.newStateStripper(step, states)
	whole := func(id string) map[string]any {
		return copyMap(strip.state(source(id)))
	}

	merged := make(map[string]any)
	mapped := make(map[string]bool)
	for mappingKey, destination := range step.Join.BranchMappings {
		branchID, variableName := e.parseBranchMapping(mappingKey)
		if !there(branchID) || !slices.Contains(joined, branchID) {
			continue
		}
		mapped[branchID] = true
		if variableName == "" {
			setNestedField(merged, destination, whole(branchID))
		} else if value, exists := getNestedField(source(branchID), variableName); exists {
			setNestedField(merged, destination, value)
		}
	}
	for _, branchID := range joined {
		if there(branchID) && !mapped[branchID] {
			setNestedField(merged, branchID, whole(branchID))
		}
	}
	return merged
}

// stateStripper takes what a join in a loop stored in an earlier round out of
// the variables of a branch, before the join stores them again. Without it the
// state would double in each round.
type stateStripper struct {
	// keys are the keys under which the joins of the loop store all the
	// variables of a branch.
	keys []string
	// keep holds the keys of this join, and of those that run after it in a
	// round. The value says how often a key can lie inside what this join
	// stores: once for each join that writes it earlier in the same round.
	keep map[string]int
	// done has the result for a map, so that maps which several states share
	// are visited once and stay shared.
	done map[strippedMap]map[string]any
	// seen keeps the visited maps alive, as done knows them by their address.
	seen []map[string]any
}

type strippedMap struct {
	vars uintptr
	keep string
}

// newStateStripper returns nil for a join that is not in a loop.
func (e *Execution) newStateStripper(step *Step, states map[string]*BranchState) *stateStripper {
	inLoop := func(other *Step) bool {
		return slices.ContainsFunc(step.successors(), func(next string) bool { return e.canReach(next, other.Name) }) &&
			slices.ContainsFunc(other.successors(), func(next string) bool { return e.canReach(next, step.Name) })
	}
	if !inLoop(step) {
		return nil
	}
	keep := map[string]int{}
	listed, all := e.wholeStateKeys(step)
	for _, key := range listed {
		keep[key] = 0
	}
	known := map[string]bool{}
	earlier := map[string]bool{} // what the joins before this one in the round store
	var later []string
	for _, other := range e.workflow.Steps() {
		if other.Join == nil || other == step || !inLoop(other) {
			continue
		}
		keys, any := e.wholeStateKeys(other)
		if !runsBefore(e.workflow, other.Name, step.Name, nil) {
			later = append(later, keys...)
			continue
		}
		for _, key := range listed {
			if any && states[key] != nil || slices.Contains(keys, key) {
				keep[key]++
			}
		}
		for _, key := range keys {
			earlier[key] = true
		}
		if any {
			for id := range states {
				known[id] = true
			}
		}
	}
	for _, key := range later {
		if _, own := keep[key]; !own && !earlier[key] {
			keep[key] = 0
		}
	}
	if all {
		// Every branch that ended is stored side by side, so none has to be
		// inside another as well.
		for id := range states {
			keep[id] = 0
		}
	}
	maps.Copy(known, earlier)
	for key := range keep {
		known[key] = true
	}
	return &stateStripper{
		keys: slices.Sorted(maps.Keys(known)),
		keep: keep,
		done: map[strippedMap]map[string]any{},
	}
}

// runsBefore reports whether step can lead to target in the same round of the
// innermost loop that holds both. A round begins at the steps by which the loop
// is entered. within limits the steps to look at, and nil stands for all.
func runsBefore(wf *Workflow, step, target string, within map[string]bool) bool {
	next := map[string][]string{}
	previous := map[string][]string{}
	for _, s := range wf.Steps() {
		for _, to := range s.successors() {
			if within == nil || within[to] {
				next[s.Name] = append(next[s.Name], to)
				if within == nil || within[s.Name] {
					previous[to] = append(previous[to], s.Name)
				}
			}
		}
	}
	after, before := reachedFrom(target, next), reachedFrom(target, previous)
	loop := map[string]bool{}
	for name := range after {
		if before[name] {
			loop[name] = true
		}
	}
	if !loop[step] {
		return slices.ContainsFunc(next[step], func(name string) bool { return name == target || before[name] })
	}
	inner := maps.Clone(loop)
	delete(inner, wf.Start().Name)
	for _, s := range wf.Steps() {
		if !loop[s.Name] {
			for _, to := range s.successors() {
				delete(inner, to)
			}
		}
	}
	if !inner[target] || len(inner) == len(loop) {
		return false
	}
	return runsBefore(wf, step, target, inner)
}

// reachedFrom returns the steps to which edges lead from start. start is one of
// them only when it lies in a loop.
func reachedFrom(start string, edges map[string][]string) map[string]bool {
	seen := map[string]bool{}
	todo := slices.Clone(edges[start])
	for len(todo) > 0 {
		name := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		if !seen[name] {
			seen[name] = true
			todo = append(todo, edges[name]...)
		}
	}
	return seen
}

// wholeStateKeys returns the keys that a join lists and under which it stores
// all the variables of a branch. all is true for a join without Branches,
// which stores each other branch under its id.
func (e *Execution) wholeStateKeys(step *Step) (keys []string, all bool) {
	mapped := map[string]bool{}
	for mappingKey, destination := range step.Join.BranchMappings {
		id, variable := e.parseBranchMapping(mappingKey)
		mapped[id] = true
		if variable == "" {
			keys = append(keys, destination)
		}
	}
	for _, id := range step.Join.Branches {
		if !mapped[id] {
			keys = append(keys, id)
		}
	}
	return keys, len(step.Join.Branches) == 0
}

// state returns vars without the states of an earlier round. It does not
// change vars, and returns it as it is when there is nothing to take out.
func (s *stateStripper) state(vars map[string]any) map[string]any {
	if s == nil {
		return vars
	}
	return s.strip(vars, s.keep)
}

func (s *stateStripper) strip(vars map[string]any, keep map[string]int) map[string]any {
	id := strippedMap{reflect.ValueOf(vars).Pointer(), fmt.Sprint(keep)}
	if out, ok := s.done[id]; ok {
		return out
	}
	s.seen = append(s.seen, vars)
	out := vars
	replace := func(key string, value map[string]any) {
		if reflect.ValueOf(out).Pointer() == id.vars {
			out = copyMap(vars)
		}
		replaceNestedField(out, key, value)
	}
	for _, key := range s.keys {
		state, ok := storedState(out, key)
		if !ok {
			continue
		}
		inside := keep
		if left, own := keep[key]; own && left == 0 {
			replace(key, nil)
			continue
		} else if own {
			inside = maps.Clone(keep)
			inside[key]--
		}
		stripped := s.strip(state, inside)
		if reflect.ValueOf(stripped).Pointer() != reflect.ValueOf(state).Pointer() {
			replace(key, stripped)
		}
	}
	s.done[id] = out
	return out
}

func storedState(vars map[string]any, key string) (map[string]any, bool) {
	value, ok := getNestedField(vars, key)
	if !ok {
		return nil, false
	}
	state, ok := value.(map[string]any)
	return state, ok
}

// replaceNestedField replaces a field that exists, or removes it when value is
// nil. It copies the maps on the way, which other states can share.
func replaceNestedField(vars map[string]any, key string, value map[string]any) {
	parts := strings.Split(key, ".")
	for _, part := range parts[:len(parts)-1] {
		next, _ := vars[part].(map[string]any)
		next = copyMap(next)
		vars[part] = next
		vars = next
	}
	last := parts[len(parts)-1]
	if value == nil {
		delete(vars, last)
		return
	}
	vars[last] = value
}

// joinNamesBranch reports whether the join lists id, in its branches or in a
// branch mapping. Only a listed name stands for the branches it started.
func (e *Execution) joinNamesBranch(step *Step, id string) bool {
	if slices.Contains(step.Join.Branches, id) {
		return true
	}
	for key := range step.Join.BranchMappings {
		if name, _ := e.parseBranchMapping(key); name == id {
			return true
		}
	}
	return false
}

// parseBranchMapping parses a branch mapping key into branchID and optional variable name
// Examples: "pathA" -> ("pathA", ""), "pathA.result" -> ("pathA", "result")
func (e *Execution) parseBranchMapping(mappingKey string) (branchID, variableName string) {
	if !strings.Contains(mappingKey, ".") {
		return mappingKey, ""
	}

	parts := strings.SplitN(mappingKey, ".", 2)
	if len(parts) != 2 {
		return mappingKey, ""
	}

	return parts[0], parts[1]
}

// evaluateJoinNextSteps evaluates the next steps from a join step
func (e *Execution) evaluateJoinNextSteps(ctx context.Context, step *Step, mergedVariables map[string]any) ([]branchSpec, error) {
	edges := step.Next
	if len(edges) == 0 {
		return nil, nil // No outgoing edges means execution is complete
	}

	// Create a temporary branch state for condition evaluation
	branchOptions := e.branchOptions
	branchOptions.Variables = mergedVariables
	tempBranch := newBranch("temp", step, branchOptions)

	// Get the edge matching strategy for this step
	strategy := step.GetEdgeMatchingStrategy()

	// Evaluate conditions and collect matching edges
	var matchingEdges []*Edge
	for _, edge := range edges {
		if edge.Condition == "" {
			matchingEdges = append(matchingEdges, edge)
		} else {
			match, err := tempBranch.evaluateCondition(ctx, edge.Condition)
			if err != nil {
				return nil, fmt.Errorf("failed to evaluate condition %q in join step %q: %w",
					edge.Condition, step.Name, err)
			}
			if match {
				matchingEdges = append(matchingEdges, edge)
			}
		}

		// If using "first" strategy and we found a match, stop here
		if strategy == EdgeMatchingFirst && len(matchingEdges) > 0 {
			break
		}
	}

	// Create branch specs for each matching edge
	var specs []branchSpec
	for _, edge := range matchingEdges {
		nextStep, ok := e.workflow.GetStep(edge.Step)
		if !ok {
			return nil, fmt.Errorf("next step not found: %s", edge.Step)
		}
		specs = append(specs, branchSpec{
			Step:      nextStep,
			Variables: copyMap(mergedVariables),
			Name:      edge.BranchName,
		})
	}
	return specs, nil
}

// resetFailedBranches resets failed branches for resumption by finding the last successful step
func (e *Execution) resetFailedBranches() error {
	// Find failed branches and reset them
	for branchID, branchState := range e.state.GetBranchStates() {
		if branchState.Status == ExecutionStatusFailed {
			// Find the step that was running when it failed
			var currentStep *Step
			var ok bool

			if branchState.CurrentStep != "" {
				// Try to restart from the step that failed
				currentStep, ok = e.workflow.GetStep(branchState.CurrentStep)
				if !ok {
					// If the current step is not found, try to find a suitable restart point
					e.logger.Warn("failed step not found in workflow, attempting to find restart point",
						"branch_id", branchID, "failed_step", branchState.CurrentStep)
					currentStep = e.findRestartStep(branchState)
				}
			}

			if currentStep == nil {
				// If we can't find a restart point, start from the beginning
				e.logger.Warn("could not find restart point for failed branch, restarting from beginning",
					"branch_id", branchID)
				currentStep = e.workflow.Start()
			}

			// Reset branch state for resumption
			branchState.Status = ExecutionStatusPending
			branchState.ErrorMessage = ""
			branchState.CurrentStep = currentStep.Name

			// Recreate the execution branch
			e.addActiveBranch(branchID, e.createBranchWithVariables(branchID, currentStep, branchState.Variables))

			e.logger.Info("reset failed branch for resumption",
				"branch_id", branchID,
				"restart_step", currentStep.Name)
		}
	}

	return nil
}

// findRestartStep attempts to find a suitable step to restart from based on completed step outputs
func (e *Execution) findRestartStep(branchState *BranchState) *Step {
	// Find the last successfully completed step by checking step outputs
	var lastCompletedStep *Step

	for stepName := range branchState.StepOutputs {
		if step, ok := e.workflow.GetStep(stepName); ok {
			// This step completed successfully, it could be a restart point
			// Check if it has next steps
			if len(step.Next) > 0 {
				// Find the first next step that exists in the workflow
				for _, edge := range step.Next {
					if nextStep, exists := e.workflow.GetStep(edge.Step); exists {
						return nextStep
					}
				}
			}
			lastCompletedStep = step
		}
	}

	return lastCompletedStep
}

// createBranch creates a new branch using the options pattern
func (e *Execution) createBranch(id string, step *Step) *branch {
	opts := e.branchOptions
	opts.UpdatesChannel = e.branchSnapshots // Set the updates channel for this branch
	opts.ExecutionID = e.state.ID()
	return newBranch(id, step, opts)
}

// createBranchWithVariables creates a new branch with specific variables (used for branching)
func (e *Execution) createBranchWithVariables(id string, step *Step, variables map[string]any) *branch {
	return e.newBranchWith(id, step, variables, true)
}

// createFreshBranch creates a branch that starts now. An earlier branch of the
// same name left its wait and pause in the state, and they are not this one's.
func (e *Execution) createFreshBranch(id string, step *Step, variables map[string]any) *branch {
	return e.newBranchWith(id, step, variables, false)
}

func (e *Execution) newBranchWith(id string, step *Step, variables map[string]any, inherit bool) *branch {
	opts := e.branchOptions
	opts.Variables = variables              // Use provided variables instead of initial state
	opts.UpdatesChannel = e.branchSnapshots // Set the updates channel for this branch
	opts.ExecutionID = e.state.ID()
	// Carry the branch's pending wait state forward so declarative
	// WaitSignal steps can reuse the original deadline on replay.
	if ps, ok := e.state.GetBranchStates()[id]; inherit && ok && ps != nil {
		if ps.Wait != nil {
			waitCopy := *ps.Wait
			opts.InitialWait = &waitCopy
		}
		// Seed the runtime pause flag from the checkpoint. A paused
		// branch reconstructed from a checkpoint with PauseRequested=true
		// re-parks at its first step boundary until UnpauseBranch is
		// called.
		opts.InitialPauseRequested = ps.PauseRequested
		opts.InitialPauseReason = ps.PauseReason
	}
	return newBranch(id, step, opts)
}

// recordBranchProgress writes the step a branch is in, the variables it had
// when it entered it, and the outputs of the steps before it into the
// branch's state. It runs on the branch's own goroutine, which is the only
// one that touches those fields of the branch.
func (e *Execution) recordBranchProgress(branchID string) {
	p, ok := e.getActiveBranch(branchID)
	if !ok || p.progressStep == "" {
		return
	}
	outputs := make(map[string]any, len(p.unrecorded))
	for _, name := range p.unrecorded {
		outputs[name] = p.stepOutputs[name]
	}
	p.unrecorded = p.unrecorded[:0]
	e.state.UpdateBranchState(branchID, func(state *BranchState) {
		if state.CurrentStep != p.progressStep {
			// A wait or history of the step that was left is not the new step's.
			state.Wait = nil
		}
		if state.ActivityHistoryStep != p.progressStep {
			state.ActivityHistory = nil
			state.ActivityHistoryStep = ""
		}
		if p.progressSeq > state.progressSeq {
			state.progressSeq = p.progressSeq
		}
		state.CurrentStep = p.progressStep
		state.Variables = p.progressVars
		for name, output := range outputs {
			state.StepOutputs[name] = output
		}
	})
}

// executeActivity implements simple activity execution with logging and checkpointing
func (e *Execution) executeActivity(ctx context.Context, stepName, branchID string, activity Activity, params map[string]any, branchState *BranchLocalState) (any, error) {
	// If this branch is being replayed from a wait-unwind checkpoint, pass
	// the pending WaitState through so workflow.Wait can reuse the
	// original deadline instead of restarting the clock. Also seed
	// the activity history from the checkpointed BranchState — but
	// only if it is owned by the current step. A step mismatch means
	// the branch has advanced since the history was written (possibly
	// racing ahead of the orchestrator's clear), so we start fresh.
	var pendingWait *WaitState
	var historySeed map[string]any
	if ps, ok := e.state.GetBranchStates()[branchID]; ok && ps != nil {
		if ps.Wait != nil {
			waitCopy := *ps.Wait
			pendingWait = &waitCopy
		}
		if ps.ActivityHistoryStep == stepName {
			historySeed = copyMap(ps.ActivityHistory)
		}
	}

	// Build the activity history with a commit callback that
	// persists each mutation into BranchState. Writing through
	// UpdateBranchState keeps the history durable across wait-unwind
	// replays — if the activity records a value and then unwinds,
	// the checkpoint captures the value so the replay can read it.
	// The commit also updates ActivityHistoryStep so the scope check
	// above matches on subsequent replays of the same step.
	history := newHistory(historySeed, func(snapshot map[string]any) {
		e.state.UpdateBranchState(branchID, func(state *BranchState) {
			state.ActivityHistory = snapshot
			state.ActivityHistoryStep = stepName
		})
	})

	// Create enhanced WorkflowContext with direct state access
	workflowCtx := NewContext(ctx, ExecutionContextOptions{
		BranchLocalState: branchState,
		Logger:           e.logger,
		Compiler:         e.compiler,
		BranchID:         branchID,
		StepName:         stepName,
		ExecutionID:      e.state.ID(),
		SignalStore:      e.signalStore,
		PendingWait:      pendingWait,
		ActivityHistory:  history,
	})

	// Inject progress reporter if step progress tracking is configured
	if e.stepProgressTracker != nil {
		workflowCtx.progressReporter = func(detail ProgressDetail) {
			e.stepProgressTracker.reportProgress(ctx, stepName, branchID, detail)
		}
	}

	// Trigger activity start callback
	startTime := time.Now()
	activityEvent := &ActivityExecutionEvent{
		ExecutionID:  e.state.ID(),
		WorkflowName: e.workflow.Name(),
		BranchID:     branchID,
		StepName:     stepName,
		ActivityName: activity.Name(),
		Parameters:   copyMap(params),
		StartTime:    startTime,
	}
	e.executionCallbacks.BeforeActivityExecution(workflowCtx, activityEvent)

	// Execute the activity with the enhanced WorkflowContext
	result, err := activity.Execute(workflowCtx, params)
	endTime := time.Now()
	duration := endTime.Sub(startTime)

	// Wait-unwind is a suspension, not a failure. Skip activity logging
	// and checkpointing on the unwind branch: the orchestrator will emit a
	// single authoritative checkpoint from processBranchSnapshot when the
	// waitRequest snapshot is processed, and the activity logger should
	// not see the unwind as an error entry. The AfterActivityExecution
	// callback is also skipped so consumers don't observe a dangling
	// half-completed activity — the activity will be replayed in full on
	// resume and the callback pair will fire then. Return the sentinel
	// unchanged so branch.Run can detect and park the branch.
	if isWaitUnwind(err) {
		return nil, err
	}

	// Update activity event with results
	activityEvent.Result = result
	activityEvent.EndTime = endTime
	activityEvent.Duration = duration
	activityEvent.Error = err
	e.executionCallbacks.AfterActivityExecution(workflowCtx, activityEvent)

	// Log the activity
	logEntry := &ActivityLogEntry{
		ExecutionID: e.state.ID(),
		StepName:    stepName,
		BranchID:    branchID,
		Activity:    activity.Name(),
		Parameters:  params,
		Result:      result,
		StartTime:   startTime,
		Duration:    duration.Seconds(),
	}

	if err != nil {
		logEntry.Error = err.Error()
	}

	e.mutex.Lock()
	defer e.mutex.Unlock()

	// Log activity execution
	if logErr := e.activityLogger.LogActivity(ctx, logEntry); logErr != nil {
		e.logger.Error("failed to log activity", "error", logErr)
		return nil, logErr
	}

	// Checkpoint after activity execution. The branch's own record is
	// brought up to the step it is in, with the variables it had when it
	// began that step: a resume then repeats this activity, never skips it.
	e.recordBranchProgress(branchID)
	if checkpointErr := e.saveCheckpoint(ctx); checkpointErr != nil {
		e.logger.Error("failed to save checkpoint", "error", checkpointErr)
		return nil, checkpointErr
	}

	return result, err
}
