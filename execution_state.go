package workflow

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// EachState is the progress of one pass of a step with an Each block. It is
// replaced as a whole and never changed.
type EachState struct {
	// Step is the name of the step.
	Step string `json:"step"`
	// Items are the items as the pass began with them, as JSON. It is empty
	// when JSON cannot hold them.
	Items json.RawMessage `json:"items,omitempty"`
	// Results holds the result of each item that finished, in order.
	Results []any `json:"results"`
}

// BranchState tracks the state of an execution branch. This struct is designed to
// be fully JSON serializable.
type BranchState struct {
	// progressSeq is the newest move of the branch that was recorded. It is
	// not saved: a resumed branch counts again from zero.
	progressSeq int
	ID          string `json:"id"`
	// ParentID is the branch that started this one, empty for the first
	// branch and in checkpoints from before the field existed.
	ParentID string `json:"parent_id,omitempty"`
	// Start numbers the start of this branch. A branch that goes on keeps its
	// number; a name that starts again gets a new one. Zero means it is not
	// known, as in checkpoints from before the field existed: nothing is then
	// taken to have been started by this branch.
	Start int `json:"start,omitempty"`
	// ParentStart is the Start of the parent when this branch began.
	ParentStart int `json:"parent_start,omitempty"`
	// Origins maps the ids that a join names to the Start of the ancestor of
	// this branch that had the id. A branch belongs to a named branch only
	// while Origins holds the current Start of that name, so a name that
	// started again does not own what an earlier start began.
	Origins map[string]int `json:"origins,omitempty"`
	// Forks maps the Start of each ancestor of this branch to the step at
	// which that ancestor started the branch of this lineage. It is empty in
	// checkpoints from before the field existed, and what needs it then goes
	// without.
	Forks        map[int]string  `json:"forks,omitempty"`
	Status       ExecutionStatus `json:"status"`
	CurrentStep  string          `json:"current_step"`
	StartTime    time.Time       `json:"start_time,omitzero"`
	EndTime      time.Time       `json:"end_time,omitzero"`
	ErrorMessage string          `json:"error_message,omitempty"`
	StepOutputs  map[string]any  `json:"step_outputs"`
	Variables    map[string]any  `json:"variables"`
	// Joined says which of the Variables hold what a join in a loop stored.
	// The next round then leaves it out of what it stores. It is empty in
	// checkpoints from before the field existed.
	Joined map[string]*JoinedState `json:"joined,omitempty"`
	// Wait is populated when the branch is hard-suspended on a durable
	// wait (signal-wait or durable sleep). nil otherwise.
	Wait *WaitState `json:"wait,omitempty"`
	// PauseRequested marks a branch as paused by an explicit pause
	// trigger — either an external PauseBranch call or a declarative
	// Pause step. A branch with PauseRequested=true will re-park at its
	// next step boundary after construction; UnpauseBranch must clear
	// the flag before the branch can advance.
	PauseRequested bool `json:"pause_requested,omitempty"`
	// PauseReason is an optional human-readable note describing why
	// the branch was paused. Set by the PauseBranch caller or by a
	// PauseConfig.Reason on a declarative Pause step.
	PauseReason string `json:"pause_reason,omitempty"`
	// ActivityHistory is the persisted cache for the currently
	// executing activity. It survives wait-unwind replays so
	// activities can cache expensive work across suspensions via
	// [Context.History] + [History.RecordOrReplay]. Cleared
	// when the step advances past the activity so there is no
	// cross-step leakage.
	ActivityHistory map[string]any `json:"activity_history,omitempty"`
	// ActivityHistoryStep records which step's activity owns the
	// current ActivityHistory map. executeActivity uses it to scope
	// history access to a single step: if the branch has raced ahead to
	// a new step before the orchestrator cleared the prior step's
	// history, the mismatch discards the stale entries so they do not
	// leak into the next activity.
	ActivityHistoryStep string `json:"activity_history_step,omitempty"`
	// Each is how far the branch got in a step with an Each block. It is nil
	// in any other step, and in checkpoints from before the field existed:
	// such a step begins with its first item.
	Each *EachState `json:"each,omitempty"`
	// Stale marks a completed branch of an earlier round of a loop: the
	// step that started it ran again and did not start it this time. Joins
	// do not count it.
	Stale bool `json:"stale,omitempty"`
}

// leaveStep drops what belongs to one pass of the step that the branch leaves:
// no wait, history or item reaches the next pass.
func (s *BranchState) leaveStep() {
	s.Wait = nil
	s.ActivityHistory = nil
	s.ActivityHistoryStep = ""
	s.Each = nil
}

// JoinState tracks a branch waiting at a join step
type JoinState struct {
	StepName        string      `json:"step_name"`
	WaitingBranchID string      `json:"waiting_branch_id"` // The branch that arrived last
	Config          *JoinConfig `json:"config"`
	CreatedAt       time.Time   `json:"created_at"`
	// Late names the branches that a join with a Count did not wait for. A
	// branch in it ends when it arrives, so the steps after the join run once.
	Late []string `json:"late,omitempty"`
}

// Copy returns a shallow copy of the branch state.
func (p *BranchState) Copy() *BranchState {
	var wait *WaitState
	if p.Wait != nil {
		waitCopy := *p.Wait
		wait = &waitCopy
	}
	return &BranchState{
		ID:                  p.ID,
		ParentID:            p.ParentID,
		Start:               p.Start,
		ParentStart:         p.ParentStart,
		Origins:             maps.Clone(p.Origins),
		Forks:               maps.Clone(p.Forks),
		progressSeq:         p.progressSeq,
		Status:              p.Status,
		CurrentStep:         p.CurrentStep,
		StartTime:           p.StartTime,
		EndTime:             p.EndTime,
		ErrorMessage:        p.ErrorMessage,
		StepOutputs:         copyMap(p.StepOutputs),
		Variables:           copyMap(p.Variables),
		Joined:              maps.Clone(p.Joined),
		Wait:                wait,
		PauseRequested:      p.PauseRequested,
		PauseReason:         p.PauseReason,
		ActivityHistory:     copyMap(p.ActivityHistory),
		ActivityHistoryStep: p.ActivityHistoryStep,
		Each:                p.Each,
		Stale:               p.Stale,
	}
}

// executionState consolidates all execution state into a single structure. All
// data here is serializable for checkpointing.
type executionState struct {
	executionID  string
	workflowName string
	status       ExecutionStatus
	startTime    time.Time
	endTime      time.Time
	err          string
	inputs       map[string]any
	outputs      map[string]any
	pathCounter  int
	// startCounter numbers the starts of branches (see BranchState.Start).
	startCounter int
	// originNames are the ids that a join of the workflow names. Branches
	// record the Start of their ancestors that have one of them.
	originNames  map[string]bool
	branchStates map[string]*BranchState
	joinStates   map[string]*JoinState // stepName -> JoinState
	mutex        sync.RWMutex
}

// newExecutionState creates a new unified execution state
func newExecutionState(executionID, workflowName string, inputs map[string]any) *executionState {
	return &executionState{
		executionID:  executionID,
		workflowName: workflowName,
		status:       ExecutionStatusPending,
		inputs:       copyMap(inputs),
		outputs:      map[string]any{},
		branchStates: map[string]*BranchState{},
		joinStates:   map[string]*JoinState{},
	}
}

// ID returns the execution ID
func (s *executionState) ID() string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return s.executionID
}

// SetID sets the execution ID
func (s *executionState) SetID(id string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.executionID = id
}

// GetStatus returns the current execution status
func (s *executionState) GetStatus() ExecutionStatus {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return s.status
}

// SetStatus updates the execution status
func (s *executionState) SetStatus(status ExecutionStatus) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.status = status
	if status != ExecutionStatusFailed {
		s.err = ""
	}
}

// SetError sets the execution error
func (s *executionState) SetError(err error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if err != nil {
		s.err = err.Error()
		s.status = ExecutionStatusFailed
	} else {
		s.err = ""
	}
}

// GetError returns the current execution error
func (s *executionState) GetError() error {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	if s.err == "" {
		return nil
	}
	return errors.New(s.err)
}

// SetTiming updates the execution timing
func (s *executionState) SetTiming(startTime, endTime time.Time) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.startTime = startTime
	s.endTime = endTime
}

func (s *executionState) SetFinished(status ExecutionStatus, endTime time.Time, err error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.status = status
	s.endTime = endTime
	if err != nil {
		s.err = err.Error()
	} else {
		s.err = ""
	}
}

// NextBranchID generates a new unique branch ID
func (s *executionState) NextBranchID(baseID string) string {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.pathCounter++
	return baseID + "-" + fmt.Sprintf("%d", s.pathCounter)
}

// GenerateBranchID creates a branch ID, using branchName if provided, otherwise
// generating a sequential ID. A name that a branch that has not completed
// holds is refused.
func (s *executionState) GenerateBranchID(parentID, branchName string) (string, error) {
	branchID := s.NewBranchID(parentID, branchName)
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	if err := s.nameFree(branchID, branchName); err != nil {
		return "", err
	}
	return branchID, nil
}

// NewBranchID returns the ID of a branch: its name if it has one, otherwise a
// sequential ID. It changes no branch. The name is checked when the branch is
// registered, at which time the branch that started it has ended.
func (s *executionState) NewBranchID(parentID, branchName string) string {
	if branchName != "" {
		return branchName
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.pathCounter++
	return parentID + "-" + fmt.Sprintf("%d", s.pathCounter)
}

// nameFree reports an error if a named branch is taken. A loop can start a
// named branch again once it has completed: the new one takes nothing over
// from it.
func (s *executionState) nameFree(branchID, branchName string) error {
	if state, exists := s.branchStates[branchID]; branchName != "" && exists && state.Status != ExecutionStatusCompleted {
		return fmt.Errorf("duplicate branch name: %q", branchName)
	}
	return nil
}

// apply runs fn with the state locked, so that everything fn changes becomes
// visible at once, to a checkpoint too.
func (s *executionState) apply(fn func(s *executionState)) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	fn(s)
}

// SetBranchState sets or updates a branch state
func (s *executionState) SetBranchState(branchID string, state *BranchState) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.branchStates[branchID] = state.Copy()
}

// GetBranchState retrieves a branch state
func (s *executionState) GetBranchStates() map[string]*BranchState {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return copyBranchStates(s.branchStates)
}

// GetBranchStatesForJoins returns a snapshot of the branches that has what a
// join check reads and leaves out the variables and step outputs, which are
// the bulk of a state. It holds no map of the live state.
func (s *executionState) GetBranchStatesForJoins() map[string]*BranchState {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	out := make(map[string]*BranchState, len(s.branchStates))
	for id, b := range s.branchStates {
		out[id] = &BranchState{
			ID:          b.ID,
			ParentID:    b.ParentID,
			Start:       b.Start,
			ParentStart: b.ParentStart,
			Origins:     maps.Clone(b.Origins),
			Forks:       maps.Clone(b.Forks),
			Status:      b.Status,
			CurrentStep: b.CurrentStep,
			Stale:       b.Stale,
		}
	}
	return out
}

// UpdateBranchState applies an update function to a branch state
func (s *executionState) UpdateBranchState(branchID string, updateFn func(*BranchState)) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if state, exists := s.branchStates[branchID]; exists {
		updateFn(state)
	}
}

// GetInputs creates a shallow copy of the inputs
func (s *executionState) GetInputs() map[string]any {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return copyMap(s.inputs)
}

// SetOutput sets an output value
func (s *executionState) SetOutput(key string, value any) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.outputs[key] = value
}

// GetOutput retrieves an output value
func (s *executionState) GetOutputs() map[string]any {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return copyMap(s.outputs)
}

// GetStartTime returns the execution start time
func (s *executionState) GetStartTime() time.Time {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return s.startTime
}

// GetEndTime returns the execution end time
func (s *executionState) GetEndTime() time.Time {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return s.endTime
}

// GetFailedBranchIDs returns a list of branch IDs that have failed
func (s *executionState) GetFailedBranchIDs() []string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	var failedIDs []string
	for branchID, branchState := range s.branchStates {
		if branchState.Status == ExecutionStatusFailed {
			failedIDs = append(failedIDs, branchID)
		}
	}
	return failedIDs
}

// GetWaitingBranchIDs returns a list of branch IDs that are waiting at joins.
// This reflects Status == Waiting, which the engine uses exclusively for
// join-in-progress. Hard-suspended branches have Status == Suspended and are
// reported by GetSuspendedBranchIDs.
func (s *executionState) GetWaitingBranchIDs() []string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	var waitingIDs []string
	for branchID, branchState := range s.branchStates {
		if branchState.Status == ExecutionStatusWaiting {
			waitingIDs = append(waitingIDs, branchID)
		}
	}
	return waitingIDs
}

// GetSuspendedBranchIDs returns a list of branch IDs that are hard-suspended
// on a durable wait (signal-wait or sleep). These branches have exited their
// goroutine and only live in the checkpoint.
func (s *executionState) GetSuspendedBranchIDs() []string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	var suspendedIDs []string
	for branchID, branchState := range s.branchStates {
		if branchState.Status == ExecutionStatusSuspended {
			suspendedIDs = append(suspendedIDs, branchID)
		}
	}
	return suspendedIDs
}

// GetPausedBranchIDs returns a list of branch IDs that are currently paused.
// Paused branches have exited their goroutine and only live in the checkpoint;
// an external UnpauseBranch call is required before the branch can advance.
func (s *executionState) GetPausedBranchIDs() []string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	var pausedIDs []string
	for branchID, branchState := range s.branchStates {
		if branchState.Status == ExecutionStatusPaused {
			pausedIDs = append(pausedIDs, branchID)
		}
	}
	return pausedIDs
}

// AddBranchToJoin adds a branch to a join step
func (s *executionState) AddBranchToJoin(stepName, branchID string, config *JoinConfig, variables, stepOutputs map[string]any) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.addBranchToJoin(stepName, branchID, config)
}

func (s *executionState) addBranchToJoin(stepName, branchID string, config *JoinConfig) {
	// Create join state if it doesn't exist
	if s.joinStates[stepName] == nil {
		s.joinStates[stepName] = &JoinState{
			StepName:        stepName,
			WaitingBranchID: branchID,
			Config:          config,
			CreatedAt:       time.Now(),
		}
	} else {
		// Update the existing join state with the new branch ID
		s.joinStates[stepName].WaitingBranchID = branchID
	}
}

// MarkStaleBranches marks the completed branches that an earlier run of step
// started and this one, which starts the given branches, did not.
func (s *executionState) MarkStaleBranches(step *Step, started []branchSpec) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.markStaleBranches(step, started)
}

func (s *executionState) markStaleBranches(step *Step, started []branchSpec) {
	for _, edge := range step.Next {
		state := s.branchStates[edge.BranchName]
		if edge.BranchName == "" || state == nil || state.Status != ExecutionStatusCompleted {
			continue
		}
		if !slices.ContainsFunc(started, func(b branchSpec) bool { return b.Name == edge.BranchName }) {
			state.Stale = true
		}
	}
}

// SetLateBranches records the branches that a completed join did not wait for.
func (s *executionState) SetLateBranches(stepName string, late []string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.setLateBranches(stepName, late)
}

// isLate reports whether a join went on without the branch, which can still
// arrive there.
func (s *executionState) isLate(branchID string) bool {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	for _, js := range s.joinStates {
		if slices.Contains(js.Late, branchID) {
			return true
		}
	}
	return false
}

// lateJoins returns the names of the joins that went on without the branch.
func (s *executionState) lateJoins(branchID string) []string {
	s.mutex.RLock()
	defer s.mutex.RUnlock()
	var names []string
	for name, js := range s.joinStates {
		if slices.Contains(js.Late, branchID) {
			names = append(names, name)
		}
	}
	return names
}

func (s *executionState) setLateBranches(stepName string, late []string) {
	if joinState := s.joinStates[stepName]; joinState != nil {
		joinState.WaitingBranchID = ""
		joinState.Late = late
	}
}

// GetJoinState returns a copy of the join state for a step
func (s *executionState) GetJoinState(stepName string) *JoinState {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	if joinState := s.joinStates[stepName]; joinState != nil {
		return &JoinState{
			StepName:        joinState.StepName,
			WaitingBranchID: joinState.WaitingBranchID,
			Config:          joinState.Config,
			CreatedAt:       joinState.CreatedAt,
			Late:            joinState.Late,
		}
	}
	return nil
}

// RemoveJoinState removes a join state after it has been processed
func (s *executionState) RemoveJoinState(stepName string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.removeJoinState(stepName)
}

func (s *executionState) removeJoinState(stepName string) {
	delete(s.joinStates, stepName)
}

// GetAllJoinStates returns all join states
func (s *executionState) GetAllJoinStates() map[string]*JoinState {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	result := make(map[string]*JoinState)
	for stepName, joinState := range s.joinStates {
		result[stepName] = &JoinState{
			StepName:        joinState.StepName,
			WaitingBranchID: joinState.WaitingBranchID,
			Config:          joinState.Config,
			CreatedAt:       joinState.CreatedAt,
			Late:            joinState.Late,
		}
	}
	return result
}

// ToCheckpoint converts the execution state to a checkpoint
func (s *executionState) ToCheckpoint() *Checkpoint {
	s.mutex.RLock()
	defer s.mutex.RUnlock()

	return &Checkpoint{
		SchemaVersion: CheckpointSchemaVersion,
		ID:            s.executionID + "-" + fmt.Sprintf("%d", time.Now().UnixNano()),
		ExecutionID:   s.executionID,
		WorkflowName:  s.workflowName,
		Status:        s.status,
		Inputs:        copyMap(s.inputs),
		Outputs:       copyMap(s.outputs),
		Variables:     map[string]any{}, // Variables are now per-branch, so global variables are empty
		BranchStates:  copyBranchStates(s.branchStates),
		JoinStates:    copyJoinStates(s.joinStates),
		BranchCounter: s.pathCounter,
		StartCounter:  s.startCounter,
		StartTime:     s.startTime,
		EndTime:       s.endTime,
		CheckpointAt:  time.Now(),
		Error:         s.err,
	}
}

// FromCheckpoint restores execution state from a checkpoint
func (s *executionState) FromCheckpoint(checkpoint *Checkpoint) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.executionID = checkpoint.ExecutionID
	s.workflowName = checkpoint.WorkflowName
	s.status = checkpoint.Status
	s.inputs = copyMap(checkpoint.Inputs)
	s.outputs = copyMap(checkpoint.Outputs)
	s.branchStates = copyBranchStates(checkpoint.BranchStates)

	// Handle backward compatibility for checkpoints without JoinStates
	if checkpoint.JoinStates != nil {
		s.joinStates = copyJoinStates(checkpoint.JoinStates)
	} else {
		s.joinStates = make(map[string]*JoinState)
	}

	s.pathCounter = checkpoint.BranchCounter
	s.startCounter = checkpoint.StartCounter
	// A checkpoint from before the start numbers has branches without one.
	// They get one in a fixed order, a parent before its children, so that the
	// forks after the load know their parent. The children learn their parent
	// and their origins from the ids that the checkpoint holds.
	var unnumbered []string
	depth := map[string]int{}
	for id, b := range s.branchStates {
		if b.Start != 0 {
			continue
		}
		unnumbered = append(unnumbered, id)
		seen := map[string]bool{id: true}
		for p := b.ParentID; p != "" && !seen[p] && s.branchStates[p] != nil; p = s.branchStates[p].ParentID {
			seen[p] = true
			depth[id]++
		}
	}
	slices.SortFunc(unnumbered, func(a, b string) int {
		return cmp.Or(cmp.Compare(depth[a], depth[b]), cmp.Compare(a, b))
	})
	for _, id := range unnumbered {
		s.startCounter++
		s.branchStates[id].Start = s.startCounter
	}
	for _, id := range unnumbered {
		b := s.branchStates[id]
		seen := map[string]bool{id: true}
		for p := b.ParentID; p != "" && !seen[p]; {
			seen[p] = true
			parent := s.branchStates[p]
			if parent == nil {
				break
			}
			if b.ParentStart == 0 {
				b.ParentStart = parent.Start
			}
			if b.Origins == nil {
				b.Origins = map[string]int{}
			}
			if _, ok := b.Origins[p]; !ok {
				b.Origins[p] = parent.Start
			}
			p = parent.ParentID
		}
	}
	s.startTime = checkpoint.StartTime
	s.endTime = checkpoint.EndTime
	s.err = checkpoint.Error
}

// copyMap creates a deep copy of a map
func copyMap(m map[string]any) map[string]any {
	copy := make(map[string]any, len(m))
	for k, v := range m {
		copy[k] = v
	}
	return copy
}

// copyBranchStates creates a deep copy of a branch states map
func copyBranchStates(m map[string]*BranchState) map[string]*BranchState {
	copy := make(map[string]*BranchState, len(m))
	for k, v := range m {
		copy[k] = v.Copy()
	}
	return copy
}

// copyJoinStates creates a deep copy of a join states map
func copyJoinStates(m map[string]*JoinState) map[string]*JoinState {
	copy := make(map[string]*JoinState, len(m))
	for k, v := range m {
		copy[k] = &JoinState{
			StepName:        v.StepName,
			WaitingBranchID: v.WaitingBranchID,
			Config:          v.Config,
			CreatedAt:       v.CreatedAt,
			Late:            v.Late,
		}
	}
	return copy
}

// getNestedField retrieves a nested field from a map using dot notation
// e.g., "user.profile.name" -> map["user"]["profile"]["name"]
func getNestedField(data map[string]any, branch string) (any, bool) {
	if branch == "" {
		return nil, false
	}

	// Handle simple case with no dots
	if !strings.Contains(branch, ".") {
		value, exists := data[branch]
		return value, exists
	}

	// Split branch by dots and traverse
	parts := strings.Split(branch, ".")
	current := data

	for i, part := range parts {
		if part == "" {
			return nil, false // Empty part in branch
		}

		value, exists := current[part]
		if !exists {
			return nil, false
		}

		// If this is the last part, return the value
		if i == len(parts)-1 {
			return value, true
		}

		// Otherwise, expect the value to be a map and continue traversing
		if nextMap, ok := value.(map[string]any); ok {
			current = nextMap
		} else {
			return nil, false // Path leads to non-map value before the end
		}
	}

	return nil, false
}

// setNestedField sets a nested field in a map using dot notation
// e.g., "user.profile.name" -> map["user"]["profile"]["name"] = value
// Creates intermediate maps as needed
func setNestedField(data map[string]any, branch string, value any) {
	if branch == "" {
		return
	}

	// Handle simple case with no dots
	if !strings.Contains(branch, ".") {
		data[branch] = value
		return
	}

	// Split branch by dots and traverse, creating maps as needed
	parts := strings.Split(branch, ".")
	current := data

	for i, part := range parts {
		if part == "" {
			return // Empty part in branch
		}

		// If this is the last part, set the value
		if i == len(parts)-1 {
			current[part] = value
			return
		}

		// Otherwise, ensure the next level exists as a map
		if existing, exists := current[part]; exists {
			if nextMap, ok := existing.(map[string]any); ok {
				current = nextMap
			} else {
				// Existing value is not a map, replace it with a map
				newMap := make(map[string]any)
				current[part] = newMap
				current = newMap
			}
		} else {
			// Create new map for this level
			newMap := make(map[string]any)
			current[part] = newMap
			current = newMap
		}
	}
}
