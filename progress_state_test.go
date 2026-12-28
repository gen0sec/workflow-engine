package workflow

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// progressRig is an execution with one running branch "main" whose state is
// set by the caller.
func progressRig(t *testing.T, state *BranchState, next string) (*Execution, *branch) {
	t.Helper()
	wf, err := New(Options{Name: "progress", Steps: []*Step{
		{Name: "w", Activity: "mark", Next: []*Edge{{Step: "n"}}},
		{Name: "n", Activity: "mark"},
	}})
	require.NoError(t, err)
	exec, err := NewExecution(wf, crashRegistry(), WithScriptCompiler(newTestCompiler()))
	require.NoError(t, err)
	step, _ := wf.GetStep(next)
	br := newBranch("main", step, exec.branchOptions)
	exec.addActiveBranch("main", br)
	state.ID = "main"
	state.StepOutputs = map[string]any{}
	exec.state.SetBranchState("main", state)
	return exec, br
}

func mainState(e *Execution) *BranchState { return e.state.GetBranchStates()["main"] }

func TestProgressOfALaterStepDropsTheWaitOfAnEarlierOne(t *testing.T) {
	wait := &WaitState{Kind: WaitKindSignal, Topic: "t", WakeAt: time.Now().Add(-time.Minute)}
	e, br := progressRig(t, &BranchState{Status: ExecutionStatusRunning, CurrentStep: "w", Wait: wait,
		ActivityHistory: map[string]any{"k": 1}, ActivityHistoryStep: "w"}, "n")
	br.markProgress()
	e.recordBranchProgress("main")
	s := mainState(e)
	require.Equal(t, "n", s.CurrentStep)
	require.True(t, s.Wait == nil, "wait of step w kept for step n")
	require.Equal(t, "", s.ActivityHistoryStep)
	require.Empty(t, s.ActivityHistory)
}

func TestProgressKeepsTheWaitOfTheStepThatIsRunning(t *testing.T) {
	wait := &WaitState{Kind: WaitKindSignal, Topic: "t", WakeAt: time.Now().Add(time.Hour)}
	e, br := progressRig(t, &BranchState{Status: ExecutionStatusRunning, CurrentStep: "w", Wait: wait,
		ActivityHistory: map[string]any{"k": 1}, ActivityHistoryStep: "w"}, "w")
	br.markProgress()
	e.recordBranchProgress("main")
	s := mainState(e)
	require.True(t, s.Wait != nil)
	require.Equal(t, "w", s.ActivityHistoryStep)
}

func TestAMoveThatFinishesNoStepDropsTheWaitEvenToTheSameStep(t *testing.T) {
	wait := &WaitState{Kind: WaitKindSignal, Topic: "t", WakeAt: time.Now().Add(-time.Minute)}
	e, _ := progressRig(t, &BranchState{Status: ExecutionStatusRunning, CurrentStep: "w", Wait: wait}, "w")
	err := e.processBranchSnapshot(context.Background(), branchSnapshot{
		BranchID: "main", Status: ExecutionStatusRunning, NextStep: "w", Advance: true, Seq: 1,
		Variables: map[string]any{},
	})
	require.NoError(t, err)
	require.True(t, mainState(e).Wait == nil, "wait kept after a move to the same step")
}

func TestALateSnapshotNeverMovesTheStepBack(t *testing.T) {
	e, br := progressRig(t, &BranchState{Status: ExecutionStatusRunning, CurrentStep: "w"}, "n")
	br.markProgress()
	br.progressVars = map[string]any{"v": "new"}
	e.recordBranchProgress("main")

	for _, snap := range []branchSnapshot{
		{BranchID: "main", Status: ExecutionStatusRunning, StepName: "w", NextStep: "w", Variables: map[string]any{"v": "old"}},
		{BranchID: "main", Status: ExecutionStatusRunning, NextStep: "w", Advance: true, Variables: map[string]any{"v": "old"}},
	} {
		require.NoError(t, e.processBranchSnapshot(context.Background(), snap))
		s := mainState(e)
		require.Equal(t, "n", s.CurrentStep)
		require.Equal(t, "new", s.Variables["v"])
	}
}

// A checkpoint saved while the step after a timed out wait runs must not
// carry the wait: a resume would give the new step the old deadline.
func TestACheckpointAfterAWaitTimedOutHasNoWait(t *testing.T) {
	wf, err := New(Options{Name: "timeout", Steps: []*Step{
		{Name: "wait", WaitSignal: &WaitSignalConfig{Topic: "nobody", Timeout: 10 * time.Millisecond, OnTimeout: "late"}},
		{Name: "late", Activity: "mark", Parameters: map[string]any{"text": "late"}, Next: []*Edge{{Step: "tail"}}},
		{Name: "tail", Activity: "mark", Parameters: map[string]any{"text": "tail"}},
	}})
	require.NoError(t, err)
	rig := &crashRig{}
	signals := NewMemorySignalStore()
	run := func(resume bool) *ExecutionResult {
		exec, err := NewExecution(wf, crashRegistry(), WithCheckpointer(rig), WithActivityLogger(rig), WithSignalStore(signals), WithExecutionID("crashed"))
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		var opts []ExecuteOption
		if resume {
			opts = append(opts, ResumeFrom("crashed"))
		}
		res, err := exec.Execute(ctx, opts...)
		require.NoError(t, err)
		return res
	}
	require.Equal(t, ExecutionStatusSuspended, run(false).Status)
	time.Sleep(30 * time.Millisecond)
	rig.resume = len(rig.cps) - 1
	first := len(rig.cps)
	require.Equal(t, ExecutionStatusCompleted, run(true).Status)

	// A checkpoint saved once the timeout route ran must not name the wait
	// step: a resume would wait there again, and a signal sent in the
	// meantime would run the route and the signal's path both.
	routed := 0
	for i := first; i < len(rig.cps); i++ {
		var cp Checkpoint
		require.NoError(t, json.Unmarshal(rig.cps[i], &cp))
		main := cp.BranchStates["main"]
		if main.CurrentStep != "wait" {
			require.True(t, main.Wait == nil, "checkpoint %d at step %q keeps the wait", i, main.CurrentStep)
		}
		if slices.Contains(rig.done[:rig.seen[i]], "late=late") {
			routed++
			require.True(t, main.CurrentStep != "wait", "checkpoint %d is after the route ran but names the wait step", i)
		}
	}
	require.True(t, routed > 0)
}

// The variables of a branch and what joins stored in them are of one moment.
func TestTheProgressOfABranchSaysWhatJoinsStored(t *testing.T) {
	e, p := progressRig(t, &BranchState{
		Status: ExecutionStatusRunning, CurrentStep: "n", StepOutputs: map[string]any{},
		Joined: map[string]*JoinedState{"a": {By: "merge"}},
	}, "n")
	p.state.Set("a", "of the step")
	p.markProgress()
	e.recordBranchProgress("main")
	got := e.state.GetBranchStates()["main"]
	require.Equal(t, "of the step", got.Variables["a"])
	require.Equal(t, 0, len(got.Joined))
}

func TestAResumedBranchKeepsItsStartAndAFreshOneGetsANewNumber(t *testing.T) {
	e, _ := progressRig(t, &BranchState{Status: ExecutionStatusCompleted, CurrentStep: "n"}, "n")
	step, _ := e.workflow.GetStep("n")
	e.state.SetBranchState("x", &BranchState{ID: "x", ParentID: "a", Start: 7, ParentStart: 3, Origins: map[string]int{"a": 3}, Status: ExecutionStatusCompleted, StepOutputs: map[string]any{}})
	e.state.apply(func(s *executionState) { s.startCounter = 9 })

	require.NoError(t, e.registerBranches(startResume, "", "", nil, false, nil, newBranch("x", step, e.branchOptions)))
	got := e.state.GetBranchStates()["x"]
	require.Equal(t, 7, got.Start)
	require.Equal(t, "a", got.ParentID)
	require.Equal(t, map[string]int{"a": 3}, got.Origins)

	e.state.apply(func(s *executionState) { s.branchStates["x"].Status = ExecutionStatusCompleted })
	require.NoError(t, e.registerBranches(startFork, "", "", nil, true, nil, newBranch("x", step, e.branchOptions)))
	require.Equal(t, 10, e.state.GetBranchStates()["x"].Start)
}

func TestAncestorsOfBranchesThatStartEachOther(t *testing.T) {
	// A damaged checkpoint can name parents that start each other.
	states := map[string]*BranchState{
		"a": {ID: "a", ParentID: "b", Start: 1, ParentStart: 2},
		"b": {ID: "b", ParentID: "a", Start: 2, ParentStart: 1},
		"c": {ID: "c", ParentID: "b", Start: 3, ParentStart: 2},
	}
	require.Equal(t, map[string]bool{"a": true, "b": true}, ancestorsOf("c", states))
	require.Equal(t, map[string]bool{"b": true}, ancestorsOf("a", states))
}

func TestAnAncestorThatStartedAgainOwnsNothingOfItsEarlierStart(t *testing.T) {
	states := map[string]*BranchState{
		"a": {ID: "a", ParentID: "a", Start: 3, ParentStart: 1, Origins: map[string]int{"a": 1}},
		"b": {ID: "b", ParentID: "a", Start: 4, ParentStart: 1, Origins: map[string]int{"a": 1, "x": 0}},
		"c": {ID: "c", ParentID: "a", Start: 5, ParentStart: 3, Origins: map[string]int{"a": 3, "x": 2}},
		"x": {ID: "x", Start: 2},
	}
	require.Empty(t, ancestorsOf("b", states))
	require.Equal(t, map[string]bool{"a": true, "x": true}, ancestorsOf("c", states))
	// With no start numbers, as in an old checkpoint, nothing is known.
	require.Empty(t, ancestorsOf("c", map[string]*BranchState{"c": {ID: "c", ParentID: "a"}, "a": {ID: "a"}}))
}
