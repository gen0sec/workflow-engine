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

func TestARestartedBranchTakesTheParentThatStartedItNow(t *testing.T) {
	for name, tc := range map[string]struct{ parent, want string }{
		"started by another branch": {"b", "b"},
		"resumed":                   {"", "a"},
	} {
		t.Run(name, func(t *testing.T) {
			e, _ := progressRig(t, &BranchState{Status: ExecutionStatusCompleted, CurrentStep: "n"}, "n")
			step, _ := e.workflow.GetStep("n")
			e.state.SetBranchState("x", &BranchState{ID: "x", ParentID: "a", Status: ExecutionStatusCompleted, StepOutputs: map[string]any{}})
			e.runBranches(context.Background(), tc.parent, newBranch("x", step, e.branchOptions))
			require.Equal(t, tc.want, e.state.GetBranchStates()["x"].ParentID)
			select {
			case <-e.branchSnapshots:
			case <-time.After(5 * time.Second):
				t.Fatal("the branch did not run")
			}
		})
	}
}

func TestDescendantsOfBranchesThatStartEachOther(t *testing.T) {
	states := map[string]*BranchState{
		"a": {ID: "a", ParentID: "b"},
		"b": {ID: "b", ParentID: "a"},
		"c": {ID: "c", ParentID: "b"},
	}
	require.Equal(t, []string{"b", "c"}, descendants("a", states))
	require.Equal(t, []string{"a", "c"}, descendants("b", states))
}
