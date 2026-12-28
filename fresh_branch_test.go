package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// freshRig has a branch "main" that ends its step and starts a branch "a" at
// a one-hour sleep. An earlier branch of that name left a wait and a pause
// behind.
func freshRig(t *testing.T, old *BranchState) (*Execution, branchSnapshot) {
	t.Helper()
	wf, err := New(Options{Name: "fresh", Steps: []*Step{
		{Name: "fork", Activity: "mark", Next: []*Edge{{Step: "nap", BranchName: "a"}}},
		{Name: "nap", Sleep: &SleepConfig{Duration: time.Hour}, Next: []*Edge{{Step: "end"}}},
		{Name: "end", Activity: "mark"},
	}})
	require.NoError(t, err)
	exec, err := NewExecution(wf, crashRegistry(), WithScriptCompiler(newTestCompiler()))
	require.NoError(t, err)
	exec.state.SetBranchState("main", &BranchState{ID: "main", Status: ExecutionStatusRunning, CurrentStep: "fork", StepOutputs: map[string]any{}})
	old.ID = "a"
	old.StepOutputs = map[string]any{}
	exec.state.SetBranchState("a", old)
	nap, _ := wf.GetStep("nap")
	return exec, branchSnapshot{
		BranchID: "main", Status: ExecutionStatusCompleted, StepName: "fork", Seq: 1,
		Variables: map[string]any{}, NewBranches: []branchSpec{{Step: nap, Name: "a", Variables: map[string]any{}}},
		StartTime: time.Now(), EndTime: time.Now(),
	}
}

// firstMove returns what the branch started by the snapshot sends first.
func firstMove(t *testing.T, e *Execution) branchSnapshot {
	t.Helper()
	select {
	case s := <-e.branchSnapshots:
		return s
	case <-time.After(5 * time.Second):
		t.Fatal("the branch sent nothing")
	}
	return branchSnapshot{}
}

func TestABranchStartedAgainDoesNotTakeTheWaitOfItsEarlierSelf(t *testing.T) {
	stale := &WaitState{Kind: WaitKindSleep, WakeAt: time.Now().Add(-time.Minute)}
	e, snap := freshRig(t, &BranchState{Status: ExecutionStatusCompleted, CurrentStep: "nap", Wait: stale})
	require.NoError(t, e.processBranchSnapshot(context.Background(), snap))
	move := firstMove(t, e)
	require.True(t, move.waitRequest != nil, "the new branch did not sleep: %+v", move)
	require.True(t, move.waitRequest.Wait.WakeAt.After(time.Now().Add(time.Minute)), "wake at %v", move.waitRequest.Wait.WakeAt)
}

func TestABranchStartedAgainDoesNotTakeThePauseOfItsEarlierSelf(t *testing.T) {
	e, snap := freshRig(t, &BranchState{Status: ExecutionStatusCompleted, CurrentStep: "nap", PauseRequested: true, PauseReason: "old"})
	require.NoError(t, e.processBranchSnapshot(context.Background(), snap))
	move := firstMove(t, e)
	require.True(t, move.pauseRequest == nil, "the new branch parked for the pause of the old one")
}
