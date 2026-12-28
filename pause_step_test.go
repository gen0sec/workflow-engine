package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

func pauseStepRig(t *testing.T) (*Execution, *branch) {
	t.Helper()
	wf, err := New(Options{Name: "gate", Steps: []*Step{
		{Name: "gate", Pause: &PauseConfig{Reason: "approval"}, Next: []*Edge{{Step: "after"}}},
		{Name: "after", Activity: "mark"},
	}})
	require.NoError(t, err)
	exec, err := NewExecution(wf, crashRegistry(), WithScriptCompiler(newTestCompiler()))
	require.NoError(t, err)
	gate, _ := wf.GetStep("gate")
	opts := exec.branchOptions
	opts.UpdatesChannel = exec.branchSnapshots
	opts.Variables = map[string]any{"k": "v"}
	br := newBranch("main", gate, opts)
	exec.state.SetBranchState("main", &BranchState{ID: "main", Status: ExecutionStatusRunning, CurrentStep: "gate", StepOutputs: map[string]any{},
		Wait: &WaitState{Kind: WaitKindSignal, Topic: "old"}})
	exec.addActiveBranch("main", br)
	return exec, br
}

func TestAPauseStepSendsTheMoveAndThePauseInOneMessage(t *testing.T) {
	e, br := pauseStepRig(t)
	go br.Run(context.Background())
	select {
	case s := <-e.branchSnapshots:
		require.True(t, !s.Advance, "a move came before the pause")
		require.True(t, s.pauseRequest != nil, "first message is not the pause: %+v", s)
		require.Equal(t, "after", s.NextStep)
		require.Equal(t, "after", s.pauseRequest.StepName)
		require.Equal(t, "v", s.Variables["k"])
		require.True(t, s.Seq > 0)
	case <-time.After(5 * time.Second):
		t.Fatal("the branch sent nothing")
	}
}

func TestAPauseStepRecordsTheMoveWithThePause(t *testing.T) {
	e, br := pauseStepRig(t)
	go br.Run(context.Background())
	snap := <-e.branchSnapshots
	require.NoError(t, e.processBranchSnapshot(context.Background(), snap))
	s := e.state.GetBranchStates()["main"]
	require.Equal(t, ExecutionStatusPaused, s.Status)
	require.Equal(t, "after", s.CurrentStep)
	require.True(t, s.PauseRequested)
	require.True(t, s.Wait == nil, "the wait of the step that was left is kept")
	require.Equal(t, "v", s.Variables["k"])
	require.Equal(t, snap.Seq, s.progressSeq)
}
