package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

func runOutputBranches(t *testing.T, outputs []*Output, slow string) (*ExecutionResult, error) {
	t.Helper()
	wf, err := New(Options{
		Name: "outputs",
		Steps: []*Step{
			{Name: "start", Activity: "say", Parameters: map[string]any{"text": "start"}, Next: []*Edge{
				{Step: "a", BranchName: "a"}, {Step: "b", BranchName: "b"},
			}},
			{Name: "a", Activity: map[bool]string{true: "slow", false: "say"}[slow == "a"], Parameters: map[string]any{"text": "from a"}, Store: "result"},
			{Name: "b", Activity: map[bool]string{true: "slow", false: "say"}[slow == "b"], Parameters: map[string]any{"text": "from b"}, Store: "result"},
		},
		Outputs: outputs,
	})
	require.NoError(t, err)
	reg := NewActivityRegistry()
	say := func(ctx Context, p map[string]any) (any, error) { return p["text"], nil }
	reg.MustRegister(ActivityFunc("say", say))
	reg.MustRegister(ActivityFunc("slow", func(ctx Context, p map[string]any) (any, error) {
		time.Sleep(30 * time.Millisecond)
		return say(ctx, p)
	}))
	exec, err := NewExecution(wf, reg)
	require.NoError(t, err)
	res, err := exec.Execute(context.Background())
	require.NoError(t, err)
	return res, nil
}

func TestAnOutputTakesTheListedBranchThatFinishedLast(t *testing.T) {
	for _, slow := range []string{"a", "b"} {
		t.Run("slow "+slow, func(t *testing.T) {
			res, _ := runOutputBranches(t, []*Output{{Name: "result", Variable: "result", Branches: []string{"a", "b"}}}, slow)
			require.Equal(t, ExecutionStatusCompleted, res.Status, "error: %v", res.Error)
			require.Equal(t, "from "+slow, res.Outputs["result"])
		})
	}
}

func TestAnOutputListSkipsBranchesThatDoNotExist(t *testing.T) {
	res, _ := runOutputBranches(t, []*Output{{Name: "result", Variable: "result", Branches: []string{"gone", "a"}}}, "b")
	require.Equal(t, ExecutionStatusCompleted, res.Status, "error: %v", res.Error)
	require.Equal(t, "from a", res.Outputs["result"])
}

func TestAnOutputBranchIsOneMoreCandidateOfTheList(t *testing.T) {
	res, _ := runOutputBranches(t, []*Output{{Name: "result", Variable: "result", Branch: "b", Branches: []string{"a"}}}, "b")
	require.Equal(t, "from b", res.Outputs["result"])
	res, _ = runOutputBranches(t, []*Output{{Name: "result", Variable: "result", Branch: "b", Branches: []string{"a"}}}, "a")
	require.Equal(t, "from a", res.Outputs["result"])
}

func TestAnOutputListWithNoExistingBranchFails(t *testing.T) {
	res, _ := runOutputBranches(t, []*Output{{Name: "result", Variable: "result", Branches: []string{"x", "y"}}}, "")
	require.Equal(t, ExecutionStatusFailed, res.Status)
	require.Error(t, res.Error)
	require.Contains(t, res.Error.Error(), `output branch "x" not found for output "result"`)
}

func TestAnOutputListRejectsAnEmptyBranchName(t *testing.T) {
	wf, err := New(Options{
		Name:    "outputs",
		Steps:   []*Step{{Name: "start", Activity: "say"}},
		Outputs: []*Output{{Name: "result", Variable: "result", Branches: []string{"a", ""}}},
	})
	require.NoError(t, err)
	reg := NewActivityRegistry()
	reg.MustRegister(ActivityFunc("say", func(ctx Context, p map[string]any) (any, error) { return nil, nil }))
	_, err = NewExecution(wf, reg)
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrEmptyOutputBranch))
}
