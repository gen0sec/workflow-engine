package workflow

import (
	"context"
	"testing"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

type forksCheckpointer struct {
	*NullCheckpointer
	most int
}

func (c *forksCheckpointer) SaveCheckpoint(_ context.Context, cp *Checkpoint) error {
	for _, b := range cp.BranchStates {
		c.most = max(c.most, len(b.Forks))
	}
	return nil
}

// With named branches, a saved run must not grow with the rounds it has done.
// Unnamed ones each keep a state of their own, so there it still does.
func TestTheForkStepsDoNotPileUpInALoop(t *testing.T) {
	most := map[int]int{}
	for _, rounds := range []int{5, 60} {
		n := 0
		reg := NewActivityRegistry()
		reg.MustRegister(ActivityFunc("w", func(Context, map[string]any) (any, error) { return nil, nil }))
		reg.MustRegister(ActivityFunc("more", func(Context, map[string]any) (any, error) { n++; return n < rounds, nil }))
		wf, err := New(Options{Name: "rounds", Steps: []*Step{
			{Name: "fork", Activity: "w", Next: []*Edge{{Step: "x", BranchName: "a"}, {Step: "y", BranchName: "b"}}},
			{Name: "x", Activity: "w", Next: []*Edge{{Step: "meet"}}},
			{Name: "y", Activity: "w", Next: []*Edge{{Step: "meet"}}},
			{Name: "meet", Join: &JoinConfig{BranchMappings: map[string]string{"a.none": "x", "b.none": "y"}}, Next: []*Edge{{Step: "after"}}},
			{Name: "after", Activity: "more", Store: "more", Next: []*Edge{{Step: "fork", Condition: "state.more == true"}}},
		}})
		require.NoError(t, err)
		cp := &forksCheckpointer{NullCheckpointer: NewNullCheckpointer()}
		ex, err := NewExecution(wf, reg, WithCheckpointer(cp), WithScriptCompiler(newTestCompiler()))
		require.NoError(t, err)
		res, err := ex.Execute(context.Background())
		require.NoError(t, err)
		require.Equal(t, ExecutionStatusCompleted, res.Status)
		require.Equal(t, rounds, n)
		most[rounds] = cp.most
	}
	require.True(t, most[5] > 0)
	require.Equal(t, most[5], most[60])
}
