package workflow

import (
	"testing"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

func TestAnUnnamedJoinKeepsTheDataOfTheBranchThatForked(t *testing.T) {
	start := &Step{Name: "start", Activity: "say", Parameters: map[string]any{"text": "start"}, Store: "first",
		Next: []*Edge{{Step: "s1"}, {Step: "s2"}}}
	j := &joinRun{steps: []*Step{
		start,
		text("s1", "say", "merge"),
		text("s2", "slow", "merge"),
		join("merge", JoinConfig{}, "after"),
		after(),
	}}
	_, res := j.execute(t, nil, "")
	noRunError(t, res)
	require.Equal(t, int32(1), j.after.Load())
	main, ok := j.state["main"].(map[string]any)
	require.True(t, ok, "no state of the branch that forked")
	_, has := main["said"]
	require.False(t, has, "the forking branch got the variables of a branch it started")
}
