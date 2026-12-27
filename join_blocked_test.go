package workflow

import (
	"testing"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// b waits at the outer join for the branches that a started. They meet at an
// inner join. The outer join leads back to the inner one, so b could reach it,
// but b cannot move before the outer join completes, and that needs them.
func TestABranchWaitingAtAJoinThatNeedsUsDoesNotHoldUpAnotherJoin(t *testing.T) {
	afork := &Step{Name: "afork", Activity: "say", Parameters: map[string]any{"text": "afork"},
		Next: []*Edge{{Step: "a1"}, {Step: "a2"}}}
	outer := &Step{Name: "outer", Join: &JoinConfig{Branches: []string{"a", "b"}},
		Next: []*Edge{{Step: "after"}, {Step: "inner", Condition: "false"}}}
	j := &joinRun{steps: []*Step{
		fork("a", "b"),
		text("a", "slow", "afork"),
		text("b", "say", "outer"),
		afork,
		text("a1", "say", "inner"),
		text("a2", "slow", "inner"),
		join("inner", JoinConfig{}, "outer"),
		outer,
		after(),
	}}
	_, res := j.execute(t, nil, "")
	noRunError(t, res)
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, int32(1), j.after.Load())
}
