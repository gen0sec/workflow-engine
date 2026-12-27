package workflow

import (
	"testing"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// b arrives and a count of one is met. a is late. It forks into two branches
// that also go to the join; they are late as well.
func TestBranchesThatALateBranchStartsAreLateToo(t *testing.T) {
	afork := &Step{Name: "afork", Activity: "say", Parameters: map[string]any{"text": "afork"},
		Next: []*Edge{{Step: "a1", BranchName: "a1"}, {Step: "a2", BranchName: "a2"}}}
	j := &joinRun{steps: []*Step{
		fork("a", "b"),
		text("a", "slow", "afork"),
		text("b", "say", "merge"),
		afork,
		text("a1", "say", "merge"),
		text("a2", "slow", "merge"),
		join("merge", JoinConfig{Count: 1}, "after"),
		after(),
	}}
	_, res := j.execute(t, nil, "")
	noRunError(t, res)
	require.Equal(t, int32(1), j.after.Load())
}
