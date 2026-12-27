package workflow

import (
	"fmt"
	"testing"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

func noRunError(t *testing.T, res *ExecutionResult) {
	t.Helper()
	if res.Error != nil {
		t.Fatalf("the run failed: %v", res.Error)
	}
}

// roundLoop is a fork into "left" and "right", a join of the two, and a step
// that leads back to the fork in each of the first three rounds. "right" says
// the round it ran in.
func roundLoop(cfg JoinConfig, leftActivity, rightActivity string) []*Step {
	steps := loopSteps(cfg, "")
	steps[2].Activity = leftActivity
	steps[3].Activity = rightActivity
	return steps
}

// checkRounds checks what each run of "after" saw: both branches, each with
// its own variables of that round.
func checkRounds(t *testing.T, j *joinRun, rounds int) {
	t.Helper()
	require.Equal(t, rounds, len(j.seen))
	for i, seen := range j.seen {
		require.Equal(t, "left", fmt.Sprint(said(t, seen, "left")), fmt.Sprintf("left in round %d", i+1))
		require.Equal(t, fmt.Sprint(i+1), fmt.Sprint(said(t, seen, "right")), fmt.Sprintf("right in round %d", i+1))
	}
}

func TestABranchOfALoopNeverStandsForItsSibling(t *testing.T) {
	configs := map[string]JoinConfig{
		"named":           {Branches: []string{"left", "right"}},
		"named and count": {Branches: []string{"left", "right"}, Count: 2},
		"all":             {},
		"count":           {Count: 2},
	}
	for name, cfg := range configs {
		for _, slow := range []string{"left", "right"} {
			t.Run(name+", slow "+slow, func(t *testing.T) {
				kind := map[string]string{"left": "say", "right": "say", slow: "slow"}
				j := &joinRun{steps: roundLoop(cfg, kind["left"], kind["right"])}
				_, res := j.execute(t, nil, "")
				noRunError(t, res)
				require.Equal(t, ExecutionStatusCompleted, res.Status)
				require.Equal(t, int32(3), j.after.Load())
				checkRounds(t, j, 3)
			})
		}
	}
}

func TestABranchThatFollowsTheJoinAndCameBackStaysTheOneOfItsRound(t *testing.T) {
	// "lanes -> join -> rest -> back": the branch that goes on after the join
	// is a named one and forks again under its own name.
	for _, slow := range []string{"left", "right"} {
		t.Run("slow "+slow, func(t *testing.T) {
			steps := roundLoop(JoinConfig{Branches: []string{"left", "right"}}, "say", "say")
			steps[2+map[string]int{"left": 0, "right": 1}[slow]].Activity = "slow"
			steps[4].Next = []*Edge{{Step: "rest"}}
			steps = append(steps, &Step{Name: "rest", Activity: "say", Parameters: map[string]any{"text": "rest"}, Store: "rest", Next: []*Edge{{Step: "after"}}})
			j := &joinRun{steps: steps}
			_, res := j.execute(t, nil, "")
			noRunError(t, res)
			require.Equal(t, ExecutionStatusCompleted, res.Status)
			checkRounds(t, j, 3)
		})
	}
}

// nestedLoop starts "x" and "y" for an outer join. "x" runs an inner loop of
// three rounds over "a" and "b", then goes to the outer join.
func nestedLoop(xActivity, yActivity string) []*Step {
	say := func(name, activity, next string) *Step {
		return &Step{Name: name, Activity: activity, Parameters: map[string]any{"text": name}, Store: "said", Next: []*Edge{{Step: next}}}
	}
	return []*Step{
		{Name: "init", Activity: "one", Store: "i", Next: []*Edge{{Step: "start"}}},
		fork("x", "y"),
		{Name: "x", Activity: xActivity, Parameters: map[string]any{"text": "x"}, Store: "said", Next: []*Edge{
			{Step: "a", BranchName: "a"}, {Step: "b", BranchName: "b"},
		}},
		say("a", "say", "inner"),
		say("b", "slow", "inner"),
		join("inner", JoinConfig{Branches: []string{"a", "b"}}, "count"),
		{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.i}"}, Store: "i", Next: []*Edge{
			{Step: "x", Condition: "state.i < 3"}, {Step: "outer", Condition: "state.i >= 3"},
		}},
		say("y", yActivity, "outer"),
		join("outer", JoinConfig{Branches: []string{"x", "y"}}, "after"),
		after(),
	}
}

func TestAnInnerLoopStaysPartOfTheBranchThatStartedIt(t *testing.T) {
	for _, y := range []string{"say", "slow"} {
		t.Run("y "+y, func(t *testing.T) {
			j := &joinRun{steps: nestedLoop("say", y)}
			_, res := j.execute(t, nil, "")
			noRunError(t, res)
			require.Equal(t, ExecutionStatusCompleted, res.Status)
			require.Equal(t, int32(1), j.after.Load())
			require.Equal(t, "y", fmt.Sprint(said(t, j.state, "y")))
			require.Equal(t, "3", fmt.Sprint(j.state["x"].(map[string]any)["i"]))
		})
	}
}
