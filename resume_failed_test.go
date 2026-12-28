package workflow

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// failingOnce runs steps with the activities of resumeRegistry, plus "flaky",
// which fails the first time and then returns the variable "said".
func failingOnce(t *testing.T, steps []*Step) (first *crashRig, run func(rig *crashRig, resume bool) *ExecutionResult) {
	t.Helper()
	failed := false
	wf, err := New(Options{Name: "failing", Steps: steps})
	require.NoError(t, err)
	reg := resumeRegistry()
	reg.MustRegister(ActivityFunc("flaky", func(ctx Context, _ map[string]any) (any, error) {
		if !failed {
			failed = true
			time.Sleep(20 * time.Millisecond)
			return nil, errors.New("boom")
		}
		said, _ := ctx.Get("said")
		return said, nil
	}))
	run = func(rig *crashRig, resume bool) *ExecutionResult {
		exec, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()), WithCheckpointer(rig), WithActivityLogger(rig))
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		var opts []ExecuteOption
		if resume {
			opts = append(opts, ResumeFrom("failed"))
		}
		res, err := exec.Execute(ctx, opts...)
		require.NoError(t, err)
		return res
	}
	first = &crashRig{}
	require.Equal(t, ExecutionStatusFailed, run(first, false).Status)
	return first, run
}

func flaky(next ...*Edge) *Step {
	return &Step{Name: "flaky", Activity: "flaky", Store: "heard", Next: next}
}

// A resume of a failed run goes on at the step that failed, with the variables
// from that moment. Steps that finished do not run again.
func TestAResumeOfAFailedRunGoesOnAtTheStepThatFailed(t *testing.T) {
	shapes := map[string]struct {
		steps []*Step
		want  map[string]int
	}{
		"a row of steps": {[]*Step{
			fstep("one", "said", goTo("flaky")), flaky(goTo("three")), fstep("three", ""),
		}, map[string]int{"one": 1, "three": 1}},
		"one side of a fork": {[]*Step{
			fstep("one", "said", goToAs("flaky", "a"), goToAs("sb", "b")),
			flaky(goTo("ta")), fstep("ta", "", goTo("merge")), fstep("sb", "", goTo("merge")),
			meet("merge", goTo("after"), "a", "b"), fstep("after", ""),
		}, map[string]int{"one": 1, "ta": 1, "sb": 1, "after": 1}},
		"after a join": {[]*Step{
			fstep("one", "said", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goTo("merge")), fstep("sb", "", goTo("merge")),
			meet("merge", goTo("flaky"), "a", "b"), flaky(goTo("after")), fstep("after", ""),
		}, map[string]int{"one": 1, "sa": 1, "sb": 1, "after": 1}},
	}
	for name, sh := range shapes {
		t.Run(name, func(t *testing.T) {
			first, run := failingOnce(t, sh.steps)
			second := &crashRig{cps: first.cps, resume: len(first.cps) - 1}
			res := run(second, true)
			noRunError(t, res)
			require.Equal(t, ExecutionStatusCompleted, res.Status)
			before, after := ranCounts(first.done), ranCounts(second.done)
			for step, n := range sh.want {
				require.Equal(t, n, before[step]+after[step], fmt.Sprintf("runs of %s", step))
			}
			require.Contains(t, second.done, "flaky=one")

			// A crash during the resumed run does not go back to the start.
			for i := len(first.cps); i < len(second.cps); i++ {
				third := &crashRig{cps: second.cps, resume: i}
				res := run(third, true)
				noRunError(t, res)
				require.Equal(t, 0, ranCounts(third.done)["one"], fmt.Sprintf("runs of one after checkpoint %d", i))
			}
		})
	}
}
