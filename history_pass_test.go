package workflow

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// passRegistry has "count", which counts in the variable of its step how often
// it ran. It takes the number from its history, so a replay does not count.
func passRegistry(failures int) *ActivityRegistry {
	reg := resumeRegistry()
	recorded := 0
	reg.MustRegister(ActivityFunc("count", func(ctx Context, p map[string]any) (any, error) {
		n, err := ctx.History().RecordOrReplay("n", func() (any, error) {
			recorded++
			return recorded, nil
		})
		if err != nil {
			return nil, err
		}
		if failures > 0 {
			failures--
			return nil, errors.New("after the record")
		}
		return n, nil
	}))
	return reg
}

func runPasses(t *testing.T, reg *ActivityRegistry, rig *crashRig, resume bool, steps []*Step) *ExecutionResult {
	t.Helper()
	wf, err := New(Options{Name: "passes", Steps: steps})
	require.NoError(t, err)
	exec, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()), WithCheckpointer(rig), WithActivityLogger(rig))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var opts []ExecuteOption
	if resume {
		opts = append(opts, ResumeFrom("crashed"))
	}
	res, err := exec.Execute(ctx, opts...)
	require.NoError(t, err)
	return res
}

func countStep(next ...*Edge) *Step {
	return &Step{Name: "count", Activity: "count", Store: "n", Next: next}
}

func passShapes() map[string][]*Step {
	return map[string][]*Step{
		"an edge to itself": {countStep(goToIf("count", "state.n < 3"), goToIf("end", "state.n >= 3")), fstep("end", "")},
		"through another step": {
			countStep(goToIf("other", "state.n < 3"), goToIf("end", "state.n >= 3")),
			fstep("other", "", goTo("count")), fstep("end", ""),
		},
		"through a sleep": {
			countStep(goToIf("nap", "state.n < 3"), goToIf("end", "state.n >= 3")),
			{Name: "nap", Sleep: &SleepConfig{Duration: time.Millisecond}, Next: []*Edge{goTo("count")}}, fstep("end", ""),
		},
	}
}

// Each pass of a step in a loop has a history of its own.
func TestAStepThatRunsAgainStartsWithAnEmptyHistory(t *testing.T) {
	for name, steps := range passShapes() {
		t.Run(name, func(t *testing.T) {
			for range 20 {
				rig, reg := &crashRig{}, passRegistry(0)
				res := runPasses(t, reg, rig, false, steps)
				for res.Status == ExecutionStatusSuspended {
					time.Sleep(2 * time.Millisecond)
					rig.resume = len(rig.cps) - 1
					res = runPasses(t, reg, rig, true, steps)
				}
				noRunError(t, res)
				require.Equal(t, 3, ranCounts(rig.done)["count"])
			}
		})
	}
}

// A retry is the same pass, and keeps the history.
func TestARetryKeepsTheHistoryOfItsPass(t *testing.T) {
	steps := passShapes()["an edge to itself"]
	steps[0].Retry = []*RetryConfig{{ErrorEquals: []string{ErrorTypeAll}, MaxRetries: 3, BaseDelay: time.Millisecond}}
	rig := &crashRig{}
	noRunError(t, runPasses(t, passRegistry(2), rig, false, steps))
	require.Equal(t, []string{"count=<nil>", "count=<nil>", "count=1", "count=2", "count=3", "end=end"}, rig.done)
}

// A resume from any checkpoint repeats at most the pass it was in, with the
// history that it had. A pass that finished is not counted again.
func TestAResumeKeepsTheHistoryOfTheSamePass(t *testing.T) {
	steps := passShapes()["an edge to itself"]
	first := &crashRig{}
	reg := passRegistry(0)
	noRunError(t, runPasses(t, reg, first, false, steps))
	for i := range first.cps {
		second := &crashRig{cps: first.cps, resume: i}
		noRunError(t, runPasses(t, reg, second, true, steps))
		if last := first.seen[i] - 1; last >= 0 && last < 3 {
			require.Equal(t, fmt.Sprintf("count=%d", last+1), second.done[0], fmt.Sprintf("first activity after checkpoint %d", i))
		}
	}
}
