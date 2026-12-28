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

// runWaits runs steps in the run "waits" and returns its newest saved state.
func runWaits(t *testing.T, reg *ActivityRegistry, rig *crashRig, signals SignalStore, resume bool, steps []*Step) (*ExecutionResult, *BranchState) {
	t.Helper()
	wf, err := New(Options{Name: "waits", Steps: steps})
	require.NoError(t, err)
	exec, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()), WithCheckpointer(rig),
		WithSignalStore(signals), WithExecutionID("waits"))
	require.NoError(t, err)
	var opts []ExecuteOption
	if resume {
		rig.resume = len(rig.cps) - 1
		opts = append(opts, ResumeFrom("waits"))
	}
	res, err := exec.Execute(t.Context(), opts...)
	require.NoError(t, err)
	return res, loadedCheckpoint(t, rig.cps[len(rig.cps)-1]).BranchStates["main"]
}

func waitRegistry() *ActivityRegistry {
	reg := resumeRegistry()
	reg.MustRegister(ActivityFunc("ask", func(ctx Context, p map[string]any) (any, error) {
		return ctx.Wait(fmt.Sprint(p["topic"]), time.Minute)
	}))
	return reg
}

// Each pass of a step in a loop waits from the time that it began.
func TestAStepThatRunsAgainWaitsFromTheStart(t *testing.T) {
	steps := []*Step{{Name: "ask", Activity: "ask", Store: "said", Parameters: map[string]any{"topic": "go"},
		Next: []*Edge{goToIf("ask", `state.said == "again"`), goToIf("end", `state.said != "again"`)}}, fstep("end", "")}
	rig, reg, signals := &crashRig{}, waitRegistry(), NewMemorySignalStore()
	res, first := runWaits(t, reg, rig, signals, false, steps)
	require.Equal(t, ExecutionStatusSuspended, res.Status)
	require.NoError(t, signals.Send(t.Context(), "waits", "go", "again"))
	res, second := runWaits(t, reg, rig, signals, true, steps)
	require.Equal(t, ExecutionStatusSuspended, res.Status)
	require.True(t, second.Wait.WakeAt.After(first.Wait.WakeAt), "the second pass has a deadline of its own")
}

// The wait of an activity ends with its step. A later step has its own.
func TestTheWaitOfAnActivityDoesNotReachALaterStep(t *testing.T) {
	later := map[string]*Step{
		"a signal":               {Name: "later", WaitSignal: &WaitSignalConfig{Topic: "second", Timeout: time.Hour}},
		"a signal after a catch": {Name: "later", WaitSignal: &WaitSignalConfig{Topic: "second", Timeout: time.Hour}},
	}
	for name, step := range later {
		t.Run(name, func(t *testing.T) {
			ask := &Step{Name: "ask", Activity: "ask", Parameters: map[string]any{"topic": "first"}, Next: []*Edge{goTo("later")}}
			reg := waitRegistry()
			if name == "a signal after a catch" {
				reg.MustRegister(ActivityFunc("refuse", func(ctx Context, _ map[string]any) (any, error) {
					if _, err := ctx.Wait("first", time.Minute); err != nil {
						return nil, err
					}
					return nil, errors.New("refused")
				}))
				ask.Activity, ask.Next = "refuse", []*Edge{goTo("end")}
				ask.Catch = []*CatchConfig{{ErrorEquals: []string{ErrorTypeAll}, Next: "later"}}
			}
			steps := []*Step{ask, step, fstep("end", "")}
			rig, signals := &crashRig{}, NewMemorySignalStore()
			res, _ := runWaits(t, reg, rig, signals, false, steps)
			require.Equal(t, ExecutionStatusSuspended, res.Status)
			require.NoError(t, signals.Send(t.Context(), "waits", "first", "yes"))
			res, state := runWaits(t, reg, rig, signals, true, steps)
			require.Equal(t, ExecutionStatusSuspended, res.Status)
			require.Equal(t, "second", state.Wait.Topic)
			require.True(t, time.Until(state.Wait.WakeAt) > 30*time.Minute, "the later step has a deadline of its own")
		})
	}
}
