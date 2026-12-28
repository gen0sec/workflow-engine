package workflow

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// strictRig refuses a save whose context has ended, as a database does.
type strictRig struct{ *crashRig }

func (r strictRig) SaveCheckpoint(ctx context.Context, cp *Checkpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.crashRig.SaveCheckpoint(ctx, cp)
}

func newest(r *crashRig) *crashRig { return &crashRig{cps: r.cps, resume: len(r.cps) - 1} }

func strictRun(t *testing.T, steps []*Step, reg *ActivityRegistry, rig *crashRig, resume bool, more ...ExecutionOption) (*ExecutionResult, error) {
	t.Helper()
	wf, err := New(Options{Name: "failing", Steps: steps})
	require.NoError(t, err)
	opts := append([]ExecutionOption{WithScriptCompiler(newTestCompiler()), WithCheckpointer(strictRig{rig}),
		WithActivityLogger(rig), WithExecutionID("failed")}, more...)
	exec, err := NewExecution(wf, reg, opts...)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if resume {
		return exec.Execute(ctx, ResumeFrom("failed"))
	}
	return exec.Execute(ctx)
}

// failingOnce runs steps with the activities of resumeRegistry, plus "flaky",
// which fails the first time and then returns the variable "said".
func failingOnce(t *testing.T, steps []*Step) (first *crashRig, run func(rig *crashRig, resume bool) *ExecutionResult) {
	t.Helper()
	failed := false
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
		res, err := strictRun(t, steps, reg, rig, resume)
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

// A step can fail before its activity runs. The run is then saved as failed
// too, and the step before it does not run again.
func TestAResumeAfterABadParameterDoesNotRepeatTheStepBefore(t *testing.T) {
	steps := []*Step{fstep("one", "said", goTo("two")), fstep("two", "")}
	good := steps[1].Parameters
	steps[1].Parameters = map[string]any{"text": "${state.nope.x}"}
	first := &crashRig{}
	res, err := strictRun(t, steps, resumeRegistry(), first, false)
	require.NoError(t, err)
	require.Equal(t, ExecutionStatusFailed, res.Status)

	steps[1].Parameters = good
	second := newest(first)
	res, err = strictRun(t, steps, resumeRegistry(), second, true)
	require.NoError(t, err)
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, map[string]int{"two": 1}, ranCounts(second.done))
}

// A resume does not guess where to go on when the failed step is gone.
func TestAResumeRefusesWhenTheFailedStepIsGone(t *testing.T) {
	shapes := map[string]struct {
		branch string
		steps  func(name string) []*Step
	}{
		"after a condition": {"main", func(name string) []*Step {
			return []*Step{fstep("one", "", goTo("two")), fstep("two", "", goToIf("wrong", "false"), goToIf("three", "true")),
				fstep("wrong", ""), fstep("three", "", goTo(name)),
				{Name: name, Activity: "flaky", Next: []*Edge{goTo("end")}}, fstep("end", "")}
		}},
		"the first step of a branch": {"a", func(name string) []*Step {
			return []*Step{fstep("one", "", goToAs(name, "a"), goToAs("sb", "b")), fstep("sb", "", goTo("m")),
				{Name: name, Activity: "flaky", Next: []*Edge{goTo("m")}}, meet("m", goTo("end"), "a", "b"), fstep("end", "")}
		}},
	}
	for name, sh := range shapes {
		t.Run(name, func(t *testing.T) {
			first, _ := failingOnce(t, sh.steps("old"))
			second := newest(first)
			reg := resumeRegistry()
			reg.MustRegister(ActivityFunc("flaky", func(Context, map[string]any) (any, error) { return "ok", nil }))
			_, err := strictRun(t, sh.steps("renamed"), reg, second, true)
			require.Error(t, err)
			require.Contains(t, err.Error(), fmt.Sprintf("step %q not found in workflow for branch %s", "old", sh.branch))
			require.Equal(t, 0, len(second.done))
			require.Equal(t, len(first.cps), len(second.cps))
		})
	}
}

// The deadline of a wait that timed out does not end the next attempt too.
func TestAResumeAfterATimeoutWaitsAgain(t *testing.T) {
	signals := NewMemorySignalStore()
	steps := []*Step{fstep("one", "", goTo("wait")),
		{Name: "wait", WaitSignal: &WaitSignalConfig{Topic: "go", Timeout: 100 * time.Millisecond}, Next: []*Edge{goTo("end")}},
		fstep("end", "")}
	run := func(rig *crashRig, resume bool) ExecutionStatus {
		res, err := strictRun(t, steps, resumeRegistry(), rig, resume, WithSignalStore(signals))
		require.NoError(t, err)
		return res.Status
	}
	rig := &crashRig{}
	require.Equal(t, ExecutionStatusSuspended, run(rig, false))
	time.Sleep(120 * time.Millisecond)
	rig = newest(rig)
	require.Equal(t, ExecutionStatusFailed, run(rig, true))
	steps[1].WaitSignal.Topic = "another"
	rig = newest(rig)
	require.Equal(t, ExecutionStatusSuspended, run(rig, true))
	require.NoError(t, signals.Send(t.Context(), "failed", "go", "yes"))
	rig = newest(rig)
	require.Equal(t, ExecutionStatusCompleted, run(rig, true))
	require.Equal(t, map[string]int{"end": 1}, ranCounts(rig.done))
}

// failingStore is a signal store that fails on request.
type failingStore struct {
	SignalStore
	fail bool
}

func (s *failingStore) Receive(ctx context.Context, executionID, topic string) (*Signal, error) {
	if s.fail {
		s.fail = false
		return nil, errors.New("the store is down")
	}
	return s.SignalStore.Receive(ctx, executionID, topic)
}

// A wait that did not time out goes on where it was: with its deadline, and
// with its topic also when the definition now gives another one.
func TestAResumeKeepsAWaitThatDidNotTimeOut(t *testing.T) {
	signals := &failingStore{SignalStore: NewMemorySignalStore()}
	steps := []*Step{
		{Name: "wait", WaitSignal: &WaitSignalConfig{Topic: "first", Timeout: time.Minute}, Next: []*Edge{goTo("end")}}, fstep("end", "")}
	run := func(rig *crashRig, resume bool) (ExecutionStatus, *WaitState) {
		res, err := strictRun(t, steps, resumeRegistry(), rig, resume, WithSignalStore(signals))
		require.NoError(t, err)
		return res.Status, loadedCheckpoint(t, rig.cps[len(rig.cps)-1]).BranchStates["main"].Wait
	}
	rig := &crashRig{}
	status, before := run(rig, false)
	require.Equal(t, ExecutionStatusSuspended, status)
	signals.fail = true
	rig = newest(rig)
	status, _ = run(rig, true)
	require.Equal(t, ExecutionStatusFailed, status)
	steps[0].WaitSignal.Topic = "second"
	rig = newest(rig)
	status, after := run(rig, true)
	require.Equal(t, ExecutionStatusSuspended, status)
	require.Equal(t, "first", after.Topic)
	require.True(t, after.WakeAt.Equal(before.WakeAt), "the deadline stays")
}

// A failure for another reason does not start a timeout again whose deadline
// has passed: what the workflow does after a timeout comes at once.
func TestAResumeAfterTheDeadlineTakesTheTimeoutRoute(t *testing.T) {
	for _, late := range []bool{false, true} {
		signals := &failingStore{SignalStore: NewMemorySignalStore()}
		failed := false
		reg := resumeRegistry()
		reg.MustRegister(ActivityFunc("ask", func(ctx Context, _ map[string]any) (any, error) {
			_, err := ctx.Wait("go", 100*time.Millisecond)
			if errors.Is(err, ErrWaitTimeout) && !failed {
				failed = true
				return nil, fmt.Errorf("the fallback failed: %w", context.DeadlineExceeded)
			}
			if errors.Is(err, ErrWaitTimeout) {
				return "fallback", nil
			}
			return nil, err
		}))
		for name, wait := range map[string]*Step{
			"a wait step": {Name: "wait", WaitSignal: &WaitSignalConfig{Topic: "go", Timeout: 100 * time.Millisecond, OnTimeout: "end"}, Next: []*Edge{goTo("end")}},
			"an activity": {Name: "wait", Activity: "ask", Next: []*Edge{goTo("end")}},
		} {
			run := func(rig *crashRig, resume bool) ExecutionStatus {
				res, err := strictRun(t, []*Step{wait, fstep("end", "")}, reg, rig, resume, WithSignalStore(signals))
				require.NoError(t, err)
				return res.Status
			}
			rig := &crashRig{}
			require.Equal(t, ExecutionStatusSuspended, run(rig, false), name)
			if late || name == "an activity" {
				time.Sleep(120 * time.Millisecond)
			}
			signals.fail = name == "a wait step"
			rig = newest(rig)
			require.Equal(t, ExecutionStatusFailed, run(rig, true), name)
			time.Sleep(120 * time.Millisecond)
			rig = newest(rig)
			require.Equal(t, ExecutionStatusCompleted, run(rig, true), name)
		}
		failed = false
	}
}

// A sleep that ended is not repeated when what follows it failed.
func TestAResumeDoesNotRepeatASleepThatEnded(t *testing.T) {
	steps := []*Step{{Name: "nap", Sleep: &SleepConfig{Duration: 50 * time.Millisecond},
		Next: []*Edge{goToIf("end", "state.nope.x > 1")}}, fstep("end", "")}
	run := func(rig *crashRig, resume bool) ExecutionStatus {
		res, err := strictRun(t, steps, resumeRegistry(), rig, resume)
		require.NoError(t, err)
		return res.Status
	}
	rig := &crashRig{}
	require.Equal(t, ExecutionStatusSuspended, run(rig, false))
	time.Sleep(60 * time.Millisecond)
	rig = newest(rig)
	require.Equal(t, ExecutionStatusFailed, run(rig, true))
	steps[0].Next[0].Condition = "true"
	rig = newest(rig)
	require.Equal(t, ExecutionStatusCompleted, run(rig, true))
}

// slowFailure gives the other branches time to save between the moment that a
// branch fails and the moment that the run ends.
type slowFailure struct{ BaseExecutionCallbacks }

func (slowFailure) AfterBranchExecution(_ context.Context, e *BranchExecutionEvent) {
	if e.Error != nil {
		time.Sleep(60 * time.Millisecond)
	}
}

// A crash can leave a checkpoint of a running run in which a branch has failed.
func TestAResumeRetriesAFailedBranchOfARunningRun(t *testing.T) {
	failed := false
	reg := resumeRegistry()
	reg.MustRegister(ActivityFunc("flaky", func(Context, map[string]any) (any, error) {
		if !failed {
			failed = true
			time.Sleep(10 * time.Millisecond)
			return nil, errors.New("boom")
		}
		return "ok", nil
	}))
	steps := []*Step{fstep("one", "", goToAs("flaky", "a"), goToAs("sb", "b")), flaky(goTo("m")),
		lasting(35, fstep("sb", "", goTo("m"))), meet("m", goTo("end"), "a", "b"), fstep("end", "")}
	first := &crashRig{}
	_, err := strictRun(t, steps, reg, first, false, WithExecutionCallbacks(&slowFailure{}))
	require.NoError(t, err)
	mixed := 0
	for i := range first.cps {
		second := &crashRig{cps: first.cps, resume: i}
		cp, err := second.LoadCheckpoint(t.Context(), "")
		require.NoError(t, err)
		if a := cp.BranchStates["a"]; a != nil && a.Status == ExecutionStatusFailed && cp.Status == ExecutionStatusRunning {
			mixed++
		}
		res, err := strictRun(t, steps, reg, second, true)
		require.NoError(t, err)
		noRunError(t, res)
		require.Equal(t, ExecutionStatusCompleted, res.Status, fmt.Sprintf("after checkpoint %d", i))
		require.Equal(t, 1, ranCounts(second.done)["end"])
	}
	require.True(t, mixed > 0, "no checkpoint with a failed branch in a running run")
}
