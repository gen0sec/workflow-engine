package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// itemRig runs "item", which records the items that it finished in ran, adds
// up what it did in the variable "sum", and fails as often as failures says.
type itemRig struct {
	crashRig
	ran      []string
	failures map[string]int
}

func (r *itemRig) registry() *ActivityRegistry {
	reg := resumeRegistry()
	reg.MustRegister(ActivityFunc("items", func(Context, map[string]any) (any, error) {
		return []any{"one", "two", "three"}, nil
	}))
	reg.MustRegister(ActivityFunc("item", func(ctx Context, p map[string]any) (any, error) {
		it := fmt.Sprint(p["it"])
		if r.failures[it] > 0 {
			r.failures[it]--
			return nil, errors.New("boom")
		}
		made, err := ctx.History().RecordOrReplay("made", func() (any, error) { return "made " + it, nil })
		if err != nil {
			return nil, err
		}
		sum, _ := ctx.Get("sum")
		s, _ := sum.(string)
		ctx.Set("sum", s+it+" ")
		r.ran = append(r.ran, it)
		return made, nil
	}))
	reg.MustRegister(ActivityFunc("look", func(ctx Context, _ map[string]any) (any, error) {
		made, _ := ctx.Get("made")
		sum, _ := ctx.Get("sum")
		it, had := ctx.Get("it")
		return fmt.Sprint(made, sum, it, had), nil
	}))
	return reg
}

func eachSteps(items any, retries int) []*Step {
	each := &Step{Name: "each", Activity: "item", Each: &Each{Items: items, As: "it"}, Store: "made",
		Parameters: map[string]any{"it": "${state.it}"}, Next: []*Edge{goTo("look")}}
	if retries > 0 {
		each.Retry = []*RetryConfig{{ErrorEquals: []string{ErrorTypeAll}, MaxRetries: retries, BaseDelay: time.Millisecond}}
	}
	return []*Step{
		{Name: "list", Activity: "items", Store: "list", Next: []*Edge{goTo("each")}},
		each,
		{Name: "look", Activity: "look"},
	}
}

const lookedAt = "look=[made one made two made three]one two three <nil> false"

func eachItems() map[string]any {
	return map[string]any{"a list": []any{"one", "two", "three"}, "an expression": "state.list"}
}

// A retry goes on with the item that failed.
func TestARetryRunsOnlyTheItemsThatDidNotSucceed(t *testing.T) {
	for name, items := range eachItems() {
		t.Run(name, func(t *testing.T) {
			rig := &itemRig{failures: map[string]int{"two": 2, "three": 1}}
			noRunError(t, runPasses(t, rig.registry(), &rig.crashRig, false, eachSteps(items, 3)))
			require.Equal(t, []string{"one", "two", "three"}, rig.ran)
			require.Equal(t, lookedAt, rig.done[len(rig.done)-1])
		})
	}
}

// So does a resume, after a crash at any moment and after a failure. The last
// item that was saved does not run again.
func TestAResumeRunsOnlyTheItemsThatDidNotFinish(t *testing.T) {
	for name, items := range eachItems() {
		t.Run(name, func(t *testing.T) {
			steps := eachSteps(items, 0)
			first := &itemRig{}
			noRunError(t, runPasses(t, first.registry(), &first.crashRig, false, steps))
			for i := range first.cps {
				second := &itemRig{crashRig: crashRig{cps: first.cps, resume: i}}
				noRunError(t, runPasses(t, second.registry(), &second.crashRig, true, steps))
				finished := min(3, max(0, first.seen[i]-1))
				require.Equal(t, []string{"one", "two", "three"}[finished:], append([]string{}, second.ran...), fmt.Sprintf("checkpoint %d", i))
				done := slices.Concat(first.done[:first.seen[i]], second.done)
				require.Equal(t, lookedAt, done[len(done)-1], fmt.Sprintf("checkpoint %d", i))
			}

			failed := &itemRig{failures: map[string]int{"two": 1}}
			require.Equal(t, ExecutionStatusFailed, runPasses(t, failed.registry(), &failed.crashRig, false, steps).Status)
			second := &itemRig{crashRig: crashRig{cps: failed.cps, resume: len(failed.cps) - 1}}
			noRunError(t, runPasses(t, second.registry(), &second.crashRig, true, steps))
			require.Equal(t, []string{"two", "three"}, second.ran)
			require.Equal(t, lookedAt, second.done[len(second.done)-1])
		})
	}
}

// A step that runs again takes every item again: after it finished, and after
// a catch left it in the middle.
func TestAnEachStepThatRunsAgainStartsWithTheFirstItem(t *testing.T) {
	all := []string{"one", "two", "three"}
	steps := func(next string) []*Step {
		s := eachSteps("state.list", 0)
		s[1].Next = []*Edge{goTo(next)}
		return append([]*Step{{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("list")}}}, s...)
	}

	loop := append(steps("count"), append(again(2, "each"), fstep("end", ""))...)
	rig := &itemRig{}
	noRunError(t, runPasses(t, rig.registry(), &rig.crashRig, false, loop))
	require.Equal(t, slices.Concat(all, all), rig.ran)

	caught := steps("look")
	caught[2].Catch = []*CatchConfig{{ErrorEquals: []string{ErrorTypeAll}, Next: "each"}}
	rig = &itemRig{failures: map[string]int{"two": 1}}
	noRunError(t, runPasses(t, rig.registry(), &rig.crashRig, false, caught))
	require.Equal(t, append([]string{"one"}, all...), rig.ran)
}

// Each item waits for its own signal, from the time that it began.
func TestEachItemWaitsForItself(t *testing.T) {
	signals := NewMemorySignalStore()
	rig := &itemRig{}
	reg := rig.registry()
	started := map[string]int{}
	reg.MustRegister(ActivityFunc("waiting", func(ctx Context, p map[string]any) (any, error) {
		it := fmt.Sprint(p["it"])
		started[it]++
		return ctx.Wait("go", time.Minute)
	}))
	steps := eachSteps("state.list", 0)
	steps[1].Activity = "waiting"
	wf, err := New(Options{Name: "waits", Steps: steps})
	require.NoError(t, err)

	run := func(opts ...ExecuteOption) *ExecutionResult {
		exec, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()), WithCheckpointer(rig),
			WithSignalStore(signals), WithExecutionID("waits"))
		require.NoError(t, err)
		rig.resume = max(0, len(rig.cps)-1)
		res, err := exec.Execute(t.Context(), opts...)
		require.NoError(t, err)
		return res
	}
	var deadlines []time.Time
	res := run()
	for _, answer := range []string{"yes", "no", "maybe"} {
		require.Equal(t, ExecutionStatusSuspended, res.Status)
		deadlines = append(deadlines, loadedCheckpoint(t, rig.cps[len(rig.cps)-1]).BranchStates["main"].Wait.WakeAt)
		require.NoError(t, signals.Send(t.Context(), "waits", "go", answer))
		res = run(ResumeFrom("waits"))
	}
	noRunError(t, res)
	require.Equal(t, map[string]int{"one": 2, "two": 2, "three": 2}, started)
	require.True(t, deadlines[1].After(deadlines[0]), "the second item has a deadline of its own")
	require.True(t, deadlines[2].After(deadlines[1]), "the third item has a deadline of its own")
	last := loadedCheckpoint(t, rig.cps[len(rig.cps)-1]).BranchStates["main"]
	require.Equal(t, []any{"yes", "no", "maybe"}, last.Variables["made"].([]any))
	require.True(t, last.Each == nil, "nothing is left of the step")
}

// A resumed branch that parks before it begins keeps its place in the items.
func TestAPauseInTheMiddleOfAnEachStepKeepsItsPlace(t *testing.T) {
	steps := eachSteps("state.list", 0)
	first := &itemRig{failures: map[string]int{"two": 1}}
	require.Equal(t, ExecutionStatusFailed, runPasses(t, first.registry(), &first.crashRig, false, steps).Status)

	paused := func(data []byte, is bool) []byte {
		cp := loadedCheckpoint(t, data)
		cp.BranchStates["main"].PauseRequested = is
		out, err := json.Marshal(cp)
		require.NoError(t, err)
		return out
	}
	parked := &itemRig{crashRig: crashRig{cps: [][]byte{paused(first.cps[len(first.cps)-1], true)}}}
	require.Equal(t, ExecutionStatusPaused, runPasses(t, parked.registry(), &parked.crashRig, true, steps).Status)
	require.Equal(t, 0, len(parked.ran))

	last := &itemRig{crashRig: crashRig{cps: [][]byte{paused(parked.cps[len(parked.cps)-1], false)}}}
	noRunError(t, runPasses(t, last.registry(), &last.crashRig, true, steps))
	require.Equal(t, []string{"two", "three"}, last.ran)
}
