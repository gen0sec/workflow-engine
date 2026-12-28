package workflow

import (
	"context"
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

type place struct{ Name string }

// A resume gives the items of the definition to the activity as they are, and
// not as JSON returns them.
func TestAResumeKeepsTheTypeOfTheItems(t *testing.T) {
	for name, change := range map[string]func(items []any) any{
		"the same list": func(items []any) any { return items },
		"another item":  func(items []any) any { return append([]any{"new"}, items[1:]...) },
		"one item more": func(items []any) any { return append(slices.Clone(items), "new") },
	} {
		t.Run(name, func(t *testing.T) { checkItemTypes(t, change) })
	}
}

func checkItemTypes(t *testing.T, change func(items []any) any) {
	items := []any{1000001, 1000002, place{"home"}, int64(9007199254740993)}
	var got []any
	fail := true
	reg := resumeRegistry()
	reg.MustRegister(ActivityFunc("item", func(_ Context, p map[string]any) (any, error) {
		if fail && len(got) == 1 {
			return nil, errors.New("boom")
		}
		got = append(got, p["it"])
		return p["url"], nil
	}))
	steps := eachSteps(items, 0)
	steps[1].Parameters["url"] = "/u/${state.it}"
	steps = append([]*Step{fstep("list", "", goTo("each"))}, steps[1], fstep("look", ""))
	first := &crashRig{}
	require.Equal(t, ExecutionStatusFailed, runPasses(t, reg, first, false, steps).Status)
	fail = false
	second := newest(first)
	steps[1].Each.Items = change(items)
	noRunError(t, runPasses(t, reg, second, true, steps))
	require.Equal(t, items[1:], got[1:])
	require.Contains(t, second.done, "each=/u/1000002")
}

// JSON cannot hold every item. Such a list runs, and a resume finds it in the
// definition.
func TestAnItemThatJSONCannotHold(t *testing.T) {
	steps := eachSteps([]any{func() {}, func() {}, func() {}}, 0)
	steps[1].Activity = "own"
	calls := 0
	reg := (&itemRig{}).registry()
	reg.MustRegister(ActivityFunc("own", func(_ Context, p map[string]any) (any, error) {
		if _, ok := p["it"].(func()); !ok {
			return nil, fmt.Errorf("got a %T", p["it"])
		}
		calls++
		if calls == 2 {
			return nil, errors.New("boom")
		}
		return calls, nil
	}))
	first := &crashRig{}
	require.Equal(t, ExecutionStatusFailed, runPasses(t, reg, first, false, steps).Status)
	require.Equal(t, 2, calls)
	noRunError(t, runPasses(t, reg, newest(first), true, steps))
	require.Equal(t, 4, calls)

	// A list that is shorter now has nothing left to run.
	steps[1].Each.Items = []any{}
	noRunError(t, runPasses(t, reg, newest(first), true, steps))
	require.Equal(t, 4, calls)
}

// A pass keeps its list when the definition or a variable changes.
func TestAResumeKeepsTheListOfThePass(t *testing.T) {
	for name, items := range eachItems() {
		t.Run(name, func(t *testing.T) {
			first := &itemRig{failures: map[string]int{"two": 1}}
			require.Equal(t, ExecutionStatusFailed, runPasses(t, first.registry(), &first.crashRig, false, eachSteps(items, 0)).Status)
			second := &itemRig{crashRig: *newest(&first.crashRig)}
			changed := any([]any{"four"})
			if name == "an expression" {
				changed = "state.gone"
			}
			noRunError(t, runPasses(t, second.registry(), &second.crashRig, true, eachSteps(changed, 0)))
			require.Equal(t, []string{"two", "three"}, second.ran)
		})
	}
}

// What another step left is not used.
func TestAResumeForgetsTheItemsOfAStepThatIsNowAnother(t *testing.T) {
	first := &itemRig{failures: map[string]int{"two": 1}}
	require.Equal(t, ExecutionStatusFailed, runPasses(t, first.registry(), &first.crashRig, false, eachSteps("state.list", 0)).Status)
	cp := loadedCheckpoint(t, first.cps[len(first.cps)-1])
	cp.BranchStates["main"].Each.Step = "another"
	data, err := json.Marshal(cp)
	require.NoError(t, err)
	second := &itemRig{crashRig: crashRig{cps: [][]byte{data}}}
	noRunError(t, runPasses(t, second.registry(), &second.crashRig, true, eachSteps("state.list", 0)))
	require.Equal(t, []string{"one", "two", "three"}, second.ran)
}

// lostEntry is an activity log that refuses one entry.
type lostEntry struct {
	*crashRig
	at int
}

func (l *lostEntry) LogActivity(ctx context.Context, e *ActivityLogEntry) error {
	if l.at--; l.at == 0 {
		return errors.New("the log is full")
	}
	return l.crashRig.LogActivity(ctx, e)
}

// An item is done when its activity is, also when the log refuses its entry.
func TestAnItemIsNotRepeatedWhenTheLogFails(t *testing.T) {
	rig := &itemRig{}
	wf, err := New(Options{Name: "log", Steps: eachSteps("state.list", 2)})
	require.NoError(t, err)
	exec, err := NewExecution(wf, rig.registry(), WithScriptCompiler(newTestCompiler()), WithCheckpointer(rig),
		WithActivityLogger(&lostEntry{&rig.crashRig, 3}))
	require.NoError(t, err)
	res, err := exec.Execute(t.Context())
	require.NoError(t, err)
	noRunError(t, res)
	require.Equal(t, []string{"one", "two", "three"}, rig.ran)
	require.Equal(t, lookedAt, rig.done[len(rig.done)-1])

	// Without a retry the run fails, and a resume does not repeat it either.
	steps, first := eachSteps("state.list", 0), &itemRig{}
	wf, err = New(Options{Name: "log", Steps: steps})
	require.NoError(t, err)
	exec, err = NewExecution(wf, first.registry(), WithScriptCompiler(newTestCompiler()), WithCheckpointer(first),
		WithActivityLogger(&lostEntry{&first.crashRig, 3}))
	require.NoError(t, err)
	res, err = exec.Execute(t.Context())
	require.NoError(t, err)
	require.Equal(t, ExecutionStatusFailed, res.Status)
	second := &itemRig{crashRig: *newest(&first.crashRig)}
	noRunError(t, runPasses(t, second.registry(), &second.crashRig, true, steps))
	require.Equal(t, []string{"three"}, second.ran)
	require.Equal(t, lookedAt, second.done[len(second.done)-1])
}

// An activity may change its item while another branch saves. Only the race
// detector sees the fault.
func TestAnActivityMayChangeItsItem(t *testing.T) {
	reg := resumeRegistry()
	reg.MustRegister(ActivityFunc("change", func(_ Context, p map[string]any) (any, error) {
		m := p["it"].(map[string]any)
		for i := range 200 {
			m[fmt.Sprint(i)] = i
			time.Sleep(10 * time.Microsecond)
		}
		return nil, nil
	}))
	items := []any{map[string]any{"n": 1}, map[string]any{"n": 2}, map[string]any{"n": 3}}
	steps := []*Step{
		fstep("one", "", goToAs("each", "a"), goToAs("s0", "b")),
		{Name: "each", Activity: "change", Each: &Each{Items: items, As: "it"}, Parameters: map[string]any{"it": "${state.it}"}},
	}
	for i := range 20 {
		s := fstep(fmt.Sprintf("s%d", i), "")
		if i < 19 {
			s.Next = []*Edge{goTo(fmt.Sprintf("s%d", i+1))}
		}
		steps = append(steps, s)
	}
	rig := &crashRig{}
	noRunError(t, runPasses(t, reg, rig, false, steps))
}

// The variable of the items gets back the value that it had before the step.
func TestTheItemVariableGetsItsValueBack(t *testing.T) {
	steps := append([]*Step{{Name: "init", Activity: "one", Store: "it", Next: []*Edge{goTo("list")}}}, eachSteps("state.list", 0)...)
	first := &itemRig{}
	noRunError(t, runPasses(t, first.registry(), &first.crashRig, false, steps))
	want := first.done[len(first.done)-1]
	require.Equal(t, "look=[made one made two made three]one two three 1 true", want)
	for i := range first.cps {
		if state := loadedCheckpoint(t, first.cps[i]).BranchStates["main"]; state.CurrentStep == "each" {
			require.Equal(t, "1", fmt.Sprint(state.Variables["it"]), fmt.Sprintf("checkpoint %d", i))
		}
		second := &itemRig{crashRig: crashRig{cps: first.cps, resume: i}}
		noRunError(t, runPasses(t, second.registry(), &second.crashRig, true, steps))
		done := slices.Concat(first.done[:first.seen[i]], second.done)
		require.Equal(t, want, done[len(done)-1], fmt.Sprintf("checkpoint %d", i))
	}
}

// A pause between two passes of a step saves nothing of the first one.
func TestAPauseAfterAnEachStepLeavesNoItems(t *testing.T) {
	steps := eachSteps("state.list", 0)
	steps[1].Next = []*Edge{goToIf("each", `state.sum == "one two three "`), goToIf("look", `state.sum != "one two three "`)}
	rig := &itemRig{}
	reg := rig.registry()
	inner, _ := reg.Get("item")
	steps[1].Activity = "pausing"
	var exec *Execution
	reg.MustRegister(ActivityFunc("pausing", func(ctx Context, p map[string]any) (any, error) {
		if len(rig.ran) == 2 {
			require.NoError(t, exec.PauseBranch("main", "hold"))
		}
		return inner.Execute(ctx, p)
	}))
	wf, err := New(Options{Name: "pause", Steps: steps})
	require.NoError(t, err)
	exec, err = NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()), WithCheckpointer(rig), WithExecutionID("pause"))
	require.NoError(t, err)
	res, err := exec.Execute(t.Context())
	require.NoError(t, err)
	require.Equal(t, ExecutionStatusPaused, res.Status)
	require.Equal(t, []string{"one", "two", "three"}, rig.ran)
	state := loadedCheckpoint(t, rig.cps[len(rig.cps)-1]).BranchStates["main"]
	require.Equal(t, "each", state.CurrentStep)
	require.True(t, state.Each == nil, "the second pass begins with the first item")
}

// A value that a step or an item stored stays when the run stops before the
// next one, also under a name that the join of the round before wrote.
func TestAResumeKeepsWhatWasStoredOverAJoin(t *testing.T) {
	for name, each := range map[string]*Each{"a step": nil, "an item": {Items: []any{"one", "two"}, As: "it"}} {
		t.Run(name, func(t *testing.T) {
			put := &Step{Name: "sa", Activity: "put", Each: each, Next: []*Edge{goTo("mid")}}
			if each != nil {
				put.Parameters = map[string]any{"it": "${state.it}"}
			}
			steps := append([]*Step{
				{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}},
				fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
				put, fstep("mid", "", goTo("merge")), fstep("sb", "", goTo("merge")),
				meet("merge", goTo("look"), "a", "b"),
				{Name: "look", Activity: "look", Next: []*Edge{goTo("count")}}, fstep("end", ""),
			}, again(2, "fork")...)
			run := func(rig *crashRig, resume bool) (seen []string) {
				reg := resumeRegistry()
				reg.MustRegister(ActivityFunc("put", func(ctx Context, p map[string]any) (any, error) {
					if p["it"] != "two" {
						ctx.Set("b", map[string]any{"id": 7})
					}
					return nil, nil
				}))
				reg.MustRegister(ActivityFunc("look", func(ctx Context, _ map[string]any) (any, error) {
					a, _ := ctx.Get("a")
					id, _ := getNestedField(a.(map[string]any), "b.id")
					seen = append(seen, fmt.Sprint(id))
					return nil, nil
				}))
				noRunError(t, runPasses(t, reg, rig, resume, steps))
				return seen
			}
			first := &crashRig{}
			require.Equal(t, []string{"7", "7"}, run(first, false))
			for i := range first.cps {
				for _, id := range run(&crashRig{cps: first.cps, resume: i}, true) {
					require.Equal(t, "7", id, fmt.Sprintf("checkpoint %d", i))
				}
			}
		})
	}
}
