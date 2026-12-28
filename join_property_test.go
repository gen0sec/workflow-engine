package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// propShape is a workflow whose outcome does not depend on timing. pinned
// holds steps that always take longer than the rest, where the shape needs
// one branch to be late.
type propShape struct {
	name    string
	steps   func() []*Step
	pinned  map[string]int
	durable bool // sleeps or pauses: run with suspends instead of crash points
	// A join with a Count lets the first branches go on. After a resume the
	// branch that arrived before the crash arrives again, so which one goes on
	// is not fixed.
	noResume bool
	// afters is how often the step "after" runs, written down by hand.
	afters int
}

// propRecorder collects what a run did.
type propRecorder struct {
	mu     sync.Mutex
	afters []string
}

func (r *propRecorder) last() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.afters) == 0 {
		return ""
	}
	return r.afters[len(r.afters)-1]
}

func propRegistry(delays map[string]int, rec *propRecorder) *ActivityRegistry {
	reg := NewActivityRegistry()
	reg.MustRegister(ActivityFunc("w", func(_ Context, p map[string]any) (any, error) {
		name := fmt.Sprint(p["text"])
		time.Sleep(time.Duration(delays[name]) * time.Millisecond)
		return name, nil
	}))
	reg.MustRegister(ActivityFunc("one", func(Context, map[string]any) (any, error) { return 1, nil }))
	reg.MustRegister(ActivityFunc("add", func(_ Context, p map[string]any) (any, error) {
		n, err := strconv.Atoi(fmt.Sprint(p["n"]))
		return n + 1, err
	}))
	reg.MustRegister(ActivityFunc("after", func(ctx Context, _ map[string]any) (any, error) {
		view := map[string]any{}
		for _, k := range ctx.Keys() {
			view[k], _ = ctx.Get(k)
		}
		data, err := json.Marshal(view)
		if err != nil {
			return nil, err
		}
		rec.mu.Lock()
		rec.afters = append(rec.afters, string(data))
		rec.mu.Unlock()
		return nil, nil
	}))
	return reg
}

// propSteps turns the test activities into "w", which sleeps as long as the
// delays of the run say.
func propSteps(steps []*Step) []*Step {
	for _, s := range steps {
		if s.Activity == "say" || s.Activity == "slow" {
			s.Activity = "w"
		}
	}
	return steps
}

func propDelays(sh propShape, rng *rand.Rand) map[string]int {
	delays := map[string]int{}
	for _, s := range sh.steps() {
		delays[s.Name] = rng.Intn(5) + sh.pinned[s.Name]
	}
	return delays
}

func propRun(t *testing.T, sh propShape, delays map[string]int, rec *propRecorder, rig Checkpointer, logger ActivityLogger, resume string) (*Execution, *ExecutionResult) {
	t.Helper()
	wf, err := New(Options{Name: "prop", Steps: propSteps(sh.steps())})
	require.NoError(t, err)
	opts := []ExecutionOption{WithScriptCompiler(newTestCompiler()), WithCheckpointer(rig)}
	if logger != nil {
		opts = append(opts, WithActivityLogger(logger))
	}
	exec, err := NewExecution(wf, propRegistry(delays, rec), opts...)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var with []ExecuteOption
	if resume != "" {
		with = append(with, ResumeFrom(resume))
	}
	res, err := exec.Execute(ctx, with...)
	require.NoError(t, err)
	return exec, res
}

// propDurable runs a shape that sleeps or pauses, resuming it until it ends.
func propDurable(t *testing.T, sh propShape, delays map[string]int, rec *propRecorder) *ExecutionResult {
	t.Helper()
	cp := newSpikeMemoryCheckpointer()
	exec, res := propRun(t, sh, delays, rec, cp, nil, "")
	for i := 0; i < 40 && (res.Status == ExecutionStatusSuspended || res.Status == ExecutionStatusPaused); i++ {
		if res.Status == ExecutionStatusPaused {
			for _, b := range res.Suspension.SuspendedBranches {
				if b.Reason == SuspensionReasonPaused {
					require.NoError(t, UnpauseBranchInCheckpoint(context.Background(), cp, exec.ID(), b.BranchID))
				}
			}
		} else {
			time.Sleep(35 * time.Millisecond)
		}
		_, res = propRun(t, sh, delays, rec, cp, nil, exec.ID())
	}
	return res
}

func propCounts(done []string) map[string]int {
	counts := map[string]int{}
	for _, d := range done {
		counts[d]++
	}
	return counts
}

func propShapes() []propShape {
	named := JoinConfig{Branches: []string{"left", "right"}}
	rest := func() []*Step {
		steps := roundLoop(named, "say", "slow")
		steps[4].Next = []*Edge{{Step: "rest"}}
		return append(steps, &Step{Name: "rest", Activity: "say", Parameters: map[string]any{"text": "rest"}, Store: "rest", Next: []*Edge{{Step: "after"}}})
	}
	sleepRight := func(step *Step) func() []*Step {
		return func() []*Step {
			steps := loopSteps(named, "")
			step.Next = []*Edge{{Step: "merge"}}
			steps[3] = step
			return steps
		}
	}
	lateFork := func() []*Step {
		afork := &Step{Name: "afork", Activity: "say", Parameters: map[string]any{"text": "afork"},
			Next: []*Edge{{Step: "a1", BranchName: "a1"}, {Step: "a2", BranchName: "a2"}}}
		return []*Step{
			fork("a", "b"), text("a", "slow", "afork"), text("b", "say", "merge"), afork,
			text("a1", "say", "merge"), text("a2", "slow", "merge"),
			join("merge", JoinConfig{Count: 1}, "after"), after(),
		}
	}
	blocked := func() []*Step {
		return []*Step{
			fork("a", "b"), text("a", "slow", "afork"), text("b", "say", "outer"),
			{Name: "afork", Activity: "say", Parameters: map[string]any{"text": "afork"}, Next: []*Edge{{Step: "a1"}, {Step: "a2"}}},
			text("a1", "say", "inner"), text("a2", "slow", "inner"),
			join("inner", JoinConfig{}, "outer"),
			{Name: "outer", Join: &JoinConfig{Branches: []string{"a", "b"}}, Next: []*Edge{{Step: "after"}, {Step: "inner", Condition: "false"}}},
			after(),
		}
	}
	unnamedLoop := func() []*Step {
		start := &Step{Name: "start", Activity: "say", Parameters: map[string]any{"text": "start"}, Store: "first",
			Next: []*Edge{{Step: "s1"}, {Step: "s2"}}}
		return []*Step{
			{Name: "init", Activity: "one", Store: "round", Next: []*Edge{{Step: "start"}}},
			start, text("s1", "say", "merge"), text("s2", "slow", "merge"),
			join("merge", JoinConfig{}, "after"),
			{Name: "after", Activity: "after", Next: []*Edge{{Step: "count"}}},
			{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round",
				Next: []*Edge{{Step: "start", Condition: "state.round < 4"}}},
		}
	}
	return []propShape{
		{name: "named loop", afters: 3, steps: func() []*Step { return loopSteps(named, "") }},
		{name: "all loop", afters: 3, steps: func() []*Step { return loopSteps(JoinConfig{}, "") }},
		{name: "count loop", afters: 3, steps: func() []*Step { return loopSteps(JoinConfig{Count: 2}, "") }},
		{name: "lanes, join, rest, back", afters: 3, steps: rest},
		{name: "inner loop in outer join", afters: 1, steps: func() []*Step { return nestedLoop("say", "say") }},
		{name: "unnamed join in a named one", afters: 1, steps: blocked},
		{name: "count with a late fork", afters: 1, steps: lateFork, pinned: map[string]int{"a": 25}, noResume: true},
		{name: "unnamed forks in a loop", afters: 3, steps: unnamedLoop},
		{name: "sleep in a looped branch", afters: 3, durable: true,
			steps: sleepRight(&Step{Name: "right", Sleep: &SleepConfig{Duration: 20 * time.Millisecond}})},
		{name: "pause in a looped branch", afters: 3, durable: true,
			steps: sleepRight(&Step{Name: "right", Pause: &PauseConfig{Reason: "check"}})},
	}
}

// Every shape gives the same result for every timing, and the same result
// after a resume from every checkpoint. The step that was running at the
// checkpoint may run again.
func TestShapesGiveTheSameResultForEveryTiming(t *testing.T) {
	runs := 12
	if testing.Short() {
		runs = 3
	}
	for _, sh := range propShapes() {
		t.Run(sh.name, func(t *testing.T) {
			var refAfters []string
			var refCounts map[string]int
			ordered := sh.steps
			for n := 0; n < runs; n++ {
				seed := int64(n + 1)
				rng := rand.New(rand.NewSource(seed))
				// The order of the steps in the definition changes nothing.
				sh.steps = func() []*Step { return shuffled(ordered(), rand.New(rand.NewSource(seed))) }
				delays := propDelays(sh, rng)
				rec := &propRecorder{}
				var done []string
				var res *ExecutionResult
				var rig *crashRig
				if sh.durable {
					res = propDurable(t, sh, delays, rec)
				} else {
					rig = &crashRig{}
					_, res = propRun(t, sh, delays, rec, rig, rig, "")
					done = rig.done
				}
				if res.Status != ExecutionStatusCompleted {
					t.Fatalf("seed %d, delays %v: status %s: %v", seed, delays, res.Status, res.Error)
				}
				if len(rec.afters) != sh.afters {
					t.Fatalf("seed %d, delays %v: after ran %d times, want %d", seed, delays, len(rec.afters), sh.afters)
				}
				if refAfters == nil {
					refAfters = rec.afters
					refCounts = propCounts(done)
				}
				if !slices.Equal(refAfters, rec.afters) {
					t.Fatalf("seed %d, delays %v: the join saw\n%v\nwant\n%v", seed, delays, rec.afters, refAfters)
				}
				if !sh.durable {
					if got := propCounts(done); fmt.Sprint(got) != fmt.Sprint(refCounts) {
						t.Fatalf("seed %d, delays %v: steps ran %v, want %v", seed, delays, got, refCounts)
					}
				}
				if sh.durable || sh.noResume || n >= 3 {
					continue
				}
				for i := range rig.cps {
					resumed := &crashRig{cps: rig.cps, resume: i}
					rrec := &propRecorder{}
					_, rres := propRun(t, sh, delays, rrec, resumed, resumed, "crashed")
					if rres.Status != ExecutionStatusCompleted {
						t.Fatalf("seed %d, checkpoint %d: resume ended %s: %v", seed, i, rres.Status, rres.Error)
					}
					if len(rig.done) > 0 && rrec.last() != "" && propNoIDs(rrec.last()) != propNoIDs(rec.last()) {
						t.Fatalf("seed %d, checkpoint %d: last join saw %s, want %s", seed, i, rrec.last(), rec.last())
					}
					before := propCounts(rig.done[:rig.seen[i]])
					for k, v := range propCounts(resumed.done) {
						before[k] += v
					}
					excess := 0
					for k, want := range refCounts {
						if before[k] < want {
							t.Fatalf("seed %d, checkpoint %d: %s ran %d times, want %d", seed, i, k, before[k], want)
						}
						excess += before[k] - want
					}
					if excess > 3 {
						t.Fatalf("seed %d, checkpoint %d: %d repeated runs", seed, i, excess)
					}
				}
			}
		})
	}
}

var propIDNumber = regexp.MustCompile(`-[0-9]+"`)

// propNoIDs hides the number in the id of an unnamed branch. The counter that
// makes it is saved with each checkpoint, also when it was raised for a branch
// that was not registered yet, so a resumed run can skip a number.
func propNoIDs(view string) string { return propIDNumber.ReplaceAllString(view, `-N"`) }
