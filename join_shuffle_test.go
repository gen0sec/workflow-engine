package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// shuffleShape is a workflow with the result written down by hand. The order
// of its steps (the first one is the start) must not change that result.
type shuffleShape struct {
	name  string
	steps func() []*Step
	// counts is how often each step ran. Steps not named here are joins.
	counts map[string]int
	// branches are the branches the output may be read from. It is empty where
	// a late branch can end after the one that went on to the end.
	branches []string
	// mayStall allows the clear "cannot complete" error after a resume from a
	// checkpoint without start numbers, where a scope may be unknown.
	mayStall bool
}

func shuffleRegistry(afters *atomic.Int32) *ActivityRegistry {
	reg := NewActivityRegistry()
	say := func(_ Context, p map[string]any) (any, error) { return p["text"], nil }
	reg.MustRegister(ActivityFunc("say", say))
	reg.MustRegister(ActivityFunc("slow", func(ctx Context, p map[string]any) (any, error) {
		time.Sleep(25 * time.Millisecond)
		return say(ctx, p)
	}))
	reg.MustRegister(ActivityFunc("last", func(ctx Context, p map[string]any) (any, error) {
		time.Sleep(70 * time.Millisecond)
		return say(ctx, p)
	}))
	reg.MustRegister(ActivityFunc("after", func(Context, map[string]any) (any, error) {
		afters.Add(1)
		return nil, nil
	}))
	reg.MustRegister(ActivityFunc("one", func(Context, map[string]any) (any, error) { return 1, nil }))
	reg.MustRegister(ActivityFunc("add", func(_ Context, p map[string]any) (any, error) {
		n, err := strconv.Atoi(fmt.Sprint(p["n"]))
		return n + 1, err
	}))
	return reg
}

func shuffleEnd() *Step {
	return &Step{Name: "end", Activity: "last", Parameters: map[string]any{"text": "end"}, Store: "fin"}
}

// shuffleRun runs steps, fresh or from the checkpoints of rig.
func shuffleRun(t *testing.T, sh shuffleShape, steps []*Step, rig *crashRig, resume string) (*ExecutionResult, *finishRecorder, int32) {
	t.Helper()
	opts := Options{Name: "shuffle", Steps: steps}
	if len(sh.branches) > 0 {
		opts.Outputs = []*Output{{Name: "fin", Variable: "fin", Branches: sh.branches}}
	}
	wf, err := New(opts)
	require.NoError(t, err)
	var afters atomic.Int32
	rec := &finishRecorder{}
	exec, err := NewExecution(wf, shuffleRegistry(&afters), WithScriptCompiler(newTestCompiler()),
		WithCheckpointer(rig), WithActivityLogger(rig), WithExecutionCallbacks(rec))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var with []ExecuteOption
	if resume != "" {
		with = append(with, ResumeFrom(resume))
	}
	res, err := exec.Execute(ctx, with...)
	require.NoError(t, err)
	if len(sh.branches) == 0 {
		res.Outputs = map[string]any{}
		for _, b := range loadedCheckpoint(t, rig.cps[len(rig.cps)-1]).BranchStates {
			if fin, ok := b.Variables["fin"]; ok {
				res.Outputs["fin"] = fin
			}
		}
	}
	return res, rec, afters.Load()
}

func shuffled(steps []*Step, rng *rand.Rand) []*Step {
	out := append([]*Step{steps[0]}, steps[1:]...)
	rng.Shuffle(len(out)-1, func(i, j int) { out[i+1], out[j+1] = out[j+1], out[i+1] })
	return out
}

func stepNames(steps []*Step) string {
	names := make([]string, len(steps))
	for i, s := range steps {
		names[i] = s.Name
	}
	return strings.Join(names, " ")
}

// withoutStarts removes the start numbers from a saved checkpoint, as an
// older version saved it.
func withoutStarts(t *testing.T, data []byte) []byte {
	t.Helper()
	var doc any
	require.NoError(t, json.Unmarshal(data, &doc))
	var strip func(v any)
	strip = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			for _, k := range []string{"start", "origins", "parent_start", "start_counter"} {
				delete(x, k)
			}
			for _, c := range x {
				strip(c)
			}
		case []any:
			for _, c := range x {
				strip(c)
			}
		}
	}
	strip(doc)
	out, err := json.Marshal(doc)
	require.NoError(t, err)
	return out
}

func shuffleNested(levels int, pass bool) func() []*Step {
	return func() []*Step {
		order := []string{"j1", "j2"}
		if levels == 3 {
			order = append(order, "j3")
		}
		if pass {
			order = append(order, "pass")
		}
		steps := nestedJoinSteps(levels, pass, order)
		for _, s := range steps {
			if s.Name == "count" {
				s.Next = append(s.Next, &Edge{Step: "end", Condition: "state.round >= 3"})
			}
		}
		return append(steps, shuffleEnd())
	}
}

// unnamedBranches lists the ids that the unnamed branches of a loop can get.
func unnamedBranches() []string {
	out := []string{"main", "a", "b"}
	for n := 1; n <= 12; n++ {
		out = append(out, fmt.Sprintf("a-%d", n))
		for m := 1; m <= 12; m++ {
			out = append(out, fmt.Sprintf("a-%d-%d", n, m))
		}
	}
	return out
}

func shuffleShapes() []shuffleShape {
	once := func(names ...string) map[string]int {
		m := map[string]int{"end": 1}
		for _, n := range names {
			m[n] = 1
		}
		return m
	}
	twice := func(names ...string) map[string]int {
		m := map[string]int{"end": 1, "init": 1}
		for _, n := range names {
			if n != "init" {
				m[n] = 2
			}
		}
		return m
	}
	late := func() []*Step {
		return []*Step{
			fork("a", "b"), text("a", "slow", "merge"), text("b", "say", "merge"),
			join("merge", JoinConfig{Branches: []string{"a", "b"}, Count: 1}, "after"),
			{Name: "after", Activity: "after", Next: []*Edge{{Step: "end"}}}, shuffleEnd(),
		}
	}
	lateInner := func() []*Step {
		afork := &Step{Name: "afork", Activity: "say", Parameters: map[string]any{"text": "afork"},
			Next: []*Edge{{Step: "a1", BranchName: "a1"}, {Step: "a2", BranchName: "a2"}}}
		return []*Step{
			fork("a", "b"), text("a", "slow", "afork"), text("b", "say", "merge"), afork,
			text("a1", "say", "inner"), text("a2", "slow", "inner"),
			join("inner", JoinConfig{Branches: []string{"a1", "a2"}}, "merge"),
			join("merge", JoinConfig{Branches: []string{"a", "b"}, Count: 1}, "after"),
			{Name: "after", Activity: "after", Next: []*Edge{{Step: "end"}}}, shuffleEnd(),
		}
	}
	startedEarlier := func() []*Step {
		return []*Step{
			fork("a", "b"),
			{Name: "a", Activity: "say", Parameters: map[string]any{"text": "a"}, Next: []*Edge{
				{Step: "a1", BranchName: "a1"}, {Step: "a2", BranchName: "a2"}}},
			text("a1", "slow", "a1b"), text("a2", "slow", "a2b"),
			text("a1b", "slow", "merge"), text("a2b", "slow", "merge"), text("b", "slow", "merge"),
			join("merge", JoinConfig{Branches: []string{"a", "b"}, Count: 1}, "after"),
			{Name: "after", Activity: "after", Next: []*Edge{{Step: "end"}}}, shuffleEnd(),
		}
	}
	named3 := func() []*Step {
		return []*Step{
			fork("a", "b"),
			text("a", "slow", "af"), text("b", "say", "jab"),
			{Name: "af", Activity: "say", Parameters: map[string]any{"text": "af"}, Next: []*Edge{
				{Step: "x", BranchName: "x"}, {Step: "y", BranchName: "y"}}},
			text("y", "slow", "jxy"),
			text("x", "say", "xf"),
			{Name: "xf", Activity: "say", Parameters: map[string]any{"text": "xf"}, Next: []*Edge{
				{Step: "p", BranchName: "p"}, {Step: "q", BranchName: "q"}}},
			text("p", "say", "jpq"), text("q", "slow", "jpq"),
			join("jpq", JoinConfig{Branches: []string{"p", "q"}}, "jxy"),
			join("jxy", JoinConfig{Branches: []string{"x", "y"}}, "jab"),
			join("jab", JoinConfig{Branches: []string{"a", "b"}}, "after"),
			{Name: "after", Activity: "after", Next: []*Edge{{Step: "end"}}}, shuffleEnd(),
		}
	}
	return []shuffleShape{
		{name: "late branch of a count join", steps: late,
			counts: once("start", "a", "b", "after")},
		{name: "inner join of a late branch", steps: lateInner,
			counts: once("start", "a", "b", "afork", "a1", "a2", "after")},
		{name: "branches started before a count join went on", steps: startedEarlier,
			counts: once("start", "a", "b", "a1", "a2", "a1b", "a2b", "after")},
		{name: "three named levels", steps: named3, branches: []string{"a", "b", "x", "y", "p", "q"},
			counts: once("start", "a", "b", "af", "x", "y", "xf", "p", "q", "after")},
		{name: "two unnamed levels in a loop", steps: shuffleNested(2, false), branches: unnamedBranches(),
			counts: twice("init", "start", "a", "b", "afork", "a1", "a2", "after", "count"), mayStall: true},
		{name: "three unnamed levels in a loop", steps: shuffleNested(3, false), branches: unnamedBranches(),
			counts: twice("init", "start", "a", "b", "afork", "a1", "a2", "c1", "c2", "after", "count"), mayStall: true},
		{name: "a count join on the way", steps: shuffleNested(2, true), branches: unnamedBranches(),
			counts: twice("init", "start", "a", "b", "afork", "a1", "a2", "after", "count"), mayStall: true},
		{name: "three levels and a count join", steps: shuffleNested(3, true), branches: unnamedBranches(),
			counts: twice("init", "start", "a", "b", "afork", "a1", "a2", "c1", "c2", "after", "count"), mayStall: true},
	}
}

func shuffleCounts(done []string) map[string]int {
	m := map[string]int{}
	for _, d := range done {
		m[strings.SplitN(d, "=", 2)[0]]++
	}
	return m
}

func checkShuffleResult(t *testing.T, label string, sh shuffleShape, res *ExecutionResult, counts map[string]int) {
	t.Helper()
	if res.Status != ExecutionStatusCompleted {
		t.Fatalf("%s: ended %s: %v", label, res.Status, res.Error)
	}
	require.Equal(t, "end", fmt.Sprint(res.Outputs["fin"]))
	for step, want := range sh.counts {
		if counts[step] < want {
			t.Fatalf("%s: %s ran %d times, want %d", label, step, counts[step], want)
		}
	}
}

// The order of the steps in the definition does not change what a run does,
// before or after a resume.
func TestTheOrderOfTheStepsChangesNoResult(t *testing.T) {
	orders, resumes := 6, 1
	if testing.Short() {
		orders = 2
	}
	for _, sh := range shuffleShapes() {
		t.Run(sh.name, func(t *testing.T) {
			for n := 0; n < orders; n++ {
				seed := int64(n + 1)
				steps := shuffled(sh.steps(), rand.New(rand.NewSource(seed)))
				label := fmt.Sprintf("seed %d, order [%s]", seed, stepNames(steps))
				rig := &crashRig{}
				res, rec, _ := shuffleRun(t, sh, steps, rig, "")
				checkShuffleResult(t, label, sh, res, shuffleCounts(rig.done))
				for step, want := range sh.counts {
					if got := shuffleCounts(rig.done)[step]; got != want {
						t.Fatalf("%s: %s ran %d times, want %d", label, step, got, want)
					}
				}
				require.Equal(t, []ExecutionStatus{ExecutionStatusCompleted}, rec.finished)
				if n >= resumes {
					continue
				}
				for i := range rig.cps {
					if testing.Short() && i%3 != 0 {
						continue
					}
					for _, strip := range []bool{false, i%3 == 0} {
						cps := rig.cps
						if strip {
							cps = nil
							for _, data := range rig.cps {
								cps = append(cps, withoutStarts(t, data))
							}
						}
						resumed := &crashRig{cps: cps, resume: i}
						rres, rrec, _ := shuffleRun(t, sh, steps, resumed, "crashed")
						where := fmt.Sprintf("%s, checkpoint %d, stripped %v", label, i, strip)
						if strip && rres.Status == ExecutionStatusFailed && sh.mayStall &&
							strings.Contains(fmt.Sprint(rres.Error), "cannot complete") {
							continue
						}
						counts := shuffleCounts(rig.done[:rig.seen[i]])
						for k, v := range shuffleCounts(resumed.done) {
							counts[k] += v
						}
						checkShuffleResult(t, where, sh, rres, counts)
						// A step that was running at the crash may run again, and so
						// may the step after it, when the checkpoint is older than the
						// branch. Each running branch accounts for two repeats at most: its
						// step and the next one.
						wf := loadedCheckpoint(t, cps[i])
						allowed, running := map[string]int{}, 0
						for _, b := range wf.BranchStates {
							if b.Status != ExecutionStatusRunning {
								continue
							}
							running++
							allowed[b.CurrentStep]++
							if cur, ok := resumedWorkflowStep(steps, b.CurrentStep); ok {
								for _, next := range cur.successors() {
									allowed[next]++
								}
							}
						}
						excess := 0
						for k, want := range sh.counts {
							if counts[k] > want+allowed[k] {
								t.Fatalf("%s: %s ran %d times, want %d and at most %d repeats: %v", where, k, counts[k], want, allowed[k], counts)
							}
							excess += max(0, counts[k]-want)
						}
						if excess > 2*running {
							t.Fatalf("%s: %d repeated runs, %d branches running at the crash: %v", where, excess, running, counts)
						}
						if loadedCheckpoint(t, cps[i]).Status == ExecutionStatusCompleted {
							continue
						}
						require.Equal(t, []ExecutionStatus{ExecutionStatusCompleted}, rrec.finished)
						require.True(t, len(resumed.cps) > 0, where+": no final checkpoint")
						last := loadedCheckpoint(t, resumed.cps[len(resumed.cps)-1])
						if last.Status != ExecutionStatusCompleted {
							t.Fatalf("%s: last checkpoint is %s", where, last.Status)
						}
					}
				}
			}
		})
	}
}

// Every order of the steps of a small shape gives the same result.
func TestEveryOrderOfASmallShapeGivesTheSameResult(t *testing.T) {
	if testing.Short() {
		t.Skip("120 runs")
	}
	sh := shuffleShapes()[0]
	steps := sh.steps()
	names := make([]string, len(steps)-1)
	for i, s := range steps[1:] {
		names[i] = s.Name
	}
	for _, order := range permutations(names) {
		byName := map[string]*Step{}
		for _, s := range sh.steps() {
			byName[s.Name] = s
		}
		ordered := []*Step{byName["start"]}
		for _, n := range order {
			ordered = append(ordered, byName[n])
		}
		rig := &crashRig{}
		res, rec, _ := shuffleRun(t, sh, ordered, rig, "")
		checkShuffleResult(t, "order "+strings.Join(order, " "), sh, res, shuffleCounts(rig.done))
		require.Equal(t, []ExecutionStatus{ExecutionStatusCompleted}, rec.finished)
	}
}

func resumedWorkflowStep(steps []*Step, name string) (*Step, bool) {
	for _, s := range steps {
		if s.Name == name {
			return s, true
		}
	}
	return nil, false
}
