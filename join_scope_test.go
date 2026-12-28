package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

func loadedCheckpoint(t *testing.T, data []byte) *Checkpoint {
	t.Helper()
	var cp Checkpoint
	require.NoError(t, json.Unmarshal(data, &cp))
	return &cp
}

// A resume starts the late branches of a join again. They stay late.
func TestAResumeKeepsTheLateBranchesOfACountJoin(t *testing.T) {
	steps := func() []*Step {
		return []*Step{
			fork("a", "b"),
			text("a", "slow", "merge"),
			text("b", "say", "merge"),
			join("merge", JoinConfig{Branches: []string{"a", "b"}, Count: 1}, "after"),
			{Name: "after", Activity: "after", Next: []*Edge{{Step: "last"}}},
			text("last", "say", "end"),
			{Name: "end", Activity: "say", Parameters: map[string]any{"text": "end"}},
		}
	}
	rig := &crashRig{}
	j := &joinRun{steps: steps()}
	_, res := j.execute(t, rig, "")
	noRunError(t, res)
	require.Equal(t, int32(1), j.after.Load())

	checked := 0
	for i, data := range rig.cps {
		cp := loadedCheckpoint(t, data)
		js := cp.JoinStates["merge"]
		if js == nil || !slices.Contains(js.Late, "a") {
			continue
		}
		past := false
		for _, b := range cp.BranchStates {
			if b.CurrentStep == "last" || b.CurrentStep == "end" {
				past = true
			}
		}
		if !past {
			continue
		}
		checked++
		again := &joinRun{steps: steps()}
		_, rres := again.execute(t, &crashRig{cps: rig.cps, resume: i}, "crashed")
		noRunError(t, rres)
		if n := again.after.Load(); n != 0 {
			t.Fatalf("checkpoint %d: the step after the join ran %d times after the resume", i, n)
		}
	}
	require.True(t, checked > 0, "no checkpoint with a late branch past the join")
}

// A late branch forks into two that meet at an inner join. The branch that
// goes on after it is late as well.
func TestTheBranchThatGoesOnAfterAnInnerJoinOfALateBranchIsLate(t *testing.T) {
	afork := &Step{Name: "afork", Activity: "say", Parameters: map[string]any{"text": "afork"},
		Next: []*Edge{{Step: "a1", BranchName: "a1"}, {Step: "a2", BranchName: "a2"}}}
	j := &joinRun{steps: []*Step{
		fork("a", "b"),
		text("a", "slow", "afork"),
		text("b", "say", "merge"),
		afork,
		text("a1", "say", "inner"),
		text("a2", "slow", "inner"),
		join("inner", JoinConfig{Branches: []string{"a1", "a2"}}, "merge"),
		join("merge", JoinConfig{Branches: []string{"a", "b"}, Count: 1}, "after"),
		after(),
	}}
	_, res := j.execute(t, nil, "")
	noRunError(t, res)
	require.Equal(t, int32(1), j.after.Load())
}

// The branches that a named branch started before the join went on are late.
func TestBranchesStartedBeforeACountJoinWentOnAreLate(t *testing.T) {
	j := &joinRun{steps: []*Step{
		fork("a", "b"),
		{Name: "a", Activity: "say", Parameters: map[string]any{"text": "a"}, Next: []*Edge{
			{Step: "a1", BranchName: "a1"}, {Step: "a2", BranchName: "a2"},
		}},
		text("a1", "slow", "a1b"),
		text("a2", "slow", "a2b"),
		text("a1b", "slow", "merge"),
		text("a2b", "slow", "merge"),
		text("b", "slow", "merge"),
		join("merge", JoinConfig{Branches: []string{"a", "b"}, Count: 1}, "after"),
		after(),
	}}
	_, res := j.execute(t, nil, "")
	noRunError(t, res)
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, int32(1), j.after.Load())
}

// nestedJoinSteps builds a loop of two rounds in which one side of a fork
// forks again and the parts meet at inner joins on their way to an outer one.
// order lists the joins in the order in which the workflow defines them.
func nestedJoinSteps(levels int, pass bool, order []string) []*Step {
	say := func(name, activity, next string) *Step {
		return &Step{Name: name, Activity: activity, Parameters: map[string]any{"text": name}, Store: "said", Next: []*Edge{{Step: next}}}
	}
	unnamed := func(name string, next ...string) *Step {
		s := &Step{Name: name, Activity: "say", Parameters: map[string]any{"text": name}}
		for _, n := range next {
			s.Next = append(s.Next, &Edge{Step: n})
		}
		return s
	}
	bNext := "j1"
	if pass {
		bNext = "pass"
	}
	steps := []*Step{
		{Name: "init", Activity: "one", Store: "round", Next: []*Edge{{Step: "start"}}},
		fork("a", "b"),
		say("a", "slow", "afork"),
		say("b", "say", bNext),
		{Name: "after", Activity: "after", Next: []*Edge{{Step: "count"}}},
		{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round",
			Next: []*Edge{{Step: "start", Condition: "state.round < 3"}}},
	}
	joins := map[string]*Step{
		"j1":   join("j1", JoinConfig{}, "after"),
		"pass": join("pass", JoinConfig{Count: 1}, "j1"),
	}
	if levels == 2 {
		steps = append(steps, unnamed("afork", "a1", "a2"), say("a1", "say", "j2"), say("a2", "slow", "j2"))
		joins["j2"] = join("j2", JoinConfig{}, "j1")
	} else {
		steps = append(steps, unnamed("afork", "a1", "a2"), unnamed("a1", "c1", "c2"),
			say("c1", "say", "j3"), say("c2", "slow", "j3"), say("a2", "slow", "j2"))
		joins["j3"] = join("j3", JoinConfig{}, "j2")
		joins["j2"] = join("j2", JoinConfig{}, "j1")
	}
	for _, name := range order {
		steps = append(steps, joins[name])
	}
	return steps
}

func permutations(items []string) [][]string {
	if len(items) <= 1 {
		return [][]string{slices.Clone(items)}
	}
	var out [][]string
	for i := range items {
		rest := slices.Concat(items[:i:i], items[i+1:])
		for _, p := range permutations(rest) {
			out = append(out, append([]string{items[i]}, p...))
		}
	}
	return out
}

// The order of the steps in the definition does not change the result.
func TestNestedJoinsInALoopDoNotDependOnTheOrderOfTheSteps(t *testing.T) {
	cases := map[string]struct {
		levels int
		pass   bool
		joins  []string
	}{
		"two levels":                  {2, false, []string{"j1", "j2"}},
		"three levels":                {3, false, []string{"j1", "j2", "j3"}},
		"a count join on the way":     {2, true, []string{"j1", "j2", "pass"}},
		"three levels and a count on": {3, true, []string{"j1", "j2", "j3", "pass"}},
	}
	for name, c := range cases {
		for _, order := range permutations(c.joins) {
			t.Run(fmt.Sprint(name, " ", order), func(t *testing.T) {
				j := &joinRun{steps: nestedJoinSteps(c.levels, c.pass, order)}
				_, res := j.execute(t, nil, "")
				noRunError(t, res)
				require.Equal(t, ExecutionStatusCompleted, res.Status)
				require.Equal(t, int32(2), j.after.Load())
			})
		}
	}
}

type finishRecorder struct {
	BaseExecutionCallbacks
	finished []ExecutionStatus
}

func (f *finishRecorder) AfterWorkflowExecution(_ context.Context, e *WorkflowExecutionEvent) {
	f.finished = append(f.finished, e.Status)
}

// A run whose last join ended it is saved as running with every branch
// completed. Resuming it ends it the normal way.
func TestAResumeOfARunThatTheLastJoinEndedFinishesItProperly(t *testing.T) {
	steps := func() []*Step {
		return []*Step{
			fork("left", "right"),
			text("left", "say", "merge"),
			text("right", "slow", "merge"),
			{Name: "merge", Join: &JoinConfig{Branches: []string{"left", "right"}}},
		}
	}
	run := func(rig Checkpointer, resume string) (*ExecutionResult, *finishRecorder) {
		wf, err := New(Options{Name: "ends", Steps: steps(),
			Outputs: []*Output{{Name: "o", Variable: "right.said", Branch: "left"}}})
		require.NoError(t, err)
		reg := NewActivityRegistry()
		reg.MustRegister(ActivityFunc("say", func(_ Context, p map[string]any) (any, error) { return p["text"], nil }))
		reg.MustRegister(ActivityFunc("slow", func(_ Context, p map[string]any) (any, error) {
			time.Sleep(20 * time.Millisecond)
			return p["text"], nil
		}))
		rec := &finishRecorder{}
		exec, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()), WithCheckpointer(rig), WithExecutionCallbacks(rec))
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var with []ExecuteOption
		if resume != "" {
			with = append(with, ResumeFrom(resume))
		}
		res, err := exec.Execute(ctx, with...)
		require.NoError(t, err)
		return res, rec
	}
	rig := &crashRig{}
	res, _ := run(rig, "")
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, "right", fmt.Sprint(res.Outputs["o"]))

	checked := 0
	for i, data := range rig.cps {
		cp := loadedCheckpoint(t, data)
		if cp.Status == ExecutionStatusCompleted {
			continue
		}
		all := len(cp.BranchStates) > 0
		for _, b := range cp.BranchStates {
			all = all && b.Status == ExecutionStatusCompleted
		}
		if !all {
			continue
		}
		checked++
		resumed := &crashRig{cps: rig.cps, resume: i}
		rres, rec := run(resumed, "crashed")
		require.Equal(t, ExecutionStatusCompleted, rres.Status)
		require.Equal(t, "right", fmt.Sprint(rres.Outputs["o"]))
		require.Equal(t, []ExecutionStatus{ExecutionStatusCompleted}, rec.finished)
		require.True(t, len(resumed.cps) > 0, "no final checkpoint")
		last := loadedCheckpoint(t, resumed.cps[len(resumed.cps)-1])
		require.Equal(t, ExecutionStatusCompleted, last.Status)
	}
	require.True(t, checked > 0, "no checkpoint of a run that the join ended")
}

// A checkpoint from before the start numbers gets them when it is loaded, so
// that the forks after it know their parent.
func TestLoadingACheckpointGivesEveryBranchAStartNumber(t *testing.T) {
	s := newExecutionState("e", "w", nil)
	s.FromCheckpoint(&Checkpoint{BranchStates: map[string]*BranchState{
		"b": {ID: "b"}, "a": {ID: "a"}, "c": {ID: "c", Start: 7}},
		StartCounter: 7})
	got := s.GetBranchStates()
	require.Equal(t, 7, got["c"].Start)
	require.Equal(t, 8, got["a"].Start)
	require.Equal(t, 9, got["b"].Start)
	s.apply(func(s *executionState) {
		require.Equal(t, 9, s.startCounter)
	})
}

// A checkpoint from before the start numbers still says who forked whom. The
// parent gets the lower number, and the children know it and their origins.
func TestLoadingACheckpointKeepsTheParentsOfItsBranches(t *testing.T) {
	s := newExecutionState("e", "w", nil)
	s.FromCheckpoint(&Checkpoint{BranchStates: map[string]*BranchState{
		"main": {ID: "main"},
		"a":    {ID: "a", ParentID: "main"},
		"a1":   {ID: "a1", ParentID: "a"},
		"b":    {ID: "b", ParentID: "main"},
	}})
	got := s.GetBranchStates()
	for _, id := range []string{"main", "a", "a1", "b"} {
		require.True(t, got[id].Start > 0, id)
	}
	require.True(t, got["main"].Start < got["a"].Start)
	require.True(t, got["a"].Start < got["a1"].Start)
	require.Equal(t, got["main"].Start, got["a"].ParentStart)
	require.Equal(t, got["a"].Start, got["a1"].ParentStart)
	require.Equal(t, got["a"].Start, got["a1"].Origins["a"])
	require.Equal(t, got["main"].Start, got["a1"].Origins["main"])
	require.Equal(t, got["main"].Start, got["b"].Origins["main"])
	require.Equal(t, 0, got["main"].ParentStart)
}

// The branch that goes on is the first to have started, also past nine.
func TestArrivedBranchesAreOrderedByStartNotByText(t *testing.T) {
	step := &Step{Name: "j", Join: &JoinConfig{}}
	states := map[string]*BranchState{}
	for i, id := range []string{"w-9", "w-10", "w-11"} {
		states[id] = &BranchState{ID: id, Start: 10 + i, Status: ExecutionStatusWaiting, CurrentStep: "j"}
	}
	require.Equal(t, []string{"w-9", "w-10", "w-11"}, arrivedIn(step, states))
}

// Two inner joins of the same scope that each lead to an outer join complete
// on their own, whatever the order of the steps.
func TestInnerJoinsOfTheSameScopeDoNotDependOnTheOrderOfTheSteps(t *testing.T) {
	for _, order := range [][]string{{"j1", "j2", "j3", "j4"}, {"j4", "j3", "j2", "j1"}, {"j2", "j1", "j4", "j3"}} {
		t.Run(fmt.Sprint(order), func(t *testing.T) {
			joins := map[string]*Step{
				"j1": join("j1", JoinConfig{}, "j3"),
				"j2": join("j2", JoinConfig{}, "j4"),
				"j3": {Name: "j3", Join: &JoinConfig{}, Next: []*Edge{{Step: "j1", Condition: "false"}, {Step: "after"}}},
				"j4": {Name: "j4", Join: &JoinConfig{}, Next: []*Edge{{Step: "j2", Condition: "false"}, {Step: "after"}}},
			}
			say := func(name, next string) *Step {
				return &Step{Name: name, Activity: "say", Parameters: map[string]any{"text": name}, Next: []*Edge{{Step: next}}}
			}
			steps := []*Step{
				fork("g1", "g2", "a"),
				text("g1", "say", "j3"),
				text("g2", "say", "j4"),
				{Name: "a", Activity: "say", Parameters: map[string]any{"text": "a"}, Next: []*Edge{
					{Step: "a1"}, {Step: "a2"}, {Step: "a3"}, {Step: "a4"},
				}},
				say("a1", "j1"), say("a2", "j1"), say("a3", "j2"), say("a4", "j2"),
			}
			for _, name := range order {
				steps = append(steps, joins[name])
			}
			j := &joinRun{steps: append(steps, after())}
			_, res := j.execute(t, nil, "")
			noRunError(t, res)
			require.Equal(t, ExecutionStatusCompleted, res.Status)
			require.Equal(t, int32(2), j.after.Load())
		})
	}
}
