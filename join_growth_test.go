package workflow

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

func meet(name string, next *Edge, branches ...string) *Step {
	return &Step{Name: name, Join: &JoinConfig{Branches: branches}, Next: []*Edge{next}}
}

// storedAs stores the first branch of a join under key.
func storedAs(key string, join *Step) *Step {
	join.Join.BranchMappings = map[string]string{join.Join.Branches[0]: key}
	return join
}

// growthShapes are loops with a join, where the state of a branch holds what
// the joins of the round before stored.
func growthShapes(rounds int) map[string][]*Step {
	shape := func(steps ...*Step) []*Step {
		return append(append([]*Step{{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}}}, steps...),
			append(again(rounds, "fork"), fstep("end", ""))...)
	}
	mapped := meet("merge", goTo("count"), "a", "b")
	mapped.Join.BranchMappings = map[string]string{"a": "res.left", "b": "res.right"}
	picked := meet("last", goTo("count"), "c", "d")
	picked.Join.BranchMappings = map[string]string{"c.a": "first", "c.b": "second"}
	ab := func() []*Step {
		return []*Step{
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goTo("merge")), fstep("sb", "", goTo("merge")),
		}
	}
	return map[string][]*Step{
		"one join":     shape(append(ab(), meet("merge", goTo("count"), "a", "b"))...),
		"mapped names": shape(append(ab(), mapped)...),
		"two joins in a row": shape(append(ab(),
			meet("merge", goTo("mid"), "a", "b"),
			fstep("mid", "", goToAs("sc", "c"), goToAs("sd", "d")),
			fstep("sc", "", goTo("last")), fstep("sd", "", goTo("last")),
			meet("last", goTo("count"), "c", "d"))...),
		"two joins that store under one key": shape(append(ab(),
			storedAs("res", meet("merge", goTo("mid"), "a", "b")),
			fstep("mid", "", goToAs("sc", "c"), goToAs("sd", "d")),
			fstep("sc", "", goTo("last")), fstep("sd", "", goTo("last")),
			storedAs("res", meet("last", goTo("count"), "c", "d")))...),
		"a join inside a branch": shape(
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goToAs("sx", "x"), goToAs("sy", "y")),
			fstep("sx", "", goTo("inner")), fstep("sy", "", goTo("inner")),
			meet("inner", goTo("merge"), "x", "y"),
			fstep("sb", "", goTo("merge")),
			meet("merge", goTo("count"), "a", "b")),
		"an edge back into one side of a fork": append([]*Step{
			{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}},
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goToAs("sx", "x"), goToAs("sy", "y")),
			fstep("sx", "", goTo("inner")), fstep("sy", "", goTo("inner")),
			meet("inner", goTo("merge"), "x", "y"),
			fstep("sb", "", goTo("merge")),
			meet("merge", goTo("count"), "a", "b"),
			fstep("end", ""),
		}, again(rounds, "sa")...),
		"several branches for one name": shape(
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goToAs("a1", "x1"), goToAs("a2", "x2")),
			fstep("a1", "", goTo("merge")), fstep("a2", "", goTo("merge")), fstep("sb", "", goTo("merge")),
			meet("merge", goTo("count"), "a", "b")),
		"a mapping that picks a stored branch": shape(append(ab(),
			meet("merge", goTo("mid"), "a", "b"),
			fstep("mid", "", goToAs("sc", "c"), goToAs("sd", "d")),
			fstep("sc", "", goTo("last")), fstep("sd", "", goTo("last")),
			picked)...),
		"a join inside a branch, no names listed": shape(
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goToAs("sx", "x"), goToAs("sy", "y")),
			fstep("sx", "", goTo("inner")), fstep("sy", "", goTo("inner")),
			meet("inner", goTo("merge")),
			fstep("sb", "", goTo("merge")),
			meet("merge", goTo("count"))),
	}
}

func lastCheckpointSize(t *testing.T, steps []*Step) int {
	t.Helper()
	rig := &crashRig{}
	res := resumeRun(t, steps, rig, false)
	noRunError(t, res)
	return len(rig.cps[len(rig.cps)-1])
}

// Each round replaces what the joins stored in the round before. The results of
// other joins fill up over the first rounds, and then the size stays.
func TestTheStateOfALoopWithAJoinDoesNotGrow(t *testing.T) {
	few, some, many := growthShapes(8), growthShapes(11), growthShapes(60)
	for name := range few {
		t.Run(name, func(t *testing.T) {
			small := lastCheckpointSize(t, few[name])
			for _, steps := range [][]*Step{some[name], many[name]} {
				if large := lastCheckpointSize(t, steps); large > small+small/10 {
					t.Fatalf("the last checkpoint has %d bytes after 8 rounds and %d later", small, large)
				}
			}
		})
	}
}

// A resume from any checkpoint knows what the joins stored before it.
func TestTheStateOfALoopDoesNotGrowAfterAResume(t *testing.T) {
	for name, steps := range growthShapes(6) {
		t.Run(name, func(t *testing.T) {
			rig := &crashRig{}
			noRunError(t, resumeRun(t, steps, rig, false))
			want := len(rig.cps[len(rig.cps)-1])
			for i := 0; i < len(rig.cps); i += 5 {
				again := &crashRig{cps: rig.cps[:i+1], resume: i}
				noRunError(t, resumeRun(t, steps, again, true))
				if got := len(again.cps[len(again.cps)-1]); got > want+want/10 {
					t.Fatalf("checkpoint %d: %d bytes at the end, and %d without the resume", i, got, want)
				}
			}
		})
	}
}

// Branches without a name get a new one each round, and each keeps its state,
// which holds those before it. The size follows the square of the rounds, and
// does not double with each.
func TestTheStateOfALoopWithoutNamesDoesNotDouble(t *testing.T) {
	size := func(rounds int) int {
		steps := []*Step{
			{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}},
			fstep("fork", "", goTo("sa"), goTo("sb")),
			fstep("sa", "", goTo("merge")), fstep("sb", "", goTo("merge")),
			meet("merge", goTo("count")), fstep("end", ""),
		}
		return lastCheckpointSize(t, append(steps, again(rounds, "fork")...))
	}
	small, large := size(6), size(12)
	if large > 5*small {
		t.Fatalf("the last checkpoint has %d bytes after 6 rounds and %d after 12", small, large)
	}
}

// What the joins of this round stored stays, and so does data that only looks
// like it: a value below a key that no join wrote.
func TestALoopKeepsWhatTheJoinsOfThisRoundStored(t *testing.T) {
	for name, path := range map[string]string{
		"a join inside a branch":                  "a.x.said",
		"two joins that store under one key":      "res.res.said",
		"a join inside a branch, no names listed": "x.said",
	} {
		t.Run(name, func(t *testing.T) { checkKept(t, growthShapes(3)[name], path) })
	}
}

func checkKept(t *testing.T, steps []*Step, path string) {
	t.Helper()
	first := !strings.HasPrefix(path, "res")
	for _, s := range steps {
		switch s.Name {
		case "sx":
			s.Store = "said"
		case "sa":
			if !first {
				s.Store = "said"
			}
		case "sb":
			s.Activity, s.Store = "data", "resp"
		case "count":
			s.Next[0].Step = "look"
		}
	}
	steps = append(steps, &Step{Name: "look", Activity: "after", Next: []*Edge{goTo("fork")}})
	var seen []map[string]any
	reg := resumeRegistry()
	reg.MustRegister(ActivityFunc("data", func(Context, map[string]any) (any, error) {
		return map[string]any{"a": map[string]any{"id": 7}}, nil
	}))
	reg.MustRegister(ActivityFunc("after", func(ctx Context, _ map[string]any) (any, error) {
		state := map[string]any{}
		for _, name := range ctx.Keys() {
			state[name], _ = ctx.Get(name)
		}
		seen = append(seen, state)
		return nil, nil
	}))
	wf, err := New(Options{Name: "keeps", Steps: steps})
	require.NoError(t, err)
	exec, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()))
	require.NoError(t, err)
	res, err := exec.Execute(t.Context())
	require.NoError(t, err)
	noRunError(t, res)
	require.Equal(t, 2, len(seen))
	for i, state := range seen {
		x, _ := getNestedField(state, path)
		want := map[bool]string{true: "sx", false: "sa"}[first]
		require.Equal(t, want, fmt.Sprint(x), fmt.Sprintf("round %d", i+1))
		if first {
			id, _ := getNestedField(state, "b.resp.a.id")
			require.Equal(t, "7", fmt.Sprint(id), fmt.Sprintf("round %d", i+1))
		}
	}
}

// Many joins in one loop do not make a round slow, nor its state much larger
// than that of the joins without a loop.
func TestALoopWithManyJoinsStaysFast(t *testing.T) {
	for _, listed := range []bool{true, false} {
		steps := []*Step{{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("f0")}}, fstep("end", "")}
		const joins = 9
		for i := range joins {
			name := func(s string) string { return fmt.Sprint(s, i) }
			next := fmt.Sprint("f", i+1)
			if i == joins-1 {
				next = "count"
			}
			join := meet(name("merge"), goTo(next))
			if listed {
				join.Join.Branches = []string{name("a"), name("b")}
			}
			steps = append(steps, join,
				fstep(name("f"), "", goToAs(name("sa"), name("a")), goToAs(name("sb"), name("b"))),
				fstep(name("sa"), "", goTo(name("merge"))), fstep(name("sb"), "", goTo(name("merge"))))
		}
		steps = append(steps, again(4, "f0")...)
		start := time.Now()
		res, _, err := runShape(steps, slowNames())
		require.NoError(t, err)
		noRunError(t, res)
		if took := time.Since(start); took > 5*time.Second {
			t.Fatalf("names listed %v: 4 rounds took %s", listed, took)
		}
	}
}

// views returns the variables that "look" sees each time it runs.
func views(t *testing.T, steps []*Step) []map[string]any {
	t.Helper()
	var seen []map[string]any
	reg := resumeRegistry()
	reg.MustRegister(ActivityFunc("data", func(Context, map[string]any) (any, error) {
		return map[string]any{"id": 7, "left": map[string]any{"v": 1}}, nil
	}))
	reg.MustRegister(ActivityFunc("note", func(ctx Context, _ map[string]any) (any, error) {
		v, _ := ctx.Get("a")
		if a, ok := v.(map[string]any); ok {
			a["note"] = "mine"
			ctx.Set("a", a)
		}
		return nil, nil
	}))
	reg.MustRegister(ActivityFunc("look", func(ctx Context, _ map[string]any) (any, error) {
		state := map[string]any{}
		for _, name := range ctx.Keys() {
			state[name], _ = ctx.Get(name)
		}
		seen = append(seen, state)
		return nil, nil
	}))
	wf, err := New(Options{Name: "views", Steps: steps})
	require.NoError(t, err)
	cp := newSpikeMemoryCheckpointer()
	var with []ExecuteOption
	for range 20 {
		exec, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()), WithCheckpointer(cp))
		require.NoError(t, err)
		res, err := exec.Execute(t.Context(), with...)
		require.NoError(t, err)
		if res.Status != ExecutionStatusSuspended && res.Status != ExecutionStatusPaused {
			noRunError(t, res)
			return seen
		}
		if len(with) == 0 {
			with = []ExecuteOption{ResumeFrom(exec.ID())}
		}
		for _, b := range res.Suspension.SuspendedBranches {
			if b.Reason == SuspensionReasonPaused {
				require.NoError(t, UnpauseBranchInCheckpoint(t.Context(), cp, exec.ID(), b.BranchID))
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the run does not end")
	return nil
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

// In the first round nothing is old, so an edge back that is never taken
// changes nothing, wherever it leads.
func TestAnEdgeBackThatIsNotTakenChangesNoState(t *testing.T) {
	steps := func(back string) []*Step {
		look := &Step{Name: "look", Activity: "look", Next: []*Edge{goTo("end")}}
		if back != "" {
			look.Next = append(look.Next, goToIf(back, "false"))
		}
		return []*Step{
			{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}},
			fstep("fork", "", goToAs("sb", "b"), goToAs("sa", "a")),
			fstep("sb", "", goToAs("b1", "bb")), fstep("b1", "", goTo("outer")),
			lasting(20, fstep("sa", "", goToAs("sx", "x"), goToAs("sy", "y"))),
			fstep("sx", "xval", goTo("inner")), fstep("sy", "yval", goTo("inner")),
			meet("inner", goTo("ta"), "x", "y"), fstep("ta", "", goTo("outer")),
			meet("outer", goTo("look"), "a", "b"), look, fstep("end", "")}
	}
	want := asJSON(t, views(t, steps("")))
	require.True(t, strings.Contains(want, `"y":{"round":1,"yval":"sy"}`), want)
	for _, back := range []string{"fork", "sa", "sx", "sb", "b1", "ta"} {
		require.Equal(t, want, asJSON(t, views(t, steps(back))), "edge back to "+back)
	}
}

// A value of the workflow's own is never taken for the result of a join, also
// under a name that a join uses.
func TestALoopKeepsAValueNamedLikeABranch(t *testing.T) {
	data := `{"id":7,"left":{"v":1}}`
	for name, c := range map[string]struct {
		store    string
		unnamed  bool
		mappings map[string]string
		path     string
	}{
		"the branch":                  {store: "a", path: "a.a"},
		"the branch, no names listed": {store: "a", unnamed: true, path: "a.a"},
		"another branch":              {store: "b", path: "a.b"},
		"a mapping":                   {store: "result", mappings: map[string]string{"a": "result"}, path: "result.result"},
		"a mapping with a dot":        {store: "res", mappings: map[string]string{"a": "res.left"}, path: "res.left.res"},
	} {
		t.Run(name, func(t *testing.T) {
			join := meet("merge", goTo("look"), "a", "b")
			if c.unnamed {
				join.Join.Branches = nil
			}
			join.Join.BranchMappings = c.mappings
			seen := views(t, append([]*Step{
				{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}},
				fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
				{Name: "sa", Activity: "data", Store: c.store, Next: []*Edge{goTo("merge")}},
				fstep("sb", "", goTo("merge")),
				join, {Name: "look", Activity: "look", Next: []*Edge{goTo("count")}}, fstep("end", ""),
			}, again(3, "fork")...))
			require.Equal(t, 3, len(seen))
			for i, state := range seen {
				got, _ := getNestedField(state, c.path)
				require.Equal(t, data, asJSON(t, got), fmt.Sprintf("round %d", i+1))
			}
		})
	}
}

// The value that a step stored stays when a join puts it under a name that held
// the state of a branch before.
func TestALoopKeepsAValueThatReplacesTheStateOfABranch(t *testing.T) {
	picks := meet("last", goTo("count"), "c", "d")
	picks.Join.BranchMappings = map[string]string{"c.resp": "res"}
	seen := views(t, append([]*Step{
		{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}},
		fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
		fstep("sa", "", goTo("merge")), fstep("sb", "", goTo("merge")),
		storedAs("res", meet("merge", goTo("look"), "a", "b")),
		{Name: "look", Activity: "look", Next: []*Edge{goToAs("sc", "c"), goToAs("sd", "d")}},
		{Name: "sc", Activity: "data", Store: "resp", Next: []*Edge{goTo("last")}},
		fstep("sd", "", goTo("last")),
		picks, fstep("end", ""),
	}, again(2, "fork")...))
	require.Equal(t, 2, len(seen))
	id, _ := getNestedField(seen[1], "res.res.id")
	require.Equal(t, "7", fmt.Sprint(id))
}

// The value of this round stays when branches arrive for one name and another
// one of them still has the result of the round before.
func TestALoopKeepsWhatOneOfSeveralBranchesStored(t *testing.T) {
	for _, by := range []string{"a1", "a2"} {
		steps := []*Step{
			{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}},
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goToAs("a1", "x1"), goToAs("a2", "x2")),
			fstep("a1", "", goTo("merge")), fstep("a2", "", goTo("merge")), fstep("sb", "", goTo("merge")),
			meet("merge", goTo("look"), "a", "b"),
			{Name: "look", Activity: "look", Next: []*Edge{goTo("count")}}, fstep("end", ""),
		}
		for _, s := range steps {
			if s.Name == by {
				s.Activity, s.Store = "data", "b"
			}
		}
		seen := views(t, append(steps, again(3, "fork")...))
		require.Equal(t, 3, len(seen))
		for i, state := range seen {
			id, _ := getNestedField(state, "a.b.id")
			require.Equal(t, "7", fmt.Sprint(id), fmt.Sprintf("stored by %s, round %d", by, i+1))
		}
	}
}

// An activity may change the map that it got and store it again.
func TestALoopKeepsWhatAnActivityAddsToTheStateOfABranch(t *testing.T) {
	seen := views(t, append([]*Step{
		{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}},
		fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
		{Name: "sa", Activity: "note", Next: []*Edge{goTo("merge")}}, fstep("sb", "", goTo("merge")),
		meet("merge", goTo("look"), "a", "b"),
		{Name: "look", Activity: "look", Next: []*Edge{goTo("count")}}, fstep("end", ""),
	}, again(2, "fork")...))
	require.Equal(t, 2, len(seen))
	note, _ := getNestedField(seen[1], "a.a.note")
	require.Equal(t, "mine", note)
}

// A branch that sleeps or pauses knows afterwards what the joins stored.
func TestALoopThatSleepsOrPausesStoresTheSame(t *testing.T) {
	steps := func(hold *Step) []*Step {
		hold.Name, hold.Next = "hold", []*Edge{goTo("rest")}
		return append([]*Step{
			{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}},
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goTo("hold")), hold, fstep("rest", "", goTo("merge")),
			fstep("sb", "", goTo("merge")),
			meet("merge", goTo("look"), "a", "b"),
			{Name: "look", Activity: "look", Next: []*Edge{goTo("count")}}, fstep("end", ""),
		}, again(3, "fork")...)
	}
	want := asJSON(t, views(t, steps(fstep("", ""))))
	for name, hold := range map[string]*Step{
		"a sleep": {Sleep: &SleepConfig{Duration: time.Millisecond}},
		"a pause": {Pause: &PauseConfig{Reason: "hold"}},
	} {
		require.Equal(t, want, asJSON(t, views(t, steps(hold))), name)
	}
}

// Only a loop needs to know what its joins stored.
func TestCheckpointsWithoutALoopDoNotNameWhatJoinsStored(t *testing.T) {
	for back, want := range map[string]bool{"": false, "fork": true} {
		look := fstep("look", "", goTo("end"))
		if back != "" {
			look.Next = append(look.Next, goToIf(back, "false"))
		}
		rig := &crashRig{}
		noRunError(t, resumeRun(t, []*Step{
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goTo("merge")), fstep("sb", "", goTo("merge")),
			meet("merge", goTo("look"), "a", "b"), look, fstep("end", ""),
		}, rig, false))
		require.Equal(t, want, strings.Contains(string(rig.cps[len(rig.cps)-1]), `"joined"`))
	}
}

// Each round stores what the first one did.
func TestEachRoundStoresTheSame(t *testing.T) {
	for _, name := range []string{
		"one join", "mapped names", "two joins in a row",
		"two joins that store under one key", "a mapping that picks a stored branch",
	} {
		t.Run(name, func(t *testing.T) {
			steps := growthShapes(3)[name]
			for _, s := range steps {
				for _, edge := range s.Next {
					if edge.Step == "count" {
						edge.Step = "look"
					}
				}
			}
			steps = append(steps, &Step{Name: "look", Activity: "look", Next: []*Edge{goTo("count")}})
			seen := views(t, steps)
			require.Equal(t, 3, len(seen))
			for i, state := range seen[1:] {
				got := strings.ReplaceAll(asJSON(t, state), fmt.Sprintf(`"round":%d`, i+2), `"round":1`)
				require.Equal(t, asJSON(t, seen[0]), got, fmt.Sprintf("round %d", i+2))
			}
		})
	}
}

func TestAVariableThatIsWrittenAnewIsNoLongerOfAJoin(t *testing.T) {
	stored := map[string]any{"said": "x"}
	fresh := func() *BranchLocalState {
		s := NewBranchLocalState(nil, map[string]any{"a": stored, "res": map[string]any{"left": stored}, "ab": stored})
		s.joined = map[string]*JoinedState{"a": {By: "merge"}, "res.left": {By: "merge"}, "ab": {By: "merge"}}
		return s
	}
	for name, c := range map[string]struct {
		do   func(s *BranchLocalState)
		want string
	}{
		"another value":            {func(s *BranchLocalState) { s.Set("a", map[string]any{"said": "x"}) }, "ab res.left"},
		"a value with a join's in": {func(s *BranchLocalState) { s.Set("res", 1) }, "a ab"},
		"deleted":                  {func(s *BranchLocalState) { s.Delete("a") }, "ab res.left"},
		"the same value again":     {func(s *BranchLocalState) { s.Set("a", stored) }, "ab res.left"},
	} {
		s := fresh()
		c.do(s)
		require.Equal(t, c.want, strings.Join(slices.Sorted(maps.Keys(s.joined)), " "), name)
	}
}

func TestIsOfEarlierRound(t *testing.T) {
	step := func(name string, next ...string) *Step {
		s := fstep(name, "")
		for _, n := range next {
			s.Next = append(s.Next, goTo(n))
		}
		return s
	}
	nested, err := New(Options{Name: "nested", Steps: []*Step{
		step("begin", "o1"),
		step("o1", "i1"),
		step("i1", "i2"), step("i2", "i3"), step("i3", "i1", "o2"),
		step("o2", "o1", "end"),
		step("end"),
	}})
	require.NoError(t, err)
	twoWaysIn, err := New(Options{Name: "two ways in", Steps: []*Step{
		step("begin", "x", "y"), step("x", "y"), step("y", "x", "end"), step("end"),
	}})
	require.NoError(t, err)
	for _, c := range []struct {
		wf           *Workflow
		writer, join string
		want         bool
	}{
		{nested, "o1", "o2", false}, {nested, "o2", "o1", true},
		{nested, "o1", "i2", false}, {nested, "o2", "i2", true},
		{nested, "i1", "i3", false}, {nested, "i2", "i3", false},
		{nested, "i3", "i2", true}, {nested, "i3", "i1", true},
		{nested, "i3", "o2", false},
		{nested, "begin", "i2", false}, {nested, "i3", "end", false},
		{nested, "removed", "i2", false},
		{twoWaysIn, "x", "y", false}, {twoWaysIn, "y", "x", false},
	} {
		require.Equal(t, c.want, c.wf.isOfEarlierRound(c.writer, c.join), c.writer+" at "+c.join)
	}
}
