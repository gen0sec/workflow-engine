package workflow

import (
	"fmt"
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
	few, many := growthShapes(8), growthShapes(60)
	for name := range few {
		t.Run(name, func(t *testing.T) {
			small, large := lastCheckpointSize(t, few[name]), lastCheckpointSize(t, many[name])
			if large > small+small/10 {
				t.Fatalf("the last checkpoint has %d bytes after 8 rounds and %d after 60", small, large)
			}
		})
	}
}

// Branches without a name get a new one each round, and each keeps its state.
// The size then follows the rounds, and does not double with each.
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
	small, large := size(3), size(9)
	if large > 12*small {
		t.Fatalf("the last checkpoint has %d bytes after 3 rounds and %d after 9", small, large)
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

func TestRunsBeforeLooksAtOneRound(t *testing.T) {
	step := func(name string, next ...string) *Step {
		s := fstep(name, "")
		for _, n := range next {
			s.Next = append(s.Next, goTo(n))
		}
		return s
	}
	wf, err := New(Options{Name: "rounds", Steps: []*Step{
		step("begin", "o1"),
		step("o1", "i1"),
		step("i1", "i2"), step("i2", "i3"), step("i3", "i1", "o2"),
		step("o2", "o1", "end"),
		step("end"),
	}})
	require.NoError(t, err)
	for _, c := range []struct {
		step, target string
		want         bool
	}{
		{"o1", "o2", true}, {"o2", "o1", false}, {"o1", "i2", true}, {"o2", "i2", false},
		{"i1", "i3", true}, {"i2", "i3", true}, {"i3", "i2", false}, {"i3", "i1", false},
		{"i3", "o2", true}, {"i2", "i2", false}, {"begin", "i2", true}, {"i2", "begin", false},
	} {
		require.Equal(t, c.want, runsBefore(wf, c.step, c.target, nil), c.step+" before "+c.target)
	}
}
