package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

func resumeRegistry() *ActivityRegistry {
	reg := NewActivityRegistry()
	reg.MustRegister(ActivityFunc("w", func(_ Context, p map[string]any) (any, error) {
		ms, ok := p["ms"].(int)
		if !ok {
			ms = 2
		}
		time.Sleep(time.Duration(ms) * time.Millisecond)
		return p["text"], nil
	}))
	reg.MustRegister(ActivityFunc("one", func(Context, map[string]any) (any, error) { return 1, nil }))
	reg.MustRegister(ActivityFunc("add", func(_ Context, p map[string]any) (any, error) {
		n, err := strconv.Atoi(fmt.Sprint(p["n"]))
		return n + 1, err
	}))
	return reg
}

func resumeRun(t *testing.T, steps []*Step, rig *crashRig, resume bool) *ExecutionResult {
	t.Helper()
	wf, err := New(Options{Name: "resume", Steps: steps})
	require.NoError(t, err)
	exec, err := NewExecution(wf, resumeRegistry(), WithScriptCompiler(newTestCompiler()),
		WithCheckpointer(rig), WithActivityLogger(rig))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var opts []ExecuteOption
	if resume {
		opts = append(opts, ResumeFrom("crashed"))
	}
	res, err := exec.Execute(ctx, opts...)
	require.NoError(t, err)
	return res
}

func ranCounts(done []string) map[string]int {
	counts := map[string]int{}
	for _, d := range done {
		name, _, _ := strings.Cut(d, "=")
		counts[name]++
	}
	return counts
}

// Resuming from any checkpoint of these runs finishes them. A step that ran
// before the crash is not run again, except the last one that was logged.
func TestResumeFromEveryCheckpointOfTheJoinShapes(t *testing.T) {
	outer := func(named bool) *Step {
		j := &Step{Name: "outer", Join: &JoinConfig{}, Next: []*Edge{goTo("after")}}
		if named {
			j.Join.Branches = []string{"a", "b"}
		}
		return j
	}
	shapes := map[string]struct {
		first string
		steps []*Step
		want  map[string]int
	}{
		"a step before two joins": {"fork", append([]*Step{
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "said", goTo("check")),
			fstep("sb", "said", goTo("check")),
			fstep("check", "", goToIf("fix", `state.said == "sa"`), goToIf("outer", `state.said != "sa"`)),
			fstep("fix", "", goTo("f1"), goTo("f2")),
			fstep("f1", "", goTo("inner")),
			fstep("f2", "", goTo("inner")),
			{Name: "inner", Join: &JoinConfig{}, Next: []*Edge{goTo("fixed")}},
			fstep("fixed", "said", goTo("check")),
			outer(true),
			fstep("after", "", goTo("count")),
			fstep("end", ""),
		}, again(2, "fork")...), map[string]int{"fixed": 2, "after": 2, "end": 1}},
		"a late branch that meets another": {"start", []*Step{
			fstep("start", "", goToAs("sa", "a"), goToAs("sb", "b"), goToAs("sc", "c")),
			fstep("sa", "", goTo("meet")),
			fstep("sb", "", goTo("merge")),
			fstep("sc", "", goTo("meet")),
			{Name: "meet", Join: &JoinConfig{Branches: []string{"a", "c"}}, Next: []*Edge{goTo("tail")}},
			fstep("tail", "last", goTo("merge")),
			{Name: "merge", Join: &JoinConfig{Branches: []string{"a", "b"}, Count: 1}, Next: []*Edge{goTo("after")}},
			fstep("after", ""),
		}, map[string]int{"tail": 1, "after": 1}},
	}
	for name, steps := range meetTwiceShapes() {
		shapes[name] = struct {
			first string
			steps []*Step
			want  map[string]int
		}{"fork", steps, map[string]int{"tg": 1, "after": 1}}
	}
	shapes["late branches of two rounds"] = struct {
		first string
		steps []*Step
		want  map[string]int
	}{"fork", lateInTwoRounds(), map[string]int{"after": 2, "end": 1}}
	for _, named := range []bool{true, false} {
		shapes[fmt.Sprintf("an edge back, named %v", named)] = struct {
			first string
			steps []*Step
			want  map[string]int
		}{"start", []*Step{
			fstep("start", "", goToAs("sa", "a"), goToAs("sb", "b")),
			fstep("sa", "", goTo("a1"), goTo("a2")),
			fstep("a1", "", goTo("ina")),
			fstep("a2", "", goTo("ina")),
			{Name: "ina", Join: &JoinConfig{}, Next: []*Edge{goTo("ta")}},
			fstep("ta", "", goTo("outer")),
			fstep("sb", "", goTo("b1"), goTo("b2")),
			fstep("b1", "", goTo("inb")),
			fstep("b2", "", goTo("inb")),
			{Name: "inb", Join: &JoinConfig{}, Next: []*Edge{goTo("tb")}},
			fstep("tb", "", goTo("outer")),
			outer(named),
			fstep("after", "", goToIf("sa", "false"), goToIf("end", "true")),
			fstep("end", ""),
		}, map[string]int{"ta": 1, "tb": 1, "after": 1, "end": 1}}
	}
	for name, sh := range shapes {
		t.Run(name, func(t *testing.T) {
			steps := append([]*Step{{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo(sh.first)}}}, sh.steps...)
			rig := &crashRig{}
			res := resumeRun(t, steps, rig, false)
			if res.Status != ExecutionStatusCompleted && !strings.Contains(fmt.Sprint(res.Error), "name the branches of every one of these joins") {
				t.Fatalf("first run: %s %v", res.Status, res.Error)
			}
			if res.Status == ExecutionStatusCompleted {
				for step, n := range sh.want {
					if got := ranCounts(rig.done)[step]; got != n {
						t.Fatalf("first run: %s ran %d times, want %d", step, got, n)
					}
				}
			}
			for i := range rig.cps {
				resumed := &crashRig{cps: rig.cps, resume: i}
				got := resumeRun(t, steps, resumed, true)
				if res.Status == ExecutionStatusCompleted && got.Status != ExecutionStatusCompleted {
					t.Fatalf("checkpoint %d: resume ended %s: %v", i, got.Status, got.Error)
				}
				before, after := ranCounts(rig.done[:rig.seen[i]]), ranCounts(resumed.done)
				for step, n := range sh.want {
					if total := before[step] + after[step]; res.Status == ExecutionStatusCompleted && (total < n || total > n+1) {
						t.Fatalf("checkpoint %d: %s ran %d times in all (%d + %d), want %d", i, step, total, before[step], after[step], n)
					}
				}
			}
		})
	}
}

// A checkpoint from before the fork steps were recorded has no forks field.
// It loads, and the scope of a join is then not known.
func TestACheckpointWithoutForkStepsLoadsAndFallsBack(t *testing.T) {
	states := map[string]*BranchState{
		"x": {ID: "x", Start: 3, Origins: map[string]int{"p": 1}, Forks: map[int]string{1: "fork"}},
		"y": {ID: "y", Start: 4, Origins: map[string]int{"p": 1}},
	}
	if got := commonForkSteps([]string{"x", "y"}, states); got != nil {
		t.Fatalf("with a branch that has no fork step recorded, got %v, want nil", got)
	}
	states["y"].Forks = map[int]string{1: "fork"}
	if got := commonForkSteps([]string{"x", "y"}, states); len(got) != 1 || got[0] != "fork" {
		t.Fatalf("got %v, want [fork]", got)
	}

	steps := []*Step{
		{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("start")}},
		fstep("start", "", goToAs("sa", "a"), goToAs("sb", "b")),
		fstep("sa", "", goTo("j")),
		fstep("sb", "", goTo("j")),
		{Name: "j", Join: &JoinConfig{}, Next: []*Edge{goTo("after")}},
		fstep("after", ""),
	}
	rig := &crashRig{}
	require.Equal(t, ExecutionStatusCompleted, resumeRun(t, steps, rig, false).Status)
	stripped := 0
	for i, cp := range rig.cps {
		var doc map[string]any
		require.NoError(t, json.Unmarshal(cp, &doc))
		if bs, ok := doc["branch_states"].(map[string]any); ok {
			for _, b := range bs {
				if m, ok := b.(map[string]any); ok && m["forks"] != nil {
					delete(m, "forks")
					stripped++
				}
			}
		}
		out, err := json.Marshal(doc)
		require.NoError(t, err)
		rig.cps[i] = out
	}
	require.True(t, stripped > 0)
	for i := range rig.cps {
		resumed := &crashRig{cps: rig.cps, resume: i}
		if got := resumeRun(t, steps, resumed, true); got.Status != ExecutionStatusCompleted {
			t.Fatalf("checkpoint %d: resume ended %s: %v", i, got.Status, got.Error)
		}
	}
}
