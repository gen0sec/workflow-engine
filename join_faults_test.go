package workflow

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// fstep is a step that runs the "w" activity, which counts it. store names
// the variable that gets its name.
func fstep(name, store string, next ...*Edge) *Step {
	s := &Step{Name: name, Activity: "w", Parameters: map[string]any{"text": name}, Next: next}
	if store != "" {
		s.Store = store
	}
	return s
}

func goTo(step string) *Edge { return &Edge{Step: step} }
func goToIf(step, cond string) *Edge {
	return &Edge{Step: step, Condition: cond}
}
func goToAs(step, branch string) *Edge { return &Edge{Step: step, BranchName: branch} }

// slowNames gives the steps in the list a delay that the others do not have.
func slowNames(names ...string) func(string) time.Duration {
	return func(n string) time.Duration {
		if slices.Contains(names, n) {
			return 40 * time.Millisecond
		}
		return time.Millisecond
	}
}

// shuffled puts the steps in a random order, and the edges of each step too,
// then adds the first step.
func shuffledFrom(steps []*Step, first string, seed int64) []*Step {
	rng := rand.New(rand.NewSource(seed))
	for _, s := range steps {
		rng.Shuffle(len(s.Next), func(i, j int) { s.Next[i], s.Next[j] = s.Next[j], s.Next[i] })
	}
	rng.Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
	return slices.Insert(steps, 0, &Step{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo(first)}})
}

// wantRuns reports what is wrong with the counts of a run: a step that ran
// another number of times than listed.
func wantRuns(res *ExecutionResult, counts map[string]int, want map[string]int) string {
	if res.Error != nil || res.Status != ExecutionStatusCompleted {
		return fmt.Sprintf("status %s, error %v, counts %v", res.Status, res.Error, counts)
	}
	for name, n := range want {
		if counts[name] != n {
			return fmt.Sprintf("%s ran %d times, want %d (counts %v)", name, counts[name], n, counts)
		}
	}
	return ""
}

func again(rounds int, back string) []*Step {
	return []*Step{
		{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round", Next: []*Edge{
			goToIf(back, fmt.Sprintf("state.round < %d", rounds+1)),
			goToIf("end", fmt.Sprintf("state.round >= %d", rounds+1)),
		}},
	}
}

// A step that decides on its own what is wrong lies on both ways to the outer
// join, and one side is sent back through a repair that forks and joins.
func TestAStepBeforeTwoJoinsDoesNotMakeThemWaitForEachOther(t *testing.T) {
	for _, named := range []bool{true, false} {
		for _, innerFirst := range []bool{true, false} {
			for _, rounds := range []int{1, 2} {
				for _, slow := range []string{"f1 f2", "sa", "sb", ""} {
					for seed := int64(1); seed <= 5; seed++ {
						t.Run(fmt.Sprintf("named %v/inner first %v/rounds %d/slow %q/seed %d", named, innerFirst, rounds, slow, seed), func(t *testing.T) {
							outer := &Step{Name: "outer", Join: &JoinConfig{}, Next: []*Edge{goTo("after")}}
							if named {
								outer.Join.Branches = []string{"a", "b"}
							}
							steps := []*Step{
								fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
								fstep("sa", "said", goTo("check")),
								fstep("sb", "said", goTo("check")),
								fstep("check", "", goToIf("fix", `state.said == "sa"`), goToIf("outer", `state.said != "sa"`)),
								fstep("fix", "", goTo("f1"), goTo("f2")),
								fstep("f1", "", goTo("inner")),
								fstep("f2", "", goTo("inner")),
								{Name: "inner", Join: &JoinConfig{}, Next: []*Edge{goTo("fixed")}},
								fstep("fixed", "said", goTo("check")),
								outer,
								fstep("after", "", goTo("count")),
								fstep("end", ""),
							}
							steps = append(steps, again(rounds, "fork")...)
							if !innerFirst {
								// outer comes before inner in the list
								steps = shuffledFrom(steps, "fork", seed)
								i, j := slices.IndexFunc(steps, func(s *Step) bool { return s.Name == "outer" }), slices.IndexFunc(steps, func(s *Step) bool { return s.Name == "inner" })
								if i > j {
									steps[i], steps[j] = steps[j], steps[i]
								}
							} else {
								steps = shuffledFrom(steps, "fork", seed)
								i, j := slices.IndexFunc(steps, func(s *Step) bool { return s.Name == "outer" }), slices.IndexFunc(steps, func(s *Step) bool { return s.Name == "inner" })
								if i < j {
									steps[i], steps[j] = steps[j], steps[i]
								}
							}
							res, counts, err := runShape(steps, slowNames(strings.Fields(slow)...))
							require.NoError(t, err)
							if msg := wantRuns(res, counts, map[string]int{"fixed": rounds, "after": rounds, "end": 1, "sa": rounds, "sb": rounds, "f1": rounds, "f2": rounds}); msg != "" {
								t.Fatalf("%s\norder [%s]", msg, stepNames(steps))
							}
						})
					}
				}
			}
		}
	}
}

// A join that names the branches a and b, with a count of one, goes on when b
// arrives. a and c meet at a join of their own and go on to it: that one is
// late, and c does not make it a new round.
func TestALateBranchThatMeetsAnotherOneThePlanDoesNotNameStaysLate(t *testing.T) {
	for _, slow := range []string{"sa sc", "sa", "sc", ""} {
		for seed := int64(1); seed <= 6; seed++ {
			t.Run(fmt.Sprintf("slow %q/seed %d", slow, seed), func(t *testing.T) {
				steps := []*Step{
					fstep("start", "", goToAs("sa", "a"), goToAs("sb", "b"), goToAs("sc", "c")),
					fstep("sa", "", goTo("meet")),
					fstep("sb", "", goTo("merge")),
					fstep("sc", "", goTo("meet")),
					{Name: "meet", Join: &JoinConfig{Branches: []string{"a", "c"}}, Next: []*Edge{goTo("tail")}},
					fstep("tail", "last", goTo("merge")),
					{Name: "merge", Join: &JoinConfig{Branches: []string{"a", "b"}, Count: 1}, Next: []*Edge{goTo("after")}},
					fstep("after", ""),
				}
				steps = shuffledFrom(steps, "start", seed)
				res, counts, err := runShapeOutputs(steps, []*Output{{Name: "last", Variable: "last", Branch: "a"}}, slowNames(strings.Fields(slow)...))
				require.NoError(t, err)
				if msg := wantRuns(res, counts, map[string]int{"tail": 1, "after": 1}); msg != "" {
					t.Fatalf("%s\norder [%s]", msg, stepNames(steps))
				}
				if got := res.Outputs["last"]; got != "tail" {
					t.Fatalf("the output of branch a is %v, want tail (counts %v)", got, counts)
				}
			})
		}
	}
}

// Both sides fork and join inside, and meet at the outer join. After it a
// step leads back into one side. A join that names its branches completes
// once. One that names none cannot tell which waiters come, and ends the run
// with an error rather than run a step twice.
func TestAnEdgeBackIntoOneSideOfTheOuterJoin(t *testing.T) {
	for _, named := range []bool{true, false} {
		for _, slow := range []string{"a1 a2", "b1 b2", "sa", ""} {
			for seed := int64(1); seed <= 6; seed++ {
				t.Run(fmt.Sprintf("named %v/slow %q/seed %d", named, slow, seed), func(t *testing.T) {
					outer := &Step{Name: "outer", Join: &JoinConfig{}, Next: []*Edge{goTo("after")}}
					if named {
						outer.Join.Branches = []string{"a", "b"}
					}
					steps := []*Step{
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
						outer,
						fstep("after", "", goToIf("sa", "false"), goToIf("end", "true")),
						fstep("end", ""),
					}
					steps = shuffledFrom(steps, "start", seed)
					res, counts, err := runShape(steps, slowNames(strings.Fields(slow)...))
					require.NoError(t, err)
					if !named && res.Error != nil {
						// Without names, the join cannot tell the branches
						// of one side that come from those that go round the
						// edge back. It says so and runs nothing twice.
						for name, n := range counts {
							if n > 1 {
								t.Fatalf("%s ran %d times before the error %v", name, n, res.Error)
							}
						}
						if !strings.Contains(res.Error.Error(), "name the branches of every one of these joins") {
							t.Fatalf("the error does not say what to do: %v", res.Error)
						}
						return
					}
					if msg := wantRuns(res, counts, map[string]int{"ta": 1, "tb": 1, "after": 1, "end": 1}); msg != "" {
						t.Fatalf("%s\norder [%s]", msg, stepNames(steps))
					}
				})
			}
		}
	}
}

// One side is repaired and passes the check again. An edge leads from behind the
// outer join back to the check, so both joins lead to each other, and the outer
// one must not take the repair for the other side.
func TestTheOuterJoinWaitsForARepairWhenAnEdgeLeadsBackToTheCheck(t *testing.T) {
	for _, named := range []bool{true, false} {
		for seed := int64(1); seed <= 8; seed++ {
			outer := &Step{Name: "outer", Join: &JoinConfig{}, Next: []*Edge{goTo("after")}}
			if named {
				outer.Join.Branches = []string{"a", "b"}
			}
			steps := []*Step{
				outer,
				fstep("sa", "side", goTo("check")), fstep("sb", "side", goTo("check")),
				fstep("check", "", &Edge{Step: "fix", Condition: `state.side == "sa"`}, &Edge{Step: "outer", Condition: `state.side != "sa"`}),
				fstep("fix", "", goTo("f1"), goTo("f2")), fstep("f1", "", goTo("inner")), fstep("f2", "", goTo("inner")),
				{Name: "inner", Join: &JoinConfig{}, Next: []*Edge{goTo("fixed")}}, fstep("fixed", "side", goTo("check")),
				fstep("after", "", &Edge{Step: "check", Condition: "false"}, goTo("end")), fstep("end", ""),
			}
			if seed > 1 {
				rand.New(rand.NewSource(seed)).Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
			}
			steps = slices.Insert(steps, 0, fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")))
			res, counts, err := runShape(steps, func(n string) time.Duration {
				if n == "f1" || n == "f2" {
					return 20 * time.Millisecond
				}
				return 0
			})
			require.NoError(t, err)
			if msg := wantRuns(res, counts, map[string]int{"fixed": 1, "after": 1, "end": 1}); msg != "" {
				t.Errorf("named %v, seed %d: %s", named, seed, msg)
			}
		}
	}
}
