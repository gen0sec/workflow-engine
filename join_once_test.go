package workflow

import (
	"fmt"
	"testing"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

func lasting(ms int, s *Step) *Step {
	s.Parameters["ms"] = ms
	return s
}

// meetTwiceShapes returns workflows in which "a" meets a branch at "g", and
// "outer" names "a" although another branch can go on after "g".
func meetTwiceShapes() map[string][]*Step {
	build := func(g JoinConfig, afterG *Edge, c ...*Step) []*Step {
		return append([]*Step{
			fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b"), goToAs("sc", "c")),
			fstep("sa", "", goTo("g")),
			fstep("sb", "", goTo("outer")),
			{Name: "g", Join: &g, Next: []*Edge{afterG}},
			lasting(20, fstep("tg", "", goTo("outer"))),
			{Name: "outer", Join: &JoinConfig{Branches: []string{"a", "b"}}, Next: []*Edge{goTo("after")}},
			fstep("after", ""),
		}, c...)
	}
	named := JoinConfig{Branches: []string{"a", "c"}}
	renamed := []*Step{
		lasting(40, fstep("sc", "", goToAs("sx", "x"))),
		fstep("sx", "", goTo("g")),
	}
	forked := []*Step{
		lasting(40, fstep("sc", "", goToAs("sx", "x"), goToAs("sy", "y"))),
		fstep("sx", "", goTo("j")),
		fstep("sy", "", goTo("j")),
		{Name: "j", Join: &JoinConfig{Branches: []string{"x", "y"}}, Next: []*Edge{goTo("g")}},
	}
	return map[string][]*Step{
		"a renamed branch goes on":              build(named, goTo("tg"), renamed...),
		"a branch from a fork goes on":          build(named, goTo("tg"), forked...),
		"it goes on under a new name":           build(named, goToAs("tg", "met"), renamed...),
		"it goes on after a join with no names": build(JoinConfig{}, goTo("tg"), renamed...),
	}
}

// lateInTwoRounds is a loop of two rounds with a count of one. "a" forks into
// two slow branches that are still on their way when the next round joins.
func lateInTwoRounds() []*Step {
	return append([]*Step{
		fstep("fork", "", goToAs("sa", "a"), goToAs("sb", "b")),
		fstep("sa", "", goTo("a1"), goTo("a2")),
		lasting(40, fstep("a1", "", goTo("merge"))),
		lasting(60, fstep("a2", "", goTo("merge"))),
		lasting(5, fstep("sb", "", goTo("merge"))),
		{Name: "merge", Join: &JoinConfig{Branches: []string{"a", "b"}, Count: 1}, Next: []*Edge{goTo("after")}},
		fstep("after", "", goTo("count")),
		fstep("end", ""),
	}, again(2, "fork")...)
}

func checkOnce(t *testing.T, steps []*Step, want map[string]int) {
	t.Helper()
	steps = append([]*Step{{Name: "init", Activity: "one", Store: "round", Next: []*Edge{goTo("fork")}}}, steps...)
	rig := &crashRig{}
	res := resumeRun(t, steps, rig, false)
	noRunError(t, res)
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	counts := ranCounts(rig.done)
	for step, n := range want {
		require.Equal(t, n, counts[step], fmt.Sprintf("runs of %s", step))
	}
}

// A join that names a branch which ended at an earlier join waits for the
// branch that went on there.
func TestALaterJoinWaitsForTheBranchThatWentOnAtAnEarlierOne(t *testing.T) {
	for name, steps := range meetTwiceShapes() {
		t.Run(name, func(t *testing.T) {
			checkOnce(t, steps, map[string]int{"tg": 1, "after": 1})
		})
	}
}

// A branch that came too late for a round stays late when the next round
// completes the same join.
func TestALateBranchStaysLateWhenTheNextRoundJoins(t *testing.T) {
	checkOnce(t, lateInTwoRounds(), map[string]int{"after": 2, "end": 1})
}
