package workflow

import (
	"math/rand"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// A loop leads back to the start. That path is not part of a round, and the
// ways out of a step that are not edges (a catch handler, a timeout route)
// are.
func TestReachesInRoundFollowsEveryWayOutAndNotTheLoop(t *testing.T) {
	steps := []*Step{
		{Name: "start", Activity: "w", Next: []*Edge{{Step: "a"}, {Step: "b"}}},
		{Name: "a", Activity: "w", Next: []*Edge{{Step: "ja"}}},
		{Name: "ja", Join: &JoinConfig{}, Next: []*Edge{{Step: "outer"}}},
		{Name: "b", Activity: "w", Catch: []*CatchConfig{{ErrorEquals: []string{"all"}, Next: "c"}}, Next: []*Edge{{Step: "outer"}}},
		{Name: "c", Activity: "w", Next: []*Edge{{Step: "d"}}},
		{Name: "d", WaitSignal: &WaitSignalConfig{Topic: "t", Timeout: time.Second, OnTimeout: "e"}, Next: []*Edge{{Step: "outer"}}},
		{Name: "e", Activity: "w", Next: []*Edge{{Step: "outer"}}},
		{Name: "outer", Join: &JoinConfig{}, Next: []*Edge{{Step: "back"}}},
		{Name: "back", Activity: "w", Next: []*Edge{{Step: "start", Condition: "false"}, {Step: "end"}}},
		{Name: "end", Activity: "w"},
	}
	wf, err := New(Options{Name: "order", Steps: steps})
	require.NoError(t, err)
	// the catch route and the timeout route count
	require.True(t, wf.reachesInRound("b", "c"))
	require.True(t, wf.reachesInRound("b", "e"))
	require.True(t, wf.reachesInRound("ja", "outer"))
	// the joins of two sibling branches do not lead to each other, and the
	// loop back to the start does not make them
	require.False(t, wf.reachesInRound("outer", "ja"))
	require.False(t, wf.reachesInRound("ja", "b"))
	require.False(t, wf.reachesInRound("b", "ja"))
	require.False(t, wf.reachesInRound("back", "a"))
}

// A loop inside a branch is part of a round: a step in it leads back to the
// step that starts the loop, and from there on.
func TestReachesInRoundPassesAStepThatOnlyOneOfThemGoesThrough(t *testing.T) {
	steps := []*Step{
		{Name: "start", Activity: "w", Next: []*Edge{{Step: "a"}, {Step: "b"}}},
		{Name: "a", Activity: "w", Next: []*Edge{{Step: "d"}}},
		{Name: "b", Activity: "w", Next: []*Edge{{Step: "to"}}},
		{Name: "d", Activity: "w", Next: []*Edge{{Step: "from"}, {Step: "to"}}},
		{Name: "from", Activity: "w", Next: []*Edge{{Step: "d"}}},
		{Name: "to", Activity: "w"},
	}
	wf, err := New(Options{Name: "order", Steps: steps})
	require.NoError(t, err)
	require.True(t, wf.reachesInRound("from", "to"))
}

// canReach is worked out once per pair; the answer must be the walk's.
func TestCanReachRememberedEqualsTheWalk(t *testing.T) {
	for seed := int64(0); seed < 200; seed++ {
		sp := randomShape(seed)
		steps := sp.steps(rand.New(rand.NewSource(seed * 7919)))
		wf, err := New(Options{Name: "reach", Steps: steps})
		require.NoError(t, err)
		reg := NewActivityRegistry()
		for _, name := range []string{"w", "one", "add"} {
			reg.MustRegister(ActivityFunc(name, func(Context, map[string]any) (any, error) { return nil, nil }))
		}
		e, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()))
		require.NoError(t, err)
		names := []string{"missing"}
		for _, st := range steps {
			names = append(names, st.Name)
		}
		for pass := 0; pass < 2; pass++ {
			for _, from := range names {
				for _, to := range names {
					require.Equal(t, e.canReachUncached(from, to), e.canReach(from, to), "seed %d: %s to %s", seed, from, to)
				}
			}
		}
	}
}
