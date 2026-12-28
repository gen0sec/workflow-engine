package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// joinRun builds a workflow that starts with a fork and runs it. "say" stores
// its text, "slow" does so after 30 ms, "after" counts how often it runs.
type joinRun struct {
	steps []*Step
	after atomic.Int32
	state map[string]any // what the last "after" step saw

	mu   sync.Mutex
	seen []map[string]any // what every run of "after" saw, in order
}

func (j *joinRun) execute(t *testing.T, cp Checkpointer, resume string) (*Execution, *ExecutionResult) {
	t.Helper()
	wf, err := New(Options{Name: "converge", Steps: j.steps})
	require.NoError(t, err)
	say := func(ctx Context, p map[string]any) (any, error) { return p["text"], nil }
	reg := NewActivityRegistry()
	reg.MustRegister(ActivityFunc("say", say))
	reg.MustRegister(ActivityFunc("slow", func(ctx Context, p map[string]any) (any, error) {
		time.Sleep(30 * time.Millisecond)
		return say(ctx, p)
	}))
	reg.MustRegister(ActivityFunc("after", func(ctx Context, p map[string]any) (any, error) {
		j.after.Add(1)
		seen := map[string]any{}
		for _, k := range ctx.Keys() {
			seen[k], _ = ctx.Get(k)
		}
		j.mu.Lock()
		j.state = seen
		j.seen = append(j.seen, seen)
		j.mu.Unlock()
		return nil, nil
	}))
	reg.MustRegister(ActivityFunc("one", func(Context, map[string]any) (any, error) { return 1, nil }))
	reg.MustRegister(ActivityFunc("add", func(_ Context, p map[string]any) (any, error) {
		n, err := strconv.Atoi(fmt.Sprint(p["n"]))
		return n + 1, err
	}))
	opts := []ExecutionOption{WithScriptCompiler(newTestCompiler())}
	if cp != nil {
		opts = append(opts, WithCheckpointer(cp))
	}
	exec, err := NewExecution(wf, reg, opts...)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var with []ExecuteOption
	if resume != "" {
		with = append(with, ResumeFrom(resume))
	}
	res, err := exec.Execute(ctx, with...)
	require.NoError(t, err)
	return exec, res
}

func text(name, activity, next string) *Step {
	return &Step{Name: name, Activity: activity, Parameters: map[string]any{"text": name}, Store: "said", Next: []*Edge{{Step: next}}}
}

func fork(names ...string) *Step {
	s := &Step{Name: "start", Activity: "say", Parameters: map[string]any{"text": "start"}, Store: "first"}
	for _, n := range names {
		s.Next = append(s.Next, &Edge{Step: n, BranchName: n})
	}
	return s
}

func join(name string, cfg JoinConfig, next string) *Step {
	return &Step{Name: name, Join: &cfg, Next: []*Edge{{Step: next}}}
}

func after() *Step { return &Step{Name: "after", Activity: "after"} }

func said(t *testing.T, state map[string]any, branch string) any {
	t.Helper()
	vars, ok := state[branch].(map[string]any)
	if !ok {
		t.Fatalf("no state of branch %q in %v", branch, state)
	}
	return vars["said"]
}

func TestJoinOfBranchesThatRunIntoIt(t *testing.T) {
	for name, cfg := range map[string]JoinConfig{
		"named":           {Branches: []string{"left", "right"}},
		"all":             {},
		"count":           {Count: 2},
		"named and count": {Branches: []string{"left", "right"}, Count: 2},
	} {
		for _, slow := range []string{"left", "right"} {
			t.Run(name+", slow "+slow, func(t *testing.T) {
				kind := map[string]string{"left": "say", "right": "say", slow: "slow"}
				j := &joinRun{steps: []*Step{
					fork("left", "right"), text("left", kind["left"], "merge"), text("right", kind["right"], "merge"),
					join("merge", cfg, "after"), after(),
				}}
				_, res := j.execute(t, nil, "")
				require.Equal(t, ExecutionStatusCompleted, res.Status)
				require.Equal(t, int32(1), j.after.Load())
				require.Equal(t, "left", said(t, j.state, "left"))
				require.Equal(t, "right", said(t, j.state, "right"))
				require.Equal(t, "start", j.state["first"])
				require.Equal(t, "left", j.state["said"], "the branch that goes on must not depend on the timing")
			})
		}
	}
}

func TestJoinSuspendsWhileAnotherBranchSleeps(t *testing.T) {
	j := &joinRun{steps: []*Step{
		fork("nap", "right"),
		{Name: "nap", Sleep: &SleepConfig{Duration: 50 * time.Millisecond}, Next: []*Edge{{Step: "left"}}},
		text("left", "say", "merge"), text("right", "say", "merge"),
		join("merge", JoinConfig{}, "after"), after(),
	}}
	cp := newSpikeMemoryCheckpointer()
	exec, res := j.execute(t, cp, "")
	require.Equal(t, ExecutionStatusSuspended, res.Status)
	require.Equal(t, SuspensionReasonSleeping, res.Suspension.Reason)
	require.Equal(t, int32(0), j.after.Load())

	time.Sleep(60 * time.Millisecond)
	_, res = j.execute(t, cp, exec.ID())
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, int32(1), j.after.Load())
	require.Equal(t, "left", said(t, j.state, "nap"))
	require.Equal(t, "right", said(t, j.state, "right"))
}

func TestJoinWithACountRunsTheRestOnce(t *testing.T) {
	for name, named := range map[string][]string{"named": {"left", "right"}, "all": nil} {
		t.Run(name, func(t *testing.T) {
			j := &joinRun{steps: []*Step{
				fork("left", "right"), text("left", "say", "merge"), text("right", "slow", "merge"),
				join("merge", JoinConfig{Branches: named, Count: 1}, "after"), after(),
			}}
			_, res := j.execute(t, nil, "")
			require.Equal(t, ExecutionStatusCompleted, res.Status)
			require.Equal(t, int32(1), j.after.Load())
		})
	}
}

func TestJoinInsideAJoin(t *testing.T) {
	inner := text("a", "say", "")
	inner.Next = []*Edge{{Step: "a1", BranchName: "a1"}, {Step: "a2", BranchName: "a2"}}
	j := &joinRun{steps: []*Step{
		fork("a", "b"), inner,
		text("a1", "slow", "inner"), text("a2", "say", "inner"), join("inner", JoinConfig{}, "tail"),
		text("tail", "slow", "outer"), text("b", "say", "outer"),
		join("outer", JoinConfig{}, "after"), after(),
	}}
	_, res := j.execute(t, nil, "")
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, int32(1), j.after.Load())
	require.Equal(t, "tail", said(t, j.state, "a1"))
	require.Equal(t, "b", said(t, j.state, "b"))
}

func TestJoinOfABranchThatNeverStartedFails(t *testing.T) {
	start := fork("left", "right")
	start.Next[1].Condition = "false"
	steps := func(cfg JoinConfig) []*Step {
		return []*Step{start, text("left", "say", "merge"), text("right", "say", "merge"), join("merge", cfg, "after"), after()}
	}
	j := &joinRun{steps: steps(JoinConfig{Branches: []string{"left", "right"}})}
	_, res := j.execute(t, nil, "")
	require.Equal(t, ExecutionStatusFailed, res.Status)
	if !strings.Contains(res.Error.Error(), "never started: right") {
		t.Errorf("error = %v", res.Error)
	}
	// Without names the join takes the branches there are.
	j = &joinRun{steps: steps(JoinConfig{})}
	_, res = j.execute(t, nil, "")
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, int32(1), j.after.Load())
}

func TestJoinOfOneBranchWaitsForTheOthersToEnd(t *testing.T) {
	left, right := text("left", "say", ""), text("right", "slow", "")
	left.Next, right.Next = nil, nil
	start := fork("left", "right")
	start.Next = append(start.Next, &Edge{Step: "merge", BranchName: "final"})
	j := &joinRun{steps: []*Step{start, left, right, join("merge", JoinConfig{}, "after"), after()}}
	_, res := j.execute(t, nil, "")
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, "left", said(t, j.state, "left"))
	require.Equal(t, "right", said(t, j.state, "right"))
}

// round counts in the state of the branch that goes on, so it survives a
// suspend. "again" leads back to the fork until the third round.
func loopSteps(cfg JoinConfig, rightIf string) []*Step {
	start := fork("left", "right")
	start.Next[1].Condition = rightIf
	left, right := text("left", "say", "merge"), text("right", "slow", "merge")
	right.Parameters["text"] = "${state.round}"
	return []*Step{
		{Name: "init", Activity: "one", Store: "round", Next: []*Edge{{Step: "start"}}},
		start, left, right, join("merge", cfg, "after"),
		{Name: "after", Activity: "after", Next: []*Edge{{Step: "count"}}},
		{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round", Next: []*Edge{{Step: "start", Condition: "state.round < 4"}}},
	}
}

func TestALoopStartsItsNamedBranchesAgain(t *testing.T) {
	for name, cfg := range map[string]JoinConfig{"named": {Branches: []string{"left", "right"}}, "all": {}} {
		t.Run(name, func(t *testing.T) {
			j := &joinRun{steps: loopSteps(cfg, "")}
			_, res := j.execute(t, nil, "")
			require.Equal(t, ExecutionStatusCompleted, res.Status)
			require.Equal(t, int32(3), j.after.Load())
			require.Equal(t, "3", fmt.Sprint(said(t, j.state, "right")), "the join must wait for the branch of this round")
		})
	}
}

func TestAJoinDoesNotCountABranchOfAnEarlierRound(t *testing.T) {
	j := &joinRun{steps: loopSteps(JoinConfig{Branches: []string{"left", "right"}}, "state.round < 2")}
	_, res := j.execute(t, nil, "")
	require.Equal(t, ExecutionStatusFailed, res.Status)
	require.Equal(t, int32(1), j.after.Load())
	if !strings.Contains(res.Error.Error(), "never started: right") {
		t.Errorf("error = %v", res.Error)
	}

	j = &joinRun{steps: loopSteps(JoinConfig{}, "state.round < 2")}
	_, res = j.execute(t, nil, "")
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, int32(3), j.after.Load())
}

func TestALoopWithASleepInABranchResumesInEachRound(t *testing.T) {
	steps := loopSteps(JoinConfig{}, "")
	steps[3] = &Step{Name: "right", Sleep: &SleepConfig{Duration: 30 * time.Millisecond}, Next: []*Edge{{Step: "merge"}}}
	j := &joinRun{steps: steps}
	cp := newSpikeMemoryCheckpointer()
	exec, res := j.execute(t, cp, "")
	for i := 0; res.Status == ExecutionStatusSuspended && i < 5; i++ {
		time.Sleep(40 * time.Millisecond)
		_, res = j.execute(t, cp, exec.ID())
	}
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, int32(3), j.after.Load())
}

func TestABranchThatStillRunsCannotStartAgain(t *testing.T) {
	steps := loopSteps(JoinConfig{Count: 1}, "")
	j := &joinRun{steps: steps}
	_, res := j.execute(t, nil, "")
	require.Equal(t, ExecutionStatusFailed, res.Status)
	if !strings.Contains(res.Error.Error(), "duplicate branch name") {
		t.Errorf("error = %v", res.Error)
	}
}

func TestPauseOfABranchThatWaitsAtAJoin(t *testing.T) {
	ctx := context.Background()
	j := &joinRun{steps: []*Step{
		fork("nap", "right"),
		{Name: "nap", Sleep: &SleepConfig{Duration: 30 * time.Millisecond}, Next: []*Edge{{Step: "merge"}}},
		text("right", "say", "merge"), join("merge", JoinConfig{}, "after"), after(),
	}}
	cp := newSpikeMemoryCheckpointer()
	exec, _ := j.execute(t, cp, "")
	require.NoError(t, PauseBranchInCheckpoint(ctx, cp, exec.ID(), "right", "ops"))
	time.Sleep(40 * time.Millisecond)
	_, res := j.execute(t, cp, exec.ID())
	require.Equal(t, ExecutionStatusPaused, res.Status)
	require.NoError(t, UnpauseBranchInCheckpoint(ctx, cp, exec.ID(), "right"))
	_, res = j.execute(t, cp, exec.ID())
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, int32(1), j.after.Load())
}

// A branch made only to wait goes on after the join, also when the others, which
// the join names, are there before it. Otherwise it would arrive once the join
// is over and wait for ever, and the next round could not start it.
func TestAJoinWaitsForABranchThatIsAboutToArrive(t *testing.T) {
	for range 20 {
		j := &joinRun{steps: []*Step{
			{Name: "zero", Activity: "one", Store: "n", Next: []*Edge{{Step: "start"}}},
			{Name: "start", Activity: "add", Parameters: map[string]any{"n": "${state.n}"}, Store: "n", Next: []*Edge{
				{Step: "both", BranchName: "waits"}, {Step: "left", BranchName: "left"}, {Step: "right", BranchName: "right"},
			}},
			text("left", "say", "both"),
			text("right", "say", "both"),
			join("both", JoinConfig{Branches: []string{"left", "right"}}, "check"),
			{Name: "check", Activity: "say", Parameters: map[string]any{"text": "x"}, Next: []*Edge{
				{Step: "start", Condition: "state.n < 40"}, {Step: "after", Condition: "state.n >= 40"},
			}},
			after(),
		}}
		exec, res := j.execute(t, nil, "")
		if res.Status != ExecutionStatusCompleted {
			t.Fatalf("status %s: %v", res.Status, res.Error)
		}
		require.Equal(t, int32(1), j.after.Load())
		for id, state := range exec.state.GetBranchStates() {
			if state.Status != ExecutionStatusCompleted {
				t.Fatalf("branch %s is %s", id, state.Status)
			}
		}
	}
}

func TestAWaitThatRoutesToTheJoinOnTimeoutCanReachIt(t *testing.T) {
	wf, err := New(Options{Name: "reach", Steps: []*Step{
		{Name: "start", Activity: "say", Next: []*Edge{{Step: "wait"}}},
		{Name: "wait", WaitSignal: &WaitSignalConfig{Topic: "t", Timeout: time.Hour, OnTimeout: "merge"}},
		join("merge", JoinConfig{}, "after"),
		after(),
	}})
	require.NoError(t, err)
	reg := NewActivityRegistry()
	for _, name := range []string{"say", "after"} {
		reg.MustRegister(ActivityFunc(name, func(Context, map[string]any) (any, error) { return nil, nil }))
	}
	exec, err := NewExecution(wf, reg)
	require.NoError(t, err)
	require.True(t, exec.canReach("wait", "merge"))
	require.False(t, exec.canReach("after", "merge"))
}

func TestAJoinGoesOnWhenAnotherBranchParksAwayFromIt(t *testing.T) {
	for name, nap := range map[string]*Step{
		"sleep": {Name: "nap", Sleep: &SleepConfig{Duration: time.Hour}, Next: []*Edge{{Step: "tail"}}},
		"pause": {Name: "nap", Pause: &PauseConfig{Reason: "hold"}, Next: []*Edge{{Step: "tail"}}},
	} {
		t.Run(name, func(t *testing.T) {
			j := &joinRun{steps: []*Step{
				fork("a", "b", "c"),
				text("a", "say", "merge"),
				text("b", "say", "merge"),
				{Name: "c", Activity: "slow", Parameters: map[string]any{"text": "c"}, Next: []*Edge{{Step: "merge", Condition: "false"}, {Step: "nap"}}},
				nap,
				{Name: "tail", Activity: "say"},
				join("merge", JoinConfig{}, "after"),
				after(),
			}}
			_, res := j.execute(t, nil, "")
			require.True(t, res.Status == ExecutionStatusSuspended || res.Status == ExecutionStatusPaused, "status %s", res.Status)
			require.Equal(t, int32(1), j.after.Load())
		})
	}
}

func TestANamedJoinWaitsForTheBranchesAFinishedBranchStarted(t *testing.T) {
	for name, cfg := range map[string]JoinConfig{
		"named":           {Branches: []string{"left", "right"}},
		"named and count": {Branches: []string{"left", "right"}, Count: 2},
	} {
		t.Run(name, func(t *testing.T) {
			left := &Step{Name: "left", Activity: "say", Parameters: map[string]any{"text": "left"}, Next: []*Edge{
				{Step: "x", BranchName: "x"}, {Step: "y", BranchName: "y"},
			}}
			j := &joinRun{steps: []*Step{
				fork("left", "right"),
				left,
				{Name: "x", Activity: "slow", Parameters: map[string]any{"text": "x"}, Next: []*Edge{{Step: "inner"}}},
				{Name: "y", Activity: "say", Parameters: map[string]any{"text": "y"}, Next: []*Edge{{Step: "inner"}}},
				join("inner", JoinConfig{Branches: []string{"x", "y"}}, "x2"),
				{Name: "x2", Activity: "slow", Parameters: map[string]any{"text": "x2"}, Store: "said", Next: []*Edge{{Step: "merge"}}},
				text("right", "slow", "merge"),
				join("merge", cfg, "after"),
				after(),
			}}
			_, res := j.execute(t, nil, "")
			require.Equal(t, ExecutionStatusCompleted, res.Status)
			require.Equal(t, int32(1), j.after.Load())
			require.Equal(t, "x2", fmt.Sprint(said(t, j.state, "left")))
			require.Equal(t, "right", fmt.Sprint(said(t, j.state, "right")))
		})
	}
}

func TestABranchStateWithoutAParentLoads(t *testing.T) {
	var old BranchState
	require.NoError(t, json.Unmarshal([]byte(`{"id":"main","status":"running","current_step":"a"}`), &old))
	require.Equal(t, "", old.ParentID)
	require.Empty(t, ancestorsOf("main", map[string]*BranchState{"main": &old}))

	child := &BranchState{ID: "x", ParentID: "main"}
	require.Equal(t, "main", child.Copy().ParentID)
	data, err := json.Marshal(child)
	require.NoError(t, err)
	require.Contains(t, string(data), `"parent_id":"main"`)
	require.NotContains(t, func() string { b, _ := json.Marshal(&old); return string(b) }(), "parent_id")
}

func TestANamedJoinWaitsForAllBranchesAStartedBranchStarted(t *testing.T) {
	for name, cfg := range map[string]JoinConfig{
		"named":           {Branches: []string{"left", "right"}},
		"named and count": {Branches: []string{"left", "right"}, Count: 2},
	} {
		t.Run(name, func(t *testing.T) {
			j := &joinRun{steps: []*Step{
				fork("left", "right"),
				{Name: "left", Activity: "say", Parameters: map[string]any{"text": "left"}, Next: []*Edge{
					{Step: "x1", BranchName: "x1"}, {Step: "x2", BranchName: "x2"},
				}},
				{Name: "x1", Activity: "slow", Parameters: map[string]any{"text": "one"}, Store: "one", Next: []*Edge{{Step: "merge"}}},
				{Name: "x2", Activity: "say", Parameters: map[string]any{"text": "two"}, Store: "two", Next: []*Edge{{Step: "merge"}}},
				text("right", "say", "merge"),
				join("merge", cfg, "after"),
				after(),
			}}
			_, res := j.execute(t, nil, "")
			require.Equal(t, ExecutionStatusCompleted, res.Status)
			require.Equal(t, int32(1), j.after.Load())
			left, ok := j.state["left"].(map[string]any)
			require.True(t, ok)
			require.Equal(t, "one", fmt.Sprint(left["one"]))
			require.Equal(t, "two", fmt.Sprint(left["two"]))
			require.Equal(t, "right", fmt.Sprint(said(t, j.state, "right")))
		})
	}
}
