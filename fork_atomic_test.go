package workflow

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// forkWatch is a checkpointer that checks every checkpoint it is given: a
// branch that ended by starting others must not be seen without them.
type forkWatch struct {
	crashRig
	children map[string][]string // parent id -> branches it starts
	mu2      sync.Mutex
	bad      []string
	checked  int
}

func (w *forkWatch) SaveCheckpoint(ctx context.Context, cp *Checkpoint) error {
	w.mu2.Lock()
	w.checked++
	for parent, kids := range w.children {
		state := cp.BranchStates[parent]
		if state == nil || state.Status != ExecutionStatusCompleted {
			continue
		}
		for _, kid := range kids {
			if cp.BranchStates[kid] == nil {
				w.bad = append(w.bad, fmt.Sprintf("checkpoint %s: %q ended but %q is not there", cp.ID, parent, kid))
			}
		}
	}
	w.mu2.Unlock()
	return w.crashRig.SaveCheckpoint(ctx, cp)
}

// saveBetween saves a checkpoint each time a branch is about to start, which
// is where a branch that is already running could do so as well.
type saveBetween struct {
	BaseExecutionCallbacks
	exec *Execution
}

func (s *saveBetween) BeforeBranchExecution(ctx context.Context, _ *BranchExecutionEvent) {
	_ = s.exec.saveCheckpoint(ctx)
}

func forkSteps() []*Step {
	start := marked("start", "")
	for _, n := range []string{"a", "b", "c"} {
		start.Next = append(start.Next, &Edge{Step: n, BranchName: n})
	}
	return []*Step{
		start,
		marked("a", "merge"),
		marked("b", "b2"), marked("b2", "merge"),
		marked("c", "c2"), marked("c2", "c3"), marked("c3", "merge"),
		{Name: "merge", Join: &JoinConfig{Branches: []string{"a", "b", "c"}}, Next: []*Edge{{Step: "final"}}},
		{Name: "final", Activity: "mark", Parameters: map[string]any{"text": "${state.a.last}-${state.b.last}-${state.c.last}"}, Store: "last"},
	}
}

func TestAForkAndItsBranchesAreSavedTogether(t *testing.T) {
	steps := forkSteps()
	wf, err := New(Options{Name: "crash", Steps: steps})
	require.NoError(t, err)
	rig := &forkWatch{children: map[string][]string{}}
	cb := &saveBetween{}
	exec, err := NewExecution(wf, crashRegistry(), WithScriptCompiler(newTestCompiler()),
		WithCheckpointer(rig), WithActivityLogger(&rig.crashRig), WithExecutionCallbacks(cb))
	require.NoError(t, err)
	cb.exec = exec
	rig.children["main"] = []string{"a", "b", "c"}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := exec.Execute(ctx)
	require.NoError(t, err)
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.True(t, rig.checked > 3)
	require.Equal(t, []string(nil), rig.bad)
}

func TestResumeFromEveryCheckpointOfAThreeWayForkUnderLoad(t *testing.T) {
	for i := range 4 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			checkEveryCrash(t, forkSteps(), []string{
				"a=a", "b2=b2", "b=b", "c2=c2", "c3=c3", "c=c", "final=a-b2-c3", "start=start",
			})
		})
	}
}

// A join that ends the branches that waited at it and the branch that goes
// on must be saved together, while a branch outside the join saves all the time.
func TestAJoinAndTheBranchThatGoesOnAreSavedTogether(t *testing.T) {
	steps := forkSteps()
	steps[0].Next = append(steps[0].Next, &Edge{Step: "d0", BranchName: "d"})
	for i := range 60 {
		next := fmt.Sprintf("d%d", i+1)
		if i == 59 {
			next = ""
		}
		steps = append(steps, marked(fmt.Sprintf("d%d", i), next))
	}
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = i
			wf, err := New(Options{Name: "crash", Steps: steps})
			require.NoError(t, err)
			rig := &joinWatch{}
			exec, err := NewExecution(wf, crashRegistry(), WithScriptCompiler(newTestCompiler()),
				WithCheckpointer(rig), WithActivityLogger(&rig.crashRig))
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			res, err := exec.Execute(ctx)
			require.NoError(t, err)
			require.Equal(t, ExecutionStatusCompleted, res.Status)
			require.Equal(t, []string(nil), rig.bad)
		}()
	}
	wg.Wait()
}

type joinWatch struct {
	crashRig
	mu2 sync.Mutex
	bad []string
}

func (w *joinWatch) SaveCheckpoint(ctx context.Context, cp *Checkpoint) error {
	if a := cp.BranchStates["a"]; a != nil && a.Status == ExecutionStatusCompleted && a.StepOutputs["final"] == nil {
		w.mu2.Lock()
		w.bad = append(w.bad, fmt.Sprintf("checkpoint %s: %q left the join and nothing goes on", cp.ID, "a"))
		w.mu2.Unlock()
	}
	return w.crashRig.SaveCheckpoint(ctx, cp)
}
