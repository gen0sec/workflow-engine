package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// crashRig records every checkpoint of a run, as JSON, with the activities
// that were logged by then. Resuming from checkpoint i stands for a crash right
// after it was saved.
type crashRig struct {
	mu     sync.Mutex
	done   []string
	cps    [][]byte
	seen   []int
	resume int
}

func (r *crashRig) LogActivity(_ context.Context, e *ActivityLogEntry) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.done = append(r.done, fmt.Sprintf("%s=%v", e.StepName, e.Result))
	return nil
}

func (r *crashRig) GetActivityHistory(context.Context, string) ([]*ActivityLogEntry, error) {
	return nil, nil
}

func (r *crashRig) SaveCheckpoint(_ context.Context, cp *Checkpoint) error {
	data, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cps = append(r.cps, data)
	r.seen = append(r.seen, len(r.done))
	return nil
}

func (r *crashRig) LoadCheckpoint(context.Context, string) (*Checkpoint, error) {
	var cp Checkpoint
	if err := json.Unmarshal(r.cps[r.resume], &cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

func (r *crashRig) DeleteCheckpoint(context.Context, string) error { return nil }

func crashRegistry() *ActivityRegistry {
	reg := NewActivityRegistry()
	reg.MustRegister(ActivityFunc("mark", func(_ Context, p map[string]any) (any, error) {
		time.Sleep(time.Millisecond)
		return p["text"], nil
	}))
	reg.MustRegister(ActivityFunc("tick", func(ctx Context, _ map[string]any) (any, error) {
		n, _ := ctx.Get("n")
		i, _ := n.(int)
		if f, ok := n.(float64); ok {
			i = int(f)
		}
		return i + 1, nil
	}))
	reg.MustRegister(ActivityFunc("round", func(ctx Context, _ map[string]any) (any, error) {
		n, _ := ctx.Get("i")
		i, _ := n.(int)
		if f, ok := n.(float64); ok {
			i = int(f)
		}
		ctx.Set("i", i+1)
		return i + 1, nil
	}))
	reg.MustRegister(ActivityFunc("boom", func(_ Context, _ map[string]any) (any, error) {
		return nil, errors.New("boom")
	}))
	reg.MustRegister(ActivityFunc("read", func(ctx Context, _ map[string]any) (any, error) {
		n, _ := ctx.Get("i")
		return n, nil
	}))
	return reg
}

func crashRun(t *testing.T, steps []*Step, rig Checkpointer, logger ActivityLogger, resume bool) *ExecutionResult {
	t.Helper()
	wf, err := New(Options{Name: "crash", Steps: steps})
	require.NoError(t, err)
	exec, err := NewExecution(wf, crashRegistry(), WithScriptCompiler(newTestCompiler()),
		WithCheckpointer(rig), WithActivityLogger(logger))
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

func uniqueSorted(in []string) []string {
	out := slices.Clone(in)
	sort.Strings(out)
	return slices.Compact(out)
}

// checkEveryCrash resumes from each checkpoint of a finished run. Activities
// before the checkpoint plus the ones after the resume must be all of them: a
// resume may repeat the last activity, but never skip one.
func checkEveryCrash(t *testing.T, steps []*Step, want []string) {
	t.Helper()
	rig := &crashRig{}
	res := crashRun(t, steps, rig, rig, false)
	require.Equal(t, ExecutionStatusCompleted, res.Status)
	require.Equal(t, want, uniqueSorted(rig.done))
	require.True(t, len(rig.cps) > 1)

	for i := range rig.cps {
		resumed := &crashRig{cps: rig.cps, resume: i}
		res := crashRun(t, steps, resumed, resumed, true)
		if res.Status != ExecutionStatusCompleted {
			t.Fatalf("checkpoint %d: resume ended %s: %v", i, res.Status, res.Error)
		}
		got := uniqueSorted(append(slices.Clone(rig.done[:rig.seen[i]]), resumed.done...))
		if !slices.Equal(got, want) {
			t.Fatalf("checkpoint %d (%d activities done): ran %v, want %v", i, rig.seen[i], got, want)
		}
	}
}

func marked(name, next string) *Step {
	s := &Step{Name: name, Activity: "mark", Parameters: map[string]any{"text": name}, Store: "last"}
	if next != "" {
		s.Next = []*Edge{{Step: next}}
	}
	return s
}

func TestResumeFromAnyCheckpointOfALinearRunSkipsNothing(t *testing.T) {
	checkEveryCrash(t, []*Step{
		marked("a", "b"), marked("b", "c"), marked("c", "d"), marked("d", "e"), marked("e", ""),
	}, []string{"a=a", "b=b", "c=c", "d=d", "e=e"})
}

func TestResumeFromAnyCheckpointOfACycleSkipsNothing(t *testing.T) {
	checkEveryCrash(t, []*Step{
		{Name: "init", Activity: "mark", Parameters: map[string]any{"text": 0}, Store: "n", Next: []*Edge{{Step: "tick"}}},
		{Name: "tick", Activity: "tick", Store: "n", Next: []*Edge{
			{Step: "tick", Condition: "state.n < 4"}, {Step: "end", Condition: "state.n >= 4"},
		}},
		marked("end", ""),
	}, []string{"end=end", "init=0", "tick=1", "tick=2", "tick=3", "tick=4"})
}

func TestResumeFromAnyCheckpointOfAForkWithAJoinSkipsNothing(t *testing.T) {
	start := marked("start", "")
	start.Next = []*Edge{{Step: "l1", BranchName: "left"}, {Step: "r1", BranchName: "right"}}
	checkEveryCrash(t, []*Step{
		start,
		marked("l1", "l2"), marked("l2", "merge"),
		marked("r1", "r2"), marked("r2", "r3"), marked("r3", "merge"),
		join("merge", JoinConfig{Branches: []string{"left", "right"}}, "z1"),
		marked("z1", "z2"), marked("z2", ""),
	}, []string{"l1=l1", "l2=l2", "r1=r1", "r2=r2", "r3=r3", "start=start", "z1=z1", "z2=z2"})
}

// The progress is in the state, set by the step that opens a round. A resume
// that enters that step again, with the state of the round after it, would
// skip a round.
func TestResumeFromAnyCheckpointOfACycleWithItsProgressInTheStateSkipsNothing(t *testing.T) {
	checkEveryCrash(t, []*Step{
		{Name: "round", Activity: "round", Next: []*Edge{{Step: "body"}}},
		{Name: "body", Activity: "read", Next: []*Edge{
			{Step: "round", Condition: "state.i < 3"}, {Step: "end", Condition: "state.i >= 3"},
		}},
		marked("end", ""),
	}, []string{"body=1", "body=2", "body=3", "end=end", "round=1", "round=2", "round=3"})
}

func TestResumeFromAnyCheckpointAfterACatchSkipsNothing(t *testing.T) {
	checkEveryCrash(t, []*Step{
		{Name: "round", Activity: "round", Next: []*Edge{{Step: "boom"}}},
		{Name: "boom", Activity: "boom", Catch: []*CatchConfig{{ErrorEquals: []string{ErrorTypeAll}, Next: "body"}}},
		{Name: "body", Activity: "read", Next: []*Edge{{Step: "end"}}},
		marked("end", ""),
	}, []string{"body=1", "boom=<nil>", "end=end", "round=1"})
}
