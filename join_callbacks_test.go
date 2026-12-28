package workflow

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

type branchEvents struct {
	BaseExecutionCallbacks
	mu            sync.Mutex
	before, after []string
	ended         map[string]*BranchExecutionEvent
}

func (c *branchEvents) BeforeBranchExecution(_ context.Context, ev *BranchExecutionEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.before = append(c.before, ev.BranchID)
}

func (c *branchEvents) AfterBranchExecution(_ context.Context, ev *BranchExecutionEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.after = append(c.after, ev.BranchID)
	if c.ended == nil {
		c.ended = map[string]*BranchExecutionEvent{}
	}
	c.ended[ev.BranchID] = ev
}

// Every branch starts once and ends once, also when it ends at a join or goes
// on after one.
func TestEachBranchHasOneStartAndOneEndEvent(t *testing.T) {
	split := &Step{Name: "merge", Join: &JoinConfig{Branches: []string{"a", "b"}},
		Next: []*Edge{{Step: "after", BranchName: "x"}, {Step: "end", BranchName: "y"}}}
	end := &Step{Name: "end", Activity: "say", Parameters: map[string]any{"text": "end"}}
	tests := map[string]struct {
		steps []*Step
		want  []string
	}{
		"both branches arrive": {[]*Step{
			fork("a", "b"), text("a", "say", "merge"), text("b", "slow", "merge"),
			join("merge", JoinConfig{Branches: []string{"a", "b"}}, "after"), after(),
		}, []string{"a", "b", "main"}},
		"the join forks": {[]*Step{
			fork("a", "b"), text("a", "say", "merge"), text("b", "slow", "merge"), split, after(), end,
		}, []string{"a", "b", "main", "x", "y"}},
		"one branch is late": {[]*Step{
			fork("a", "b"), text("a", "slow", "merge"), text("b", "say", "merge"),
			join("merge", JoinConfig{Branches: []string{"a", "b"}, Count: 1}, "after"), after(),
		}, []string{"a", "b", "main"}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			wf, err := New(Options{Name: "events", Steps: tt.steps})
			require.NoError(t, err)
			reg := NewActivityRegistry()
			reg.MustRegister(ActivityFunc("say", func(_ Context, p map[string]any) (any, error) { return p["text"], nil }))
			reg.MustRegister(ActivityFunc("slow", func(_ Context, p map[string]any) (any, error) {
				time.Sleep(20 * time.Millisecond)
				return p["text"], nil
			}))
			reg.MustRegister(ActivityFunc("after", func(Context, map[string]any) (any, error) { return nil, nil }))
			events := &branchEvents{}
			exec, err := NewExecution(wf, reg, WithExecutionCallbacks(events))
			require.NoError(t, err)
			res, err := exec.Execute(context.Background())
			require.NoError(t, err)
			noRunError(t, res)
			slices.Sort(events.before)
			slices.Sort(events.after)
			require.Equal(t, tt.want, events.before)
			require.Equal(t, tt.want, events.after)
			for _, id := range []string{"a", "b"} {
				ev := events.ended[id]
				require.Equal(t, ExecutionStatusCompleted, ev.Status)
				require.Equal(t, id, ev.StepOutputs[id])
			}
		})
	}
}
