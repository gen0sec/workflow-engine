package workflow

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// slowSaveRig takes its time for each checkpoint, also when the run was
// cancelled, and says when it began the first one.
type slowSaveRig struct {
	crashRig
	began chan struct{}
}

func (r *slowSaveRig) SaveCheckpoint(ctx context.Context, cp *Checkpoint) error {
	select {
	case r.began <- struct{}{}:
	default:
	}
	time.Sleep(50 * time.Millisecond)
	return r.crashRig.SaveCheckpoint(ctx, cp)
}

func (r *crashRig) saves() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.cps)
}

// An activity that ignores the end of its context finishes after Execute has
// returned. Another worker can have resumed the run by then, so nothing is
// saved, and a resume runs the activity again.
func TestNothingIsSavedAfterExecuteReturned(t *testing.T) {
	steps := []*Step{fstep("one", "", goTo("stubborn")), fstep("stubborn", "", goTo("end")), fstep("end", "")}
	wf, err := New(Options{Name: "stubborn", Steps: steps})
	require.NoError(t, err)
	inside, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	reg := NewActivityRegistry()
	reg.MustRegister(ActivityFunc("w", func(ctx Context, p map[string]any) (any, error) {
		if ctx.StepName() == "stubborn" {
			close(inside)
			<-release
			defer close(finished)
		}
		return p["text"], nil
	}))
	rig := &crashRig{}
	exec, err := NewExecution(wf, reg, WithCheckpointer(rig), WithActivityLogger(rig))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-inside
		cancel()
	}()
	res, err := exec.Execute(ctx)
	require.NoError(t, err)
	require.Equal(t, ExecutionStatusFailed, res.Status)

	saved := rig.saves()
	close(release)
	<-finished
	exec.doneWg.Wait()
	require.Equal(t, saved, rig.saves(), "a checkpoint was saved after Execute returned")

	resumed := &crashRig{cps: rig.cps, resume: saved - 1}
	again := resumeRun(t, steps, resumed, true)
	noRunError(t, again)
	// The last checkpoint is the one after "one", which a resume repeats.
	require.Equal(t, []string{"one=one", "stubborn=stubborn", "end=end"}, resumed.done)
}

func TestARunThatReturnedIsNotRetriedOrCaught(t *testing.T) {
	for _, kind := range []string{ErrorTypeAll, ErrorTypeActivityFailed} {
		require.False(t, MatchesErrorType(fmt.Errorf("saving: %w", errRunReturned), kind))
	}
}

// Execute does not return while a checkpoint is being saved.
func TestExecuteWaitsForASaveThatIsRunning(t *testing.T) {
	wf, err := New(Options{Name: "slow save", Steps: []*Step{fstep("one", "", goTo("two")), fstep("two", "")}})
	require.NoError(t, err)
	rig := &slowSaveRig{began: make(chan struct{})}
	exec, err := NewExecution(wf, resumeRegistry(), WithCheckpointer(rig))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-rig.began
		cancel()
	}()
	_, err = exec.Execute(ctx)
	require.NoError(t, err)
	saved := rig.saves()
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, saved, rig.saves(), "a checkpoint was saved after Execute returned")
}
