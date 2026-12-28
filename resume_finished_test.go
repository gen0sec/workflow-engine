package workflow

import (
	"encoding/json"
	"testing"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

func TestAResumeAfterTheJoinThatEndsTheRunDoesNotStartAgain(t *testing.T) {
	steps := []*Step{
		{Name: "start", Activity: "mark", Parameters: map[string]any{"text": "start"},
			Next: []*Edge{{Step: "a", BranchName: "a"}, {Step: "b", BranchName: "b"}}},
		{Name: "a", Activity: "mark", Parameters: map[string]any{"text": "a"}, Next: []*Edge{{Step: "end"}}},
		{Name: "b", Activity: "mark", Parameters: map[string]any{"text": "b"}, Next: []*Edge{{Step: "end"}}},
		{Name: "end", Join: &JoinConfig{Branches: []string{"a", "b"}}},
	}
	rig := &crashRig{}
	res := crashRun(t, steps, rig, rig, false)
	require.Equal(t, ExecutionStatusCompleted, res.Status)

	finished := 0
	for i, data := range rig.cps {
		var cp Checkpoint
		require.NoError(t, json.Unmarshal(data, &cp))
		if cp.Status == ExecutionStatusCompleted || len(cp.BranchStates) == 0 {
			continue
		}
		all := true
		for _, b := range cp.BranchStates {
			all = all && b.Status == ExecutionStatusCompleted
		}
		if !all {
			continue
		}
		finished++
		resumed := &crashRig{cps: rig.cps, resume: i}
		res := crashRun(t, steps, resumed, resumed, true)
		require.Equal(t, ExecutionStatusCompleted, res.Status)
		require.Equal(t, 0, len(resumed.done), "checkpoint %d ran again: %v", i, resumed.done)
	}
	require.True(t, finished > 0, "no checkpoint where every branch ended but the run did not")
}
