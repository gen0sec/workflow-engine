package workflow

import (
	"context"
	"fmt"
	"testing"
)

func BenchmarkLinearRunWithVariables(b *testing.B) {
	for _, stepCount := range []int{50, 200} {
		b.Run(fmt.Sprintf("%d_steps", stepCount), func(b *testing.B) { benchLinear(b, stepCount) })
	}
}

func benchLinear(b *testing.B, stepCount int) {
	steps := make([]*Step, 0, stepCount)
	for i := 0; i < stepCount; i++ {
		step := &Step{Name: fmt.Sprintf("s%d", i), Activity: "noop"}
		if i+1 < stepCount {
			step.Next = []*Edge{{Step: fmt.Sprintf("s%d", i+1)}}
		}
		steps = append(steps, step)
	}
	vars := map[string]any{}
	for i := 0; i < 20; i++ {
		vars[fmt.Sprintf("v%d", i)] = fmt.Sprintf("value-%d", i)
	}
	wf, err := New(Options{Name: "bench", Steps: steps, State: vars})
	if err != nil {
		b.Fatal(err)
	}
	reg := NewActivityRegistry()
	reg.MustRegister(ActivityFunc("noop", func(ctx Context, _ map[string]any) (any, error) {
		return nil, nil
	}))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		exec, err := NewExecution(wf, reg, WithInputs(map[string]any{}))
		if err != nil {
			b.Fatal(err)
		}
		res, err := exec.Execute(context.Background())
		if err != nil || res.Status != ExecutionStatusCompleted {
			b.Fatalf("run failed: %v %v", err, res)
		}
	}
}
