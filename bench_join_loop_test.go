package workflow

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"testing"
	"time"
)

// BenchmarkJoinLoop runs a loop whose every round forks two unnamed branches
// and joins them with a Count of 2.
func BenchmarkJoinLoop(b *testing.B) {
	for _, rounds := range []int{25, 50, 100} {
		b.Run(fmt.Sprintf("%d_rounds", rounds), func(b *testing.B) { benchJoinLoop(b, rounds) })
	}
}

func benchJoinLoop(b *testing.B, rounds int) {
	steps := []*Step{
		{Name: "init", Activity: "one", Store: "round", Next: []*Edge{{Step: "start"}}},
		{Name: "start", Activity: "noop", Next: []*Edge{{Step: "left"}, {Step: "right"}}},
		{Name: "left", Activity: "noop", Next: []*Edge{{Step: "merge"}}},
		{Name: "right", Activity: "noop", Next: []*Edge{{Step: "merge"}}},
		{Name: "merge", Join: &JoinConfig{Count: 2}, Next: []*Edge{{Step: "count"}}},
		{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round",
			Next: []*Edge{{Step: "start", Condition: "state.round <= " + strconv.Itoa(rounds)}}},
	}
	wf, err := New(Options{Name: "bench", Steps: steps})
	if err != nil {
		b.Fatal(err)
	}
	reg := NewActivityRegistry()
	reg.MustRegister(ActivityFunc("noop", func(Context, map[string]any) (any, error) { return nil, nil }))
	reg.MustRegister(ActivityFunc("one", func(Context, map[string]any) (any, error) { return 1, nil }))
	reg.MustRegister(ActivityFunc("add", func(_ Context, p map[string]any) (any, error) {
		n, err := strconv.Atoi(fmt.Sprint(p["n"]))
		return n + 1, err
	}))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		exec, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()))
		if err != nil {
			b.Fatal(err)
		}
		res, err := exec.Execute(context.Background())
		if err != nil || res.Status != ExecutionStatusCompleted {
			b.Fatalf("run failed: %v %v", err, res)
		}
	}
}

// BenchmarkJoinNestedShape runs a large shape of nested forks and joins.
func BenchmarkJoinNestedShape(b *testing.B) {
	sp := randomShape(1516)
	steps := sp.steps(rand.New(rand.NewSource(1516 * 7919)))
	for i := 0; i < b.N; i++ {
		res, _, err := runShape(steps, func(string) time.Duration { return 0 })
		if err != nil || res.Status != ExecutionStatusCompleted {
			b.Fatalf("status %v, error %v", res, err)
		}
	}
}
