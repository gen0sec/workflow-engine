package workflow

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deepnoodle-ai/workflow/internal/require"
)

// A shape is a tree of forks. A fork has groups of branches. The branches of
// a group meet at a join of their own (named, unnamed), or go straight on to
// whatever comes after the fork.
type shapeNode struct {
	name   string
	edge   string // the branch name on the edge into this node, if any
	groups []shapeGroup
}

type shapeGroup struct {
	kids  []*shapeNode
	named bool // the join of the group names its branches
	join  bool // the group meets at a join, and not straight at the next one
	tail  bool // a step sits between that join and the next
}

// shapeSpec wraps the tree in a loop: init, the tree, an outer join, "after"
// and a counter that sends the run back to the root for each round.
type shapeSpec struct {
	root       *shapeNode // its name is "start"
	outerNamed bool
	rounds     int
	backTo     string // an edge from "after" to this step, which is never taken
}

func (n *shapeNode) leaf() bool { return len(n.groups) == 0 }

func (sp shapeSpec) describe() string {
	var out func(n *shapeNode) string
	out = func(n *shapeNode) string {
		if n.leaf() {
			return n.name + n.edgeMark()
		}
		var gs []string
		for _, g := range n.groups {
			var ks []string
			for _, k := range g.kids {
				ks = append(ks, out(k))
			}
			mark := "straight"
			if g.join {
				mark = "join"
				if g.named {
					mark = "named join"
				}
				if g.tail {
					mark += "+tail"
				}
			}
			gs = append(gs, mark+"("+strings.Join(ks, " ")+")")
		}
		return n.name + n.edgeMark() + "{" + strings.Join(gs, " ") + "}"
	}
	return fmt.Sprintf("rounds=%d outerNamed=%v backTo=%q %s", sp.rounds, sp.outerNamed, sp.backTo, out(sp.root))
}

func (n *shapeNode) edgeMark() string {
	if n.edge == "" {
		return ""
	}
	return "'"
}

// steps builds the workflow. With a rng the order of the steps and the order
// of the edges of the forks are shuffled.
func (sp shapeSpec) steps(rng *rand.Rand) []*Step {
	var steps []*Step
	w := func(name string) *Step {
		return &Step{Name: name, Activity: "w", Parameters: map[string]any{"text": name}}
	}
	var build func(n *shapeNode, target string)
	build = func(n *shapeNode, target string) {
		s := w(n.name)
		steps = append(steps, s)
		if n.leaf() {
			s.Next = []*Edge{{Step: target}}
			return
		}
		for i, g := range n.groups {
			next := target
			if g.join {
				jn := fmt.Sprintf("%s.j%d", n.name, i)
				j := &Step{Name: jn, Join: &JoinConfig{}}
				if g.named {
					for _, k := range g.kids {
						j.Join.Branches = append(j.Join.Branches, k.edge)
					}
				}
				steps = append(steps, j)
				next = jn
				if g.tail {
					tn := jn + ".t"
					steps = append(steps, w(tn))
					steps[len(steps)-1].Next = []*Edge{{Step: target}}
					j.Next = []*Edge{{Step: tn}}
				} else {
					j.Next = []*Edge{{Step: target}}
				}
			}
			for _, k := range g.kids {
				s.Next = append(s.Next, &Edge{Step: k.name, BranchName: k.edge})
				build(k, next)
			}
		}
	}
	build(sp.root, "outer")
	outer := &Step{Name: "outer", Join: &JoinConfig{}, Next: []*Edge{{Step: "after"}}}
	if sp.outerNamed {
		for _, g := range sp.root.groups {
			for _, k := range g.kids {
				outer.Join.Branches = append(outer.Join.Branches, k.edge)
			}
		}
	}
	steps = append(steps,
		outer,
		&Step{Name: "after", Activity: "w", Parameters: map[string]any{"text": "after"}, Next: sp.afterEdges()},
		&Step{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round", Next: []*Edge{
			{Step: "start", Condition: fmt.Sprintf("state.round < %d", sp.rounds+1)},
			{Step: "end", Condition: fmt.Sprintf("state.round >= %d", sp.rounds+1)},
		}},
		w("end"))
	if rng != nil {
		for _, s := range steps {
			rng.Shuffle(len(s.Next), func(i, j int) { s.Next[i], s.Next[j] = s.Next[j], s.Next[i] })
		}
		rng.Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
	}
	// The workflow starts at the first step.
	steps = slices.Insert(steps, 0, &Step{Name: "init", Activity: "one", Store: "round", Next: []*Edge{{Step: "start"}}})
	return steps
}

func (sp shapeSpec) afterEdges() []*Edge {
	edges := []*Edge{{Step: "count"}}
	if sp.backTo != "" {
		edges = append(edges, &Edge{Step: sp.backTo, Condition: "false"})
	}
	return edges
}

// run runs the workflow once and returns how often each "w" step ran.
func runShape(steps []*Step, delay func(string) time.Duration) (*ExecutionResult, map[string]int, error) {
	return runShapeOutputs(steps, nil, delay)
}

// runShapeOutputs is runShape for a workflow with outputs.
func runShapeOutputs(steps []*Step, outputs []*Output, delay func(string) time.Duration) (*ExecutionResult, map[string]int, error) {
	wf, err := New(Options{Name: "shapes", Steps: steps, Outputs: outputs})
	if err != nil {
		return nil, nil, err
	}
	var mu sync.Mutex
	counts := map[string]int{}
	reg := NewActivityRegistry()
	reg.MustRegister(ActivityFunc("w", func(_ Context, p map[string]any) (any, error) {
		name := fmt.Sprint(p["text"])
		time.Sleep(delay(name))
		mu.Lock()
		counts[name]++
		mu.Unlock()
		return name, nil
	}))
	reg.MustRegister(ActivityFunc("one", func(Context, map[string]any) (any, error) { return 1, nil }))
	reg.MustRegister(ActivityFunc("add", func(_ Context, p map[string]any) (any, error) {
		n, err := strconv.Atoi(fmt.Sprint(p["n"]))
		return n + 1, err
	}))
	exec, err := NewExecution(wf, reg, WithScriptCompiler(newTestCompiler()))
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := exec.Execute(ctx)
	if err != nil {
		return nil, nil, err
	}
	mu.Lock()
	defer mu.Unlock()
	return res, counts, nil
}

// check returns what is wrong with a run, or "". Every step runs once in
// each round, and the last step runs once.
func (sp shapeSpec) check(steps []*Step, res *ExecutionResult, counts map[string]int) string {
	if res.Error != nil || res.Status != ExecutionStatusCompleted {
		return fmt.Sprintf("status %s, error %v, counts %v", res.Status, res.Error, counts)
	}
	for _, s := range steps {
		if s.Activity != "w" {
			continue
		}
		want := sp.rounds
		if s.Name == "end" {
			want = 1
		}
		if counts[s.Name] != want {
			return fmt.Sprintf("%s ran %d times, want %d (counts %v)", s.Name, counts[s.Name], want, counts)
		}
	}
	return ""
}

// delays gives a step a delay by its name: the steps of a branch that start
// with slow take longer.
func prefixDelay(slow string) func(string) time.Duration {
	return func(name string) time.Duration {
		if slow != "" && strings.HasPrefix(name, slow) {
			return 25 * time.Millisecond
		}
		return time.Millisecond
	}
}

func shapeLeaves(prefix string, n int, named bool) []*shapeNode {
	var out []*shapeNode
	for i := 1; i <= n; i++ {
		k := &shapeNode{name: fmt.Sprintf("%s%d", prefix, i)}
		if named {
			k.edge = k.name
		}
		out = append(out, k)
	}
	return out
}

// side is a branch that forks into two that meet at a join (or not).
func shapeSide(name string, namedEdge bool, g shapeGroup) *shapeNode {
	n := &shapeNode{name: name, groups: []shapeGroup{g}}
	if namedEdge {
		n.edge = name
	}
	return n
}

func shapeCase(rounds int, outerNamed bool, sides ...*shapeNode) shapeSpec {
	root := &shapeNode{name: "start", groups: []shapeGroup{{kids: sides}}}
	return shapeSpec{root: root, outerNamed: outerNamed, rounds: rounds}
}

// The shapes that were seen to fail, with the result written down by hand.
func TestNestedForksOnBothSidesMeetAtTheOuterJoinInEveryOrder(t *testing.T) {
	type side struct {
		name string
		mk   func(prefix string, named bool) *shapeNode
	}
	inner := func(prefix string, named bool) *shapeNode {
		return shapeSide(prefix, named, shapeGroup{kids: shapeLeaves(prefix+"-", 2, false), join: true, tail: true})
	}
	straight := func(prefix string, named bool) *shapeNode {
		return shapeSide(prefix, named, shapeGroup{kids: shapeLeaves(prefix+"-", 2, false)})
	}
	single := func(prefix string, named bool) *shapeNode {
		// One branch with a name, which goes on alone.
		n := shapeSide(prefix, named, shapeGroup{kids: []*shapeNode{{name: prefix + "-sc", edge: "c" + prefix}}})
		return n
	}
	cases := map[string]struct {
		a, b  func(string, bool) *shapeNode
		named bool
	}{
		"both sides join inside":              {inner, inner, true},
		"both sides join inside, unnamed":     {inner, inner, false},
		"one side forks straight into outer":  {inner, straight, true},
		"one side forks straight, unnamed":    {inner, straight, false},
		"one side goes on with a named edge":  {inner, single, true},
		"a named edge to a step, unnamed":     {inner, single, false},
		"both sides fork straight into outer": {straight, straight, false},
	}
	slows := []string{"a", "b", ""}
	for name, c := range cases {
		for _, rounds := range []int{1, 2} {
			for _, slow := range slows {
				for seed := int64(1); seed <= 6; seed++ {
					t.Run(fmt.Sprintf("%s/rounds %d/slow %q/seed %d", name, rounds, slow, seed), func(t *testing.T) {
						sp := shapeCase(rounds, false, c.a("a", c.named), c.b("b", c.named))
						if c.named {
							sp.outerNamed = !strings.Contains(name, "unnamed") && !strings.Contains(name, "step")
						}
						rng := rand.New(rand.NewSource(seed))
						steps := sp.steps(rng)
						res, counts, err := runShape(steps, prefixDelay(slow))
						require.NoError(t, err)
						if msg := sp.check(steps, res, counts); msg != "" {
							t.Fatalf("%s\norder [%s]\n%s", msg, stepNames(steps), sp.describe())
						}
					})
				}
			}
		}
	}
}

// Two unnamed inner joins of one fork do not wait for each other.
func TestSiblingInnerJoinsOfOneForkDoNotWaitForEachOther(t *testing.T) {
	for _, named := range []bool{false, true} {
		for _, rounds := range []int{1, 2, 3} {
			for _, slow := range []string{"a", "b", ""} {
				for seed := int64(1); seed <= 6; seed++ {
					t.Run(fmt.Sprintf("named %v/rounds %d/slow %q/seed %d", named, rounds, slow, seed), func(t *testing.T) {
						root := &shapeNode{name: "start", groups: []shapeGroup{
							{kids: shapeLeaves("a", 2, named), join: true, named: named},
							{kids: shapeLeaves("b", 2, named), join: true, named: named},
						}}
						sp := shapeSpec{root: root, rounds: rounds}
						steps := sp.steps(rand.New(rand.NewSource(seed)))
						res, counts, err := runShape(steps, prefixDelay(slow))
						require.NoError(t, err)
						if msg := sp.check(steps, res, counts); msg != "" {
							t.Fatalf("%s\norder [%s]\n%s", msg, stepNames(steps), sp.describe())
						}
					})
				}
			}
		}
	}
}

type shapeGen struct {
	rng *rand.Rand
	n   int
}

func (g *shapeGen) name() string {
	g.n++
	return "n" + strconv.Itoa(g.n)
}

func (g *shapeGen) group(depth int, root bool) shapeGroup {
	grp := shapeGroup{}
	if !root {
		grp.join = g.rng.Intn(4) != 0
	} else {
		grp.join = false
	}
	grp.tail = grp.join && g.rng.Intn(2) == 0
	mode := g.rng.Intn(3) // 0 unnamed, 1 all named, 2 mixed
	grp.named = grp.join && mode == 1 && g.rng.Intn(2) == 0
	for i, k := 0, 2+g.rng.Intn(2); i < k; i++ {
		kid := g.node(depth + 1)
		if mode == 1 || (mode == 2 && g.rng.Intn(2) == 0) {
			kid.edge = kid.name
		}
		grp.kids = append(grp.kids, kid)
	}
	return grp
}

func (g *shapeGen) node(depth int) *shapeNode {
	n := &shapeNode{name: g.name()}
	if depth >= 3 || g.rng.Intn(100) < 40 {
		return n
	}
	for i, k := 0, 1+b2i(g.rng.Intn(5) == 0); i < k; i++ {
		n.groups = append(n.groups, g.group(depth, false))
	}
	return n
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func randomShape(seed int64) shapeSpec {
	g := &shapeGen{rng: rand.New(rand.NewSource(seed))}
	root := &shapeNode{name: "start"}
	if g.rng.Intn(4) == 0 {
		// Two groups with joins of their own, which meet at the outer one.
		for i := 0; i < 2; i++ {
			grp := g.group(0, false)
			grp.join = true
			root.groups = append(root.groups, grp)
		}
	} else {
		root.groups = []shapeGroup{g.group(0, true)}
	}
	sp := shapeSpec{root: root, rounds: 1 + g.rng.Intn(3)}
	if len(root.groups) == 1 {
		named := true
		for _, k := range root.groups[0].kids {
			named = named && k.edge != ""
		}
		sp.outerNamed = named && g.rng.Intn(2) == 0
	}
	// With an edge back into one side, every join has to name its branches, see
	// the known limit in documentation/branching-and-joining.md.
	if sp.outerNamed && g.rng.Intn(2) == 0 {
		var nameAll func(n *shapeNode)
		nameAll = func(n *shapeNode) {
			for i := range n.groups {
				gr := &n.groups[i]
				gr.named = gr.named || gr.join
				for _, k := range gr.kids {
					if k.edge == "" {
						k.edge = "e" + k.name
					}
					nameAll(k)
				}
			}
		}
		nameAll(root)
		var names []string
		var walk func(n *shapeNode)
		walk = func(n *shapeNode) {
			for _, gr := range n.groups {
				for _, k := range gr.kids {
					names = append(names, k.name)
					walk(k)
				}
			}
		}
		walk(root)
		if len(names) > 0 {
			sp.backTo = names[g.rng.Intn(len(names))]
		}
	}
	return sp
}

// Random shapes: every step runs once in each round and the run ends.
// JOIN_SHAPES sets how many to run, from seed JOIN_SHAPES_FROM.
func TestRandomShapesRunEveryStepOncePerRound(t *testing.T) {
	count, from := 30, int64(1)
	if testing.Short() {
		count = 8
	}
	if v := os.Getenv("JOIN_SHAPES"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(t, err)
		count = n
	}
	if v := os.Getenv("JOIN_SHAPES_FROM"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(t, err)
		from = int64(n)
	}
	seeds := make(chan int64)
	var wg sync.WaitGroup
	var mu sync.Mutex
	failed := 0
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seed := range seeds {
				sp := randomShape(seed)
				rng := rand.New(rand.NewSource(seed * 7919))
				steps := sp.steps(rng)
				dr := rand.New(rand.NewSource(seed * 104729))
				delays := map[string]time.Duration{}
				for _, s := range steps {
					delays[s.Name] = []time.Duration{0, 0, 2, 6, 20}[dr.Intn(5)] * time.Millisecond
				}
				res, counts, err := runShape(steps, func(n string) time.Duration { return delays[n] })
				msg := ""
				if err != nil {
					msg = err.Error()
				} else {
					msg = sp.check(steps, res, counts)
				}
				if msg != "" {
					mu.Lock()
					failed++
					if failed > 5 {
						first, _, _ := strings.Cut(msg, ",")
						t.Logf("seed %d: %.80s", seed, first)
					}
					if failed <= 5 {
						t.Errorf("seed %d: %s\norder [%s]\n%s\ndelays %v", seed, msg, stepNames(steps), sp.describe(), delays)
					}
					mu.Unlock()
				}
			}
		}()
	}
	for i := 0; i < count; i++ {
		seeds <- from + int64(i)
	}
	close(seeds)
	wg.Wait()
	if failed > 0 {
		t.Fatalf("%d of %d shapes failed (seeds from %d)", failed, count, from)
	}
}

// A branch that a join with a Count did not wait for can meet the branches of
// the next round at another join. What goes on from there is of that round,
// and the join takes it.
func TestALateBranchThatMeetsTheNextRoundDoesNotStopIt(t *testing.T) {
	w := func(n string, next ...string) *Step {
		s := &Step{Name: n, Activity: "w", Parameters: map[string]any{"text": n}}
		for _, x := range next {
			s.Next = append(s.Next, &Edge{Step: x})
		}
		return s
	}
	for _, slow := range []string{"b", "b x", "b y"} {
		for seed := int64(1); seed <= 5; seed++ {
			t.Run(fmt.Sprintf("slow %s/seed %d", slow, seed), func(t *testing.T) {
				steps := []*Step{
					w("fork", "a", "b"),
					w("a", "count1"),
					w("b", "all"),
					{Name: "count1", Join: &JoinConfig{Count: 1}, Next: []*Edge{{Step: "after"}}},
					w("after", "count"),
					{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round", Next: []*Edge{
						{Step: "again", Condition: "state.round < 3"},
						{Step: "end", Condition: "state.round >= 3"},
					}},
					w("again", "x", "y"),
					w("x", "all"),
					w("y", "all"),
					{Name: "all", Join: &JoinConfig{}, Next: []*Edge{{Step: "count1"}}},
					w("end"),
				}
				rand.New(rand.NewSource(seed)).Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
				steps = slices.Insert(steps, 0, &Step{Name: "init", Activity: "one", Store: "round", Next: []*Edge{{Step: "fork"}}})
				res, counts, err := runShape(steps, func(n string) time.Duration {
					if slices.Contains(strings.Fields(slow), n) {
						return 100 * time.Millisecond
					}
					return time.Millisecond
				})
				require.NoError(t, err)
				if res.Status != ExecutionStatusCompleted || counts["after"] != 2 || counts["end"] != 1 {
					t.Fatalf("status %s, error %v, after ran %d times, want 2, end %d times, want 1 (%v)",
						res.Status, res.Error, counts["after"], counts["end"], counts)
				}
			})
		}
	}
}

// Random branches that all go through one shared step before they meet. The
// shared step runs once for each branch, and each round goes on once.
func TestRandomBranchesThroughASharedStep(t *testing.T) {
	for seed := int64(1); seed <= 40; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			k := 2 + rng.Intn(3)
			rounds := 1 + rng.Intn(3)
			named := rng.Intn(2) == 0
			var steps []*Step
			fork := fstep("start", "")
			join := &Step{Name: "j", Join: &JoinConfig{}, Next: []*Edge{{Step: "after"}}}
			want := map[string]int{"start": rounds, "sh": k * rounds, "after": rounds, "end": 1}
			for i := 0; i < k; i++ {
				first := fmt.Sprintf("b%d", i)
				edge := &Edge{Step: first}
				if named {
					edge.BranchName = first
					join.Join.Branches = append(join.Join.Branches, first)
				}
				fork.Next = append(fork.Next, edge)
				steps = append(steps, fstep(first, "", goTo("sh")))
				want[first] = rounds
			}
			steps = append(steps, fork, join, fstep("sh", "", goTo("j")), fstep("after", "", goTo("count")),
				&Step{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round", Next: []*Edge{
					{Step: "start", Condition: fmt.Sprintf("state.round < %d", rounds+1)},
					{Step: "end", Condition: fmt.Sprintf("state.round >= %d", rounds+1)},
				}}, fstep("end", ""))
			rng.Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
			steps = slices.Insert(steps, 0, &Step{Name: "init", Activity: "one", Store: "round", Next: []*Edge{{Step: "start"}}})
			slow := fmt.Sprintf("b%d", rng.Intn(k))
			res, counts, err := runShape(steps, func(n string) time.Duration {
				if n == slow {
					return 30 * time.Millisecond
				}
				return time.Millisecond
			})
			require.NoError(t, err)
			if msg := wantRuns(res, counts, want); msg != "" {
				t.Fatal(msg)
			}
		})
	}
}

// A join with a Count that names only some of the branches. The others go
// their own way. Each round goes on once, whichever named branch is first.
func TestRandomCountJoinThatNamesSomeOfTheBranches(t *testing.T) {
	for seed := int64(1); seed <= 40; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			named := 2 + rng.Intn(2)
			others := 1 + rng.Intn(2)
			// A branch name cannot be used again while its branch still runs, and
			// a branch the join did not wait for may still run in the next round.
			rounds := 1
			fork := fstep("start", "")
			join := &Step{Name: "j", Join: &JoinConfig{Count: 1}, Next: []*Edge{{Step: "after"}}}
			want := map[string]int{"start": rounds, "after": rounds, "end": 1}
			var steps []*Step
			for i := 0; i < named+others; i++ {
				first := fmt.Sprintf("b%d", i)
				fork.Next = append(fork.Next, &Edge{Step: first, BranchName: first})
				want[first] = rounds
				if i < named {
					join.Join.Branches = append(join.Join.Branches, first)
					steps = append(steps, fstep(first, "", goTo("j")))
				} else {
					steps = append(steps, fstep(first, ""))
				}
			}
			steps = append(steps, fork, join, fstep("after", "", goTo("count")),
				&Step{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round", Next: []*Edge{
					{Step: "start", Condition: fmt.Sprintf("state.round < %d", rounds+1)},
					{Step: "end", Condition: fmt.Sprintf("state.round >= %d", rounds+1)},
				}}, fstep("end", ""))
			rng.Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
			steps = slices.Insert(steps, 0, &Step{Name: "init", Activity: "one", Store: "round", Next: []*Edge{{Step: "start"}}})
			slow := fmt.Sprintf("b%d", rng.Intn(named+others))
			res, counts, err := runShape(steps, func(n string) time.Duration {
				if n == slow {
					return 30 * time.Millisecond
				}
				return time.Millisecond
			})
			require.NoError(t, err)
			if msg := wantRuns(res, counts, want); msg != "" {
				t.Fatal(msg)
			}
		})
	}
}

// repairShape: every branch passes a check, and some are sent to a repair of
// their own, which forks and joins, and then to the check again.
func repairShape(seed int64) (steps []*Step, want map[string]int, delay func(string) time.Duration) {
	rng := rand.New(rand.NewSource(seed))
	k, rounds := 2+rng.Intn(2), 1+rng.Intn(3)
	named := rng.Intn(2) == 0
	fork, check := fstep("start", ""), fstep("check", "")
	outer := &Step{Name: "outer", Join: &JoinConfig{}, Next: []*Edge{{Step: "after"}}}
	want = map[string]int{"start": rounds, "check": 0, "after": rounds, "end": 1}
	when := func(step, side string) *Edge {
		return &Edge{Step: step, Condition: fmt.Sprintf("state.side == %q", side)}
	}
	for i := 0; i < k; i++ {
		first, tail := fmt.Sprintf("s%d", i), fmt.Sprintf("t%d", i)
		edge := &Edge{Step: first}
		if named {
			edge.BranchName = first
			outer.Join.Branches = append(outer.Join.Branches, first)
		}
		fork.Next = append(fork.Next, edge)
		steps = append(steps, fstep(first, "side", goTo("check")))
		want[first] = rounds
		want["check"] += rounds
		if i > 1 && rng.Intn(2) == 0 { // this one passes the check at once
			check.Next = append(check.Next, when("outer", first))
			continue
		}
		fix, inner := fmt.Sprintf("fix%d", i), &Step{Name: fmt.Sprintf("in%d", i), Join: &JoinConfig{}, Next: []*Edge{{Step: tail}}}
		fixStep := fstep(fix, "")
		innerNamed := rng.Intn(3) == 0
		for j := 0; j < 2; j++ {
			part := fmt.Sprintf("p%d-%d", i, j)
			e := &Edge{Step: part}
			if innerNamed {
				e.BranchName = part
				inner.Join.Branches = append(inner.Join.Branches, part)
			}
			fixStep.Next = append(fixStep.Next, e)
			steps = append(steps, fstep(part, "", goTo(inner.Name)))
			want[part] = rounds
		}
		steps = append(steps, fixStep, inner, fstep(tail, "side", goTo("check")))
		check.Next = append(check.Next, when(fix, first), when("outer", tail))
		want[fix], want[tail] = rounds, rounds
		want["check"] += rounds
	}
	steps = append(steps, fork, check, outer, fstep("after", "", goTo("count")),
		&Step{Name: "count", Activity: "add", Parameters: map[string]any{"n": "${state.round}"}, Store: "round", Next: []*Edge{
			{Step: "start", Condition: fmt.Sprintf("state.round < %d", rounds+1)},
			{Step: "end", Condition: fmt.Sprintf("state.round >= %d", rounds+1)},
		}}, fstep("end", ""))
	rng.Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
	steps = slices.Insert(steps, 0, &Step{Name: "init", Activity: "one", Store: "round", Next: []*Edge{{Step: "start"}}})
	delays := map[string]time.Duration{}
	for _, s := range steps {
		delays[s.Name] = []time.Duration{0, 0, 2, 6, 20}[rng.Intn(5)] * time.Millisecond
	}
	return steps, want, func(n string) time.Duration { return delays[n] }
}

func TestRandomRepairsBehindASharedCheck(t *testing.T) {
	for seed := int64(1); seed <= 60; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			steps, want, delay := repairShape(seed)
			res, counts, err := runShape(steps, delay)
			require.NoError(t, err)
			if msg := wantRuns(res, counts, want); msg != "" {
				t.Fatal(msg)
			}
		})
	}
}
