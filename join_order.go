package workflow

import (
	"slices"
	"strings"
	"sync"
)

// joinOrder tells how the steps of a workflow lie in one round: whether a
// step can lead to another without the run starting over. A loop in the
// workflow leads back to a step that all the others hang on, so such a path
// is not part of a round. It is worked out once per workflow.
type joinOrder struct {
	once sync.Once
	// dominators maps a step to the steps that every path from the start to it
	// passes, itself included. A step that cannot be reached is not in it.
	dominators map[string]map[string]bool

	mu    sync.Mutex
	reach map[[3]string]bool
	// earlier has the answers of isOfEarlierRound.
	earlier map[[2]string]bool

	canMu  sync.Mutex
	canHit map[[2]string]bool
}

// successors returns the steps that a step can lead to: every edge, catch
// handler and timeout route.
func (s *Step) successors() []string {
	var out []string
	for _, edge := range s.Next {
		out = append(out, edge.Step)
	}
	for _, handler := range s.Catch {
		out = append(out, handler.Next)
	}
	if s.WaitSignal != nil && s.WaitSignal.OnTimeout != "" {
		out = append(out, s.WaitSignal.OnTimeout)
	}
	return out
}

func (w *Workflow) computeDominators() {
	w.order.dominators = map[string]map[string]bool{}
	if w.start == nil {
		return
	}
	// The steps that can be reached, in the order in which they are found.
	var names []string
	seen := map[string]bool{w.start.Name: true}
	preds := map[string][]string{}
	for queue := []string{w.start.Name}; len(queue) > 0; queue = queue[1:] {
		name := queue[0]
		names = append(names, name)
		step, ok := w.stepsByName[name]
		if !ok {
			continue
		}
		for _, next := range step.successors() {
			if _, ok := w.stepsByName[next]; !ok {
				continue
			}
			preds[next] = append(preds[next], name)
			if !seen[next] {
				seen[next] = true
				queue = append(queue, next)
			}
		}
	}
	dom := map[string]map[string]bool{w.start.Name: {w.start.Name: true}}
	for _, name := range names[1:] {
		all := map[string]bool{}
		for _, n := range names {
			all[n] = true
		}
		dom[name] = all
	}
	for changed := true; changed; {
		changed = false
		for _, name := range names[1:] {
			var meet map[string]bool
			for _, p := range preds[name] {
				if meet == nil {
					meet = map[string]bool{}
					for n := range dom[p] {
						meet[n] = true
					}
					continue
				}
				for n := range meet {
					if !dom[p][n] {
						delete(meet, n)
					}
				}
			}
			if meet == nil {
				meet = map[string]bool{}
			}
			meet[name] = true
			if len(meet) != len(dom[name]) {
				dom[name] = meet
				changed = true
			}
		}
	}
	w.order.dominators = dom
}

func (w *Workflow) reachesInRound(from, to string) bool {
	return w.reachesInRoundScoped(from, to, nil)
}

// reachesInRoundScoped reports whether the step to can be reached from the step
// from without passing a step that every path to both of them passes. The
// two steps themselves do not count as such a step, the start step does.
//
// scope holds the steps at which the branches that wait were started. A step
// that every path to both passes cuts only if every path to a step of scope
// passes it too: a step that comes after where they were started belongs to
// one branch, not to what they have in common. With no scope all of them cut.
func (w *Workflow) reachesInRoundScoped(from, to string, scope []string) bool {
	w.order.once.Do(w.computeDominators)
	key := [3]string{from, to, strings.Join(scope, "\x00")}
	w.order.mu.Lock()
	defer w.order.mu.Unlock()
	if got, ok := w.order.reach[key]; ok {
		return got
	}
	if w.order.reach == nil {
		w.order.reach = map[[3]string]bool{}
	}
	cut := map[string]bool{}
	for name := range w.order.dominators[from] {
		if !w.order.dominators[to][name] || name == from || name == to {
			continue
		}
		if slices.ContainsFunc(scope, func(at string) bool { return !w.order.dominators[at][name] }) {
			continue
		}
		cut[name] = true
	}
	found := false
	seen := map[string]bool{from: true}
	for queue := []string{from}; len(queue) > 0 && !found; queue = queue[1:] {
		step, ok := w.stepsByName[queue[0]]
		if !ok {
			continue
		}
		for _, next := range step.successors() {
			if next == to {
				found = true
				break
			}
			if !seen[next] && !cut[next] {
				seen[next] = true
				queue = append(queue, next)
			}
		}
	}
	w.order.reach[key] = found
	return found
}
