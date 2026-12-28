package workflow

import (
	"maps"
	"reflect"
	"slices"
	"strings"
)

// JoinedState says that a variable holds what a join in a loop stored: the
// variables of a branch, or a part of them.
type JoinedState struct {
	// By is the join step.
	By string `json:"by"`
	// In has the variables inside this one that joins stored before, by name.
	In map[string]*JoinedState `json:"in,omitempty"`
}

func inName(name, prefix string) bool { return strings.HasPrefix(name, prefix+".") }

// joinedIn returns what joins stored inside the variable name, and whether a
// join stored that variable or something in it.
func joinedIn(joined map[string]*JoinedState, name string) (in map[string]*JoinedState, found bool) {
	in = map[string]*JoinedState{}
	for key, j := range joined {
		switch {
		case key == name:
			maps.Copy(in, j.In)
			found = true
		case inName(key, name):
			in[key[len(name)+1:]] = j
			found = true
		case inName(name, key):
			deeper, also := joinedIn(j.In, name[len(key)+1:])
			maps.Copy(in, deeper)
			found = found || also
		}
	}
	return in, found
}

// forgetJoined removes what joined has of a variable that is written anew.
func forgetJoined(joined map[string]*JoinedState, name string) {
	maps.DeleteFunc(joined, func(key string, _ *JoinedState) bool { return key == name || inName(key, name) })
}

// inLoop reports whether step can run again after itself.
func (e *Execution) inLoop(step *Step) bool {
	return slices.ContainsFunc(step.successors(), func(next string) bool { return e.canReach(next, step.Name) })
}

// roundCleaner takes the results of an earlier round out of the variables that
// a join stores. Without it a join in a loop would store its last result inside
// the new one, and the state would double with each round.
type roundCleaner struct {
	workflow *Workflow
	join     string
	// done has the result for a value, as several branches can share it.
	done map[cleanedValue]cleanedState
}

type cleanedValue struct {
	joined *JoinedState
	value  uintptr
}

type cleanedState struct {
	value  map[string]any // the value that was cleaned, which keeps its address in use
	vars   map[string]any
	joined map[string]*JoinedState
}

// clean returns vars and joined without what the join itself stored, and
// without what another join stored before the round began. It changes neither.
func (c *roundCleaner) clean(vars map[string]any, joined map[string]*JoinedState) (map[string]any, map[string]*JoinedState) {
	left := make(map[string]*JoinedState, len(joined))
	for _, name := range slices.Sorted(maps.Keys(joined)) {
		j := joined[name]
		field, _ := getNestedField(vars, name)
		value, ok := field.(map[string]any)
		if !ok {
			continue
		}
		if j.By == c.join || c.workflow.isOfEarlierRound(j.By, c.join) {
			vars = withField(vars, strings.Split(name, "."), nil)
			continue
		}
		key := cleanedValue{j, reflect.ValueOf(value).Pointer()}
		inner, ok := c.done[key]
		if !ok {
			inner.value = value
			inner.vars, inner.joined = c.clean(value, j.In)
			c.done[key] = inner
		}
		if reflect.ValueOf(inner.vars).Pointer() != key.value {
			vars = withField(vars, strings.Split(name, "."), inner.vars)
			j = &JoinedState{By: j.By, In: inner.joined}
		}
		left[name] = j
	}
	return vars, left
}

// withField returns a copy of vars with another value for a field, or without
// the field when value is nil. A map that this leaves empty goes as well.
func withField(vars map[string]any, path []string, value map[string]any) map[string]any {
	out := copyMap(vars)
	if len(path) > 1 {
		next, _ := vars[path[0]].(map[string]any)
		if next = withField(next, path[1:], value); value != nil || len(next) > 0 {
			value = next
		}
	}
	if value == nil {
		delete(out, path[0])
	} else {
		out[path[0]] = value
	}
	return out
}

// isOfEarlierRound reports whether what the join writer stored can be there at
// join only since an earlier round of a loop: each way from writer to join
// passes the one step by which the loop is entered. It is false when a loop is
// entered at several steps, as the order in a round is not known then.
func (w *Workflow) isOfEarlierRound(writer, join string) bool {
	key := [2]string{writer, join}
	w.order.mu.Lock()
	defer w.order.mu.Unlock()
	if known, ok := w.order.earlier[key]; ok {
		return known
	}
	if w.order.earlier == nil {
		w.order.earlier = map[[2]string]bool{}
	}
	earlier := w.computeEarlierRound(writer, join)
	w.order.earlier[key] = earlier
	return earlier
}

func (w *Workflow) computeEarlierRound(writer, join string) bool {
	within := map[string]bool{}
	for _, s := range w.steps {
		within[s.Name] = true
	}
	for whole := true; ; whole = false {
		// The innermost loop with both steps, of those that are left.
		next, previous := map[string][]string{}, map[string][]string{}
		for _, s := range w.steps {
			for _, to := range s.successors() {
				if within[s.Name] && within[to] {
					next[s.Name] = append(next[s.Name], to)
					previous[to] = append(previous[to], s.Name)
				}
			}
		}
		after, before := reachedFrom(join, next), reachedFrom(join, previous)
		if !after[writer] || !before[writer] {
			return !whole && !before[writer]
		}
		loop := map[string]bool{}
		for name := range after {
			if before[name] {
				loop[name] = true
			}
		}
		entries := map[string]bool{}
		if w.start != nil && loop[w.start.Name] {
			entries[w.start.Name] = true
		}
		for _, s := range w.steps {
			for _, to := range s.successors() {
				if !loop[s.Name] && loop[to] {
					entries[to] = true
				}
			}
		}
		switch {
		case len(entries) != 1 || entries[writer]:
			return false
		case entries[join]:
			return true
		}
		maps.DeleteFunc(loop, func(name string, _ bool) bool { return entries[name] })
		within = loop
	}
}

// reachedFrom returns the steps to which edges lead from start. start is one of
// them only when it lies in a loop.
func reachedFrom(start string, edges map[string][]string) map[string]bool {
	seen := map[string]bool{}
	todo := slices.Clone(edges[start])
	for len(todo) > 0 {
		name := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		if !seen[name] {
			seen[name] = true
			todo = append(todo, edges[name]...)
		}
	}
	return seen
}
