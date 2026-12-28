# Branching and Joining

Workflows execute as a directed graph. When a step has multiple matching
outgoing edges, the engine creates parallel branches that run concurrently.
Join steps bring branches back together.

## How branching works

Every step has a `Next` field with outgoing edges. Each edge can have a
`Condition` (an expression that must evaluate to true) and a `BranchName`:

```go
{
    Name:     "Route",
    Activity: "classify",
    Store:    "classification",
    Next: []*workflow.Edge{
        {Step: "Process A", BranchName: "a", Condition: `state.classification == "typeA"`},
        {Step: "Process B", BranchName: "b", Condition: `state.classification == "typeB"`},
        {Step: "Process C"},  // unconditional, continues on current branch
    },
}
```

When multiple edges match:
- Each matching edge creates a new branch running in its own goroutine.
- Each child branch receives a **deep copy** of the parent's state.
- After branching, branches are fully independent — no shared mutable state.

Named branches (via `BranchName`) are important for two reasons:
1. They can be referenced by join steps.
2. They can be referenced by workflow outputs.

## Edge matching strategies

By default (`EdgeMatchingAll`), all matching edges create branches. Use
`EdgeMatchingFirst` to follow only the first matching edge — useful for
if/else-if/else patterns:

```go
{
    Name:                 "Decision",
    Activity:             "evaluate",
    EdgeMatchingStrategy: workflow.EdgeMatchingFirst,
    Next: []*workflow.Edge{
        {Step: "High",    Condition: "state.score > 80"},
        {Step: "Medium",  Condition: "state.score > 50"},
        {Step: "Low"},    // default: matches when nothing above does
    },
}
```

See [Edge Matching Strategies](edge-matching-strategies.md) for more detail.

## Conditional branching

Conditions are expressions evaluated by the configured script engine. They
have access to `state.*` (branch variables) and `inputs.*` (workflow inputs):

```go
Next: []*workflow.Edge{
    {Step: "Handle Prime",     Condition: `state.is_prime == true && state.category == "small"`},
    {Step: "Handle Composite", Condition: `state.is_prime == false`},
}
```

String literals in conditions must be double-quoted — the expression engine
follows Go lexical rules.

## Fan-out: parallel branches

Create named parallel branches that you'll join later:

```go
{
    Name:     "Start",
    Activity: "setup",
    Store:    "initial_value",
    Next: []*workflow.Edge{
        {Step: "Process A", BranchName: "a"},
        {Step: "Process B", BranchName: "b"},
        {Step: "Wait For Results", BranchName: "final"},
    },
}
```

This creates three branches:
- Branch `a` runs `Process A`
- Branch `b` runs `Process B`
- Branch `final` runs `Wait For Results` (which will join the other two)

Each branch starts with a copy of the parent's state, including
`initial_value`.

## Joining branches

A join step waits for specified branches to complete, then merges selected
variables from those branches into its own state:

```go
{
    Name: "Wait For Results",
    Join: &workflow.JoinConfig{
        Branches: []string{"a", "b"},
        BranchMappings: map[string]string{
            "a.result_a": "valueA",   // extract a specific variable
            "b.result_b": "valueB",
            // "a": "all_of_a"        // or store the entire branch state
        },
    },
    Next: []*workflow.Edge{{Step: "Combine"}},
}
```

### JoinConfig fields

| Field | Description |
|-------|-------------|
| `Branches` | Names of branches to wait for. Without it, the join waits for every branch that can still arrive |
| `Count` | Number of branches to wait for (0 = all of them) |
| `BranchMappings` | How to extract data from completed branches |

One of the branches that arrived goes on after the join, and the others end
there. It is the first one in the order of `Branches`, after any that the join
does not name; those are taken in the order in which they started. When they
were started by different branches, that order can depend on which was faster.

### BranchMappings

Mappings use dot notation:

```go
BranchMappings: map[string]string{
    "a.result":     "result_from_a",  // state variable "result" from branch "a"
    "b.data.count": "b_count",        // nested field extraction
    "a":            "branch_a_state", // entire branch state as a map
}
```

The left side is `branchName.variableName` (source). The right side is the
variable name in the joining branch (destination).

A named branch may end by starting other branches that go on to the join. Then
the join waits for all of them, and the named branch is represented by their
variables. When several of them arrive, their variables are merged in the order
of their start, then of their branch ids, and a later one replaces an earlier
one where they share a name.

A branch belongs to a name only for the start of that name that began it. A
loop that starts the name again begins a new branch, and the join of the next
round waits for that one, not for the branch of an earlier round or for a
sibling that has the same name in another round.

A branch that waits at another join does not hold up this join when that join
needs a branch that is here, or on its way here.

The order of the steps in the definition decides nothing. A join that is ready
on its own is completed first. Only when none is, the engine leaves out the
branches that wait at a join which cannot complete without a branch that is
here, and completes a join that is then ready. The graph of the steps decides
which join is the inner one: a join that leads to another within one round of
the workflow, without passing a step that every path to both goes through, is
inner to it. Joins that do not lead to each other, such as the joins of two
sibling forks, do not wait for each other. Only where each leads to the other,
as in a loop, do the start numbers of the branches decide, and where those tie
or are not known the run ends with an error that names what waits.

A step that comes before two joins does not make them wait for each other, as
long as it lies on the way of the branches of both. The engine records the step
at which a branch was forked. A checkpoint written before that was recorded
loads, and the joins of its branches are ordered as above.

**Known limit.** When an edge leads back into only one side of a fork, even one
whose condition is never true, name the branches (`Branches`) of every join
between that fork and the join that ends it, and of that join too. A join
without them cannot always tell the branches of that side from the others. The
run can then end with an error. When the outer join is the one without names, it
can also complete too early, so that the steps after it run more than once.

When branches meet at a join, one of them goes on and the others end. The one
that goes on stands for all of them: a later join that names a branch which
ended there waits for it.

A join without `Branches` takes the variables of every branch that arrived, and
of every branch that ended before it, the one that forked included.
Only the names listed in `Branches` are replaced by the variables of the
branches they started. The branch that forked keeps its own data.

In a loop, a join replaces what it stored in the round before. The stored
variables of a branch do not hold it a second time: after a join of `a` and `b`
there is `state.a`, but no `state.a.a` with the round before. The same holds for
what a later join of the loop stored in the round before: `state.c` stays, and
there is no `state.a.c`. To keep a value of an earlier round, store it under a
name of its own. Store only the field you need, not the whole `state.a`: what a
step stores is never left out, so such copies nest inside each other and can
double with each round. What other joins stored earlier in the same round stays, and so
does every value that a step stored, also under the name of a branch. When a loop
can be entered at several steps, the order of its joins in a round is not known,
and only a join's own earlier result is left out. With several joins in a row the
state can then get large. Lead the edge back to the fork, or map only the values
you need.

Name the branches of a loop that runs for many rounds. A branch without a name
gets a new id each round, and its state is kept beside those of the rounds
before.

### Partial joins

Set `Count` to join after a subset of branches complete:

```go
Join: &workflow.JoinConfig{
    Branches: []string{"a", "b", "c"},
    Count:    2,  // proceed after any 2 of the 3 complete
    BranchMappings: map[string]string{
        "a.result": "resultA",
        "b.result": "resultB",
        "c.result": "resultC",
    },
}
```

Variables from branches that haven't completed yet will not be available
in the mappings.

After the join completes, a branch that is still running is late. The branches
that a late branch starts are late too. A late branch that arrives at the join
ends there and does not run the steps after it. A join in a loop accepts
the next round again.

A branch that a named branch started before the join went on is late as well.
A late branch stays late when the run resumes from a checkpoint, and when it
arrives at an inner join, the branch that goes on from there is late too.
A branch that arrives at a join clears the lateness only if the join could count
it: a join with `Branches` that does not name the branch, or one of the branches
it came from, does not count it, and the late branch is the one that goes on.

## Each loops

The `Each` field on a step runs its activity once for each item of a
collection, one after the other, in the same branch:

```go
{
    Name:     "Process Items",
    Activity: "process_item",
    Each: &workflow.Each{
        Items: "${state.items}",  // expression that evaluates to a slice
        As:    "item",            // variable name for the current item
    },
    Store: "processed",
    Next:  []*workflow.Edge{{Step: "Done"}},
}
```

`Items` is evaluated when the step begins. For each element:
1. The current element is set as the variable named by `As`.
2. The activity executes with access to that variable.

A checkpoint follows each item. A retry and a resume go on with the first item
that did not finish, and with the same list. A resume evaluates `Items` again,
but only to give the items that are still the same their Go types back. A list
that JSON cannot hold is not saved: the resume then takes the new list, and
skips as many items as had finished. An activity MUST NOT change a result after it returned it,
because a checkpoint can be written at any time.

Each item has its own `Context.History` and its own wait. When the step runs again, as in a loop or
after a catch, it begins with a new list and its first item.

`Items` can be a slice, array, map, or scalar. The `script.EachValue`
helper handles the conversion internally. Maps iterate over values.

## Complete fan-out/fan-in example

```go
wf, _ := workflow.New(workflow.Options{
    Name: "parallel-pipeline",
    Steps: []*workflow.Step{
        {
            Name:     "Setup",
            Activity: "setup_data",
            Store:    "initial_value",
            Next: []*workflow.Edge{
                {Step: "Process A", BranchName: "a"},
                {Step: "Process B", BranchName: "b"},
                {Step: "Join", BranchName: "final"},
            },
        },
        {
            Name:     "Process A",
            Activity: "work_a",
            Store:    "result_a",
            // terminal: no Next edges
        },
        {
            Name:     "Process B",
            Activity: "work_b",
            Store:    "result_b",
            // terminal: no Next edges
        },
        {
            Name: "Join",
            Join: &workflow.JoinConfig{
                Branches: []string{"a", "b"},
                BranchMappings: map[string]string{
                    "a.result_a": "valueA",
                    "b.result_b": "valueB",
                },
            },
            Next: []*workflow.Edge{{Step: "Finalize"}},
        },
        {
            Name:     "Finalize",
            Activity: "combine",
            Store:    "final_result",
        },
    },
    Outputs: []*workflow.Output{
        {Name: "result", Variable: "final_result", Branch: "final"},
    },
})
```

This workflow:
1. Runs `Setup`, then fans out into three branches.
2. Branches `a` and `b` run their work in parallel.
3. Branch `final` hits the `Join` step and waits for `a` and `b` to complete.
4. After joining, it extracts `result_a` and `result_b` into its own state.
5. The `Finalize` step combines the results.
6. The workflow output is extracted from branch `final`.

An output can name several branches with `Branches` when the value may sit
in any of them, for example after a conditional fork:

```go
{Name: "result", Variable: "final_result", Branches: []string{"fast", "slow"}}
```

Of the listed branches that exist, the one that finished last is used. On a
tie, the later one in the list wins. `Branch`, if also set, is one more
candidate. The output fails if none of the branches exists.

## State isolation

After branching, each branch has its own copy of all state variables.
Changes in one branch are invisible to others. This eliminates race
conditions and makes the concurrency model straightforward.

```go
// Branch "a" sets result_a = 200
// Branch "b" sets result_b = 300
// Neither sees the other's writes
// The join step explicitly pulls the values it needs via BranchMappings
```

If you need data from parallel branches, you must join them. There is no
way to read another branch's state directly.

## Resuming

A run resumes from its last checkpoint. If every branch in that checkpoint had
completed, the run is finished and resuming does not run a step again. It ends
the normal way: the callbacks run and the last checkpoint is saved as
completed.

A checkpoint that was saved by an older version has no start numbers. They are
given when it loads: a parent before its branches, then by branch id. The parents
of a branch are rebuilt from its parent id. Where a branch name was used again,
this can fail to tell a branch from its parent, and a join that depends on it
may end with the error above.

A named branch that had already started other branches when such a checkpoint
was saved has no parent id on them. Their parents are not known, and resuming
is best effort: a join that depends on them may end with the error above.
