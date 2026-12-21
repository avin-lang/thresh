# thresh — design (draft 1, 2026-12-21)

## What it is

A parallel data-processing engine. A `Dataset[T]` is a **lazy plan**: transformations build a
tree of steps and nothing runs until an action (`collect`, `count`, `reduce`, `save`, …) asks for a
result. The data is split into **partitions**; each step runs on every partition in parallel; steps
that need records grouped by key are separated by a **shuffle**, which sends each record to the
partition that owns its key.

## Two purposes

1. **A real engine** for avin programs that process more data than one loop should.
2. **A stressor for avin.** thresh uses every language feature where the feature fits naturally,
   and `coverage.md` records where each one is used, or why it is not. A feature forced in only to
   tick a box is not a use. A gap or bug in avin found here is reported to the avin session, never
   worked around.

Its single-machine core, polished, is the closing chapter of the book *Abstraction, Versatility,
Intuition, Naturalness: The Avin Language for Working Programmers* (`edadma/tour`). That chapter's
shuffle figure, drawn from a traced run, is the book's cover. So the core's code has to read well
enough to be printed and explained.

## Stages

| # | Stage | Contents |
|---|---|---|
| 1 | Plans and narrow steps (and the optimizer: plan rewrites by deep pattern matching) | `Dataset[T]`; sources (`parallelize`, `textFile(s)`, CSV, SIFT); `map`, `filter`, `flatMap`, `mapPartitions`, `union`, `sample`; actions `collect`, `count`, `reduce`, `fold`, `take`, `foreach`, `save`; a sequential executor that defines the meaning every later executor must match |
| 2 | The shuffle | key-value datasets; a hash partitioner and a range partitioner; `groupByKey`, `reduceByKey`, `aggregateByKey`, `sortByKey`, `distinct`, `join` (inner, left, right, full), `cogroup`; splitting the plan into stages at each shuffle |
| 3 | Parallel execution | executors on lightweight threads and on actors; tasks; a failed task as an error value naming its stage and partition; retries; `cache`; the optional **trace** (each record's partition slot and reducer slot) that draws the shuffle figure |
| 4 | Working with it | a REPL session with thresh ready (like `spark-shell`); a terminal progress line per stage; `explain()` printing the plan; metrics (time, records, shuffle bytes, skew per stage) |
| 5 | Distributed | a driver and workers over the network; the network shuffle; worker loss and recomputation from the plan |
| 6 | Operations | modelled on marshal: a daemon and CLI (`submit`, `ls`, `status`, `tail`, `kill`, `history`, `stats`), `thresh top`, a JSON events stream, a remote API; memory per stage **learned from past runs**, the way marshal learns per owner and kind; a web dashboard on the same API |

The book takes stages 1–3 and the REPL from stage 4.

## Laws every executor keeps

Stated as contracts and tested as properties across executors:

- The result of a plan does not depend on the executor, the number of partitions or the scheduling
  order. Where order is not part of the operation, results are compared as multisets.
- A shuffle loses and duplicates no record: the multiset of records after it equals the multiset
  before.
- Every record with a given key lands in exactly one partition, the one the partitioner names.
- `reduceByKey(f)` equals `groupByKey().mapValues(_.reduce(f))` for an associative `f`.

## Open questions

- Partitions of records held in memory only at first, or spilling to disk from stage 2?
- `Dataset[T]` covariant (`Dataset[+T]`)? Likely yes: a `Dataset[Dog]` should serve where a
  `Dataset[Animal]` is wanted.
- The row API: tuples and user records only, or also a schema'd row (SIFT schemas)?
