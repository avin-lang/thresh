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

## The first milestone: useful in its own right (user, 2026-12-21)

*"I should be able to write a serious program in avin that processes a huge amount of data, and run
the program the normal way and then under thresh, and see a speedup."* thresh is worked on until
this holds; the book waits for it. Concretely:

- **Inputs larger than memory.** A source reads files lazily, a partition at a time, by byte ranges
  split on line boundaries; nothing requires the whole dataset in memory. A shuffle that outgrows
  its memory budget spills to disk.
- **The same program, two ways.** A thresh program runs under the sequential executor (one thread,
  the reference meaning) or the parallel executor, chosen at run time (a flag or environment
  variable), with identical results.
- **A benchmark suite** (`bench/`): several serious workloads (word count over a multi-gigabyte
  text corpus, group-and-aggregate over a large CSV of generated sales records, a join of two large
  tables, a sort), each written **twice**: as an ordinary avin program with loops and collections,
  and with thresh. A generator makes the data at a chosen size (1 GB, 10 GB). `bench/RESULTS.md`
  records plain avin, thresh sequential and thresh parallel, times and peak memory, on this machine
  (18 cores, 64 GB).
- **The bar:** thresh parallel clearly beats the plain program on every workload, scaling with
  cores on CPU-bound work, and handles the size at which the plain in-memory program runs out of
  memory.

## Stages

| # | Stage | Contents |
|---|---|---|
| 1 | Plans and narrow steps (and the optimizer: plan rewrites by deep pattern matching) | `Dataset[T]`; sources (`parallelize`, `textFile(s)`, CSV, SIFT); `map`, `filter`, `flatMap`, `mapPartitions`, `union`, `sample`; actions `collect`, `count`, `reduce`, `fold`, `take`, `foreach`, `save`; a sequential executor that defines the meaning every later executor must match |
| 2 | The shuffle | key-value datasets; a hash partitioner and a range partitioner; `groupByKey`, `reduceByKey`, `aggregateByKey`, `sortByKey`, `distinct`, `join` (inner, left, right, full), `cogroup`; splitting the plan into stages at each shuffle |
| 3 | Parallel execution | executors on lightweight threads and on actors; tasks; a failed task as an error value naming its stage and partition; `cache`; the optional **trace** (each record's partition slot and reducer slot) that draws the shuffle figure |
| 4 | Working with it | a REPL session with thresh ready; a terminal progress line per stage; `explain()` printing the plan; metrics (time, records, shuffle bytes, skew per stage) |
| 5 | Distributed | a driver and workers over the network; the network shuffle; worker loss and recomputation from the plan |
| 6 | Operations | modelled on marshal: a daemon and CLI (`submit`, `ls`, `status`, `tail`, `kill`, `history`, `stats`), `thresh top`, a JSON events stream, a remote API; memory per stage **learned from past runs**, the way marshal learns per owner and kind; a web dashboard on the same API |

The milestone above needs stages 1–3, file sources that stream, spilling, and the benchmark suite.
The book takes stages 1–3 and the REPL from stage 4.

## Work order (items, one agent each)

1. **core**: `Dataset[T]` as a lazy plan; `parallelize`; `map`, `filter`, `flatMap`,
   `mapPartitions`, `union`; actions `collect`, `count`, `reduce`, `fold`, `take`, `foreach`; the
   sequential executor; the laws as property tests.
2. **files**: streaming text sources split by byte ranges on line boundaries; `textFile`,
   `textFiles` (globs); `saveAsTextFile`; CSV and SIFT sources.
3. **shuffle**: key-value datasets, partitioners, `reduceByKey`, `groupByKey`, `aggregateByKey`,
   `distinct`, `sortByKey`, joins; stages split at shuffles; still sequential.
4. **parallel**: the parallel executor on lightweight threads; the executor chosen at run time;
   failed tasks as error values; the laws across executors.
5. **spill**: memory budget for the shuffle; spilling sorted runs to disk and merging them.
6. **bench**: the data generator, the workloads in plain avin and in thresh, `RESULTS.md`.
7. **optimizer**: plan rewrites by deep pattern matching (map fusion, filter pushdown, shuffle
   elision), with tests that the rewritten plan gives the same result.
8. Then whatever the benchmark shows is slow.

## The plan and its executors

`Dataset[T]` (`dev/avinlang/thresh/dataset.avin`) is a `data` type whose variants are the steps:
the narrow `Source(partitions, open)`, `Mapped`, `Filtered`, `FlatMapped`, `PartitionsMapped`,
`ValuesMapped`, `Union`, and the shuffles `ReducedByKey`, `AggregatedByKey`, `GroupedByKey`,
`Cogrouped`, `SortedByKey`, `Distinct`. A step
that changes the record type (`Mapped[A](input: Dataset[A], f: (A) -> T)`) holds its input's type
as a hidden variant parameter, so a plan of any length is one well-typed value and a `match` arm
over it never needs a cast.

- **A partition is a stream.** A `Stage[T]` (`stage.avin`) is a partition count and an `open(i)`
  answering an `Iterator[T]`, built from the source's own `open(i)` through each step and reading the
  source only as far as it is read. Nothing
  holds a partition in memory unless a step or an action asks for it (`collect`, `take`). A file
  source is a `Source` whose `open(i)` reads byte range `i`; nothing else changes.
- **Meaning and scheduling are apart.** `finalStage(dataset)` defines what every partition holds, one
  clause for each step. An `Executor` only decides when and where each task runs: its one abstract
  method, `runTasks(count, task)`, runs `task(0)` to `task(count - 1)` and answers the results in that
  order. `runNumbered(dataset, task)` and `runPartitions(dataset, task)`, written on it, apply `task`
  to every partition's stream, with or without its number (`saveAsTextFile` names its files by it).
  `Sequential` runs tasks one after another and is the reference; `Parallel` runs them on threads.
  Every action is a per-partition task plus a combination of the results in partition order, the same
  under both.
- **The executor is a contextual parameter** of every action, defaulting to `Sequential`: a program
  picks another with `given executor: Executor = …`, or passes one by name for one action.

### The shuffle (decided 2026-12-21)

The steps are in `keyed.avin`, the partitioners in `partitioner.avin`, the shuffle in `shuffle.avin`.

- **A plan is cut into stages while an action starts.** `finalStage` walks the plan; at a shuffle it
  runs the input's stage as map tasks (`runTasks`, the task's index being the partition number) and
  answers a new stage whose `open(j)` reads output partition `j`. So each shuffle runs once per
  action, however many partitions read it, and the actions see only the last stage. The output is a
  value handed from one stage to the next: nothing is written into the plan, nothing is filled in on
  first use, and tasks share only what an earlier stage finished.
- **A step a plan holds twice runs twice.** `counts.join(counts)` runs the shuffle of `counts` once
  for each side. Running it once is what `cache` is for.
- **Tasks write blocks, one for each output partition, behind `ShuffleOutput`**, whose one abstract
  method is `blocks(j)`: output partition `j`'s blocks as streams, in the order of the map tasks.
  A block is encoded records, held in memory or spilled to disk (see Spilling below); no step knows
  which.
- **Values keep their order.** Blocks are read in map order, so a key's values are combined and
  gathered in the order the records had, and `f` has to be associative only, not commutative. Keys
  come out in the order they are first met. That makes a result the same for every executor, not only
  the same as a multiset.
- **Combining before the shuffle.** `reduceByKey` and `aggregateByKey` total each key inside its map
  task, and `distinct` drops its repeats there, so one record per key and map partition crosses.
  `groupByKey` sends every value. `aggregateByKey` takes its `zero` by name, evaluated for each key of
  each map partition. A total crosses from one thread to another, so it is an immutable value.
- **The hash partitioner spreads the hash first.** An integer hashes to itself, so keys that are all
  multiples of the partition count would share one partition; the hash is multiplied by an odd constant
  and the product's high half, which is never negative, is taken modulo the count.
- **`sortByKey` samples when the action runs, from its own map output.** The map tasks sort their
  partitions into runs; keys taken from each sorted run at an even step, each weighing as many
  records as the step, give the bounds; a second stage divides each task's runs, merged, by range;
  each output partition merges its blocks. The input is read once, making the plan runs nothing, and
  the partitions come out nearly even. A sort is therefore three stages of tasks. A task whose
  partition fits its budget has one run, held in memory; a larger one spills sorted runs (see
  Spilling below).
- **The sort is stable**, and equal keys share a partition: a range partitioner's bound is the
  greatest key of its partition. Where there are fewer distinct keys than partitions, the last
  partitions are empty; the count is still the one asked for.
- **Joins are `cogroup` and a narrow step**, so there is one two-sided shuffle for the optimizer to
  know. A key's values are held in memory on both sides, and its pairs are made as they are read.
- **The partition count is an ordinary parameter with a default**: the input's count, or for two inputs
  the larger. The steps hold the count, not a partitioner: every one but the sort divides by hash, so
  the count is all that two steps must share to need no shuffle between them. `mapValues` is a step of
  its own because it keeps every record's partition, which `map` may not.

### Running in parallel (decided 2026-12-21)

`Parallel`, `Sequential` and `chosenExecutor` are in `executor.avin`.

- **`Parallel(workers)` starts up to `workers` lightweight threads for each stage**, no more than the
  stage has tasks, and each takes the next task not yet started from a shared counter. So uneven
  partitions balance themselves, and at most `workers` partitions are being read at once: a plan of
  3,000 partitions does not hold 3,000 in memory. The default is a worker for each processor. The
  runtime runs no more threads at once than `AVIN_WORKERS` allows, whatever number is given here.
- **What a plan holds is sendable.** Every function in a step is a `@sendable` function and every
  record type is `Sendable`, so the compiler refuses a step that two threads could disturb, where the
  step is written and naming the capture. The check does not know which executor will run the plan, so
  it holds under `Sequential` too. For a program it means:
  - a step may not capture a `var`, a `Buffer`, an `Array`, a mutable map or an object with a `var`
    field, nor reach a module-level one through a function it calls. An immutable copy (`toVector`)
    may be captured; a count shared by the steps is an `Atomic`, a shared collection a `Mutex`.
  - a function taken as a parameter and passed on to a step is marked `@sendable` itself, and a
    generic function over datasets bounds its record type, `[T: Sendable]`.
  - records, keys, and the totals of `aggregateByKey` are immutable values. A `Buffer` that never
    leaves its task, as inside `mapPartitions`, is allowed.
- **A map task hands on its blocks as `Vector`s.** It fills a `Buffer` for each output partition and
  copies each once when the task ends, since a `Buffer` may not leave the thread that fills it.
- **The program chooses when it starts.** `chosenExecutor()` reads `THRESH_WORKERS`: `sequential`, or
  a number of workers from 1 up; anything else, the empty string included, is an `Err` quoting the
  value. **Unset is parallel**: a program that asks for the choice wants the machine's processors, the
  answer is the same either way, and the reference run is the one worth asking for by name. An action
  given no executor at all still runs under `Sequential`.
- **A failed task stops the program.** A trap in a thread ends the program and `join` never answers,
  so an executor on threads cannot make a task's trap a value naming its stage and partition. An
  action that answers a `Result` waits for avin to let the joining thread observe the trap. It is then
  to start no task after a failure, wait for the running ones, and report the first failure in task
  order among those that ran.
- **No retries.** On one machine a task that failed fails again: it reads the same input and runs the
  same code. A retry belongs to stage 5, where a lost worker is a reason to run a task elsewhere.

### Spilling (decided 2026-12-21)

The record format is in `spillable.avin`, the budget and the spill files in `spill.avin`, the map
tasks that spill in `shuffle.avin`.

- **A record crosses a shuffle as bytes.** A map task encodes each record into its output partition's
  block as it routes it, so a block held in memory is the same bytes a spill file holds and one
  reader decodes both. The budget then counts what is really held, and encoded records are far
  smaller than the values they stand for: a word count's `(string, int)` is a few bytes, against a
  tuple and a string object on the heap.
- **The format is thresh's own: the trait `Spillable`**, with `writeTo(RecordWriter)` and a static
  `readFrom(RecordReader)`, instances for the scalars, `string`, `unit`, `Option`, `Vector`, `Reverse`
  and tuples of up to four items, and a derive template over avin's shapes, so a program's record type
  is spillable by `derives Spillable`. Integers are zigzag variable-length numbers, a string its byte
  length and its UTF-8, a `real` its eight IEEE bytes (a NaN keeps its payload), a value of a type of
  several variants its variant's number and then its fields. Bytes written and read by one run of one
  program need no field names, no version and no validation. Not `avin.cbor` or `avin.msgpack`: they
  write every record as a map of its fields by name and check input from outside (limits, error
  paths), which costs on every record, and they have no instances for tuples, which most of thresh's
  records are. Not SIFT: a text format for data at rest. The cost is a bound: every step that
  shuffles asks `Spillable` of what crosses (`K` and `V` of `reduceByKey`, `K` and the total of
  `aggregateByKey`, the record of `distinct`), where it asked `Sendable` before; `Spillable` extends
  `Sendable`.
- **A stream of records is ended by its count, not its bytes**, since `unit` and a data type with no
  fields are no bytes at all. A segment of a spill file and a held block each know how many records
  they hold.
- **The budget is for each shuffle, shared by its map tasks.** A task counts what it holds against the
  shuffle's shared count in steps of 64 KiB, so tasks do not contend on every record. When one more
  record would take the shuffle past its budget, and the task holds at least the least spill (an
  eighth of the budget, at most 8 MiB, so a task finding the budget spent by others does not spill a
  record at a time), the task appends each of its blocks to its spill file as a segment and empties
  them. A task that finishes keeps what it still holds in memory if the budget has room, and spills it
  if not. One shuffle's output thus holds about the budget, plus 64 KiB for each running task. A
  block's records are its segments in the order they were written, then what is held, so they keep
  the order they came in, and spilling changes no answer, not even its order.
- **The default budget is 512 MiB a shuffle**, a fixed number rather than a share of the machine's
  memory: a run then spills at the same point on every machine, so its behaviour can be reproduced and
  its measurements compared. Encoded records are compact (512 MiB holds tens of millions of word-count
  records), and a plan rarely has more than two or three shuffles holding output at once (a join's two
  sides), so the default stays well inside the 8 GB and more that thresh's machines have. A program
  sets it on any executor (`withMemory(bytes)`, or `withMemory(MemoryBudget(bytes, spillRoot))` for
  another directory), and `chosenExecutor` reads `THRESH_MEMORY`: a number of bytes, or one followed
  by `K`, `M` or `G`. A budget of 0 writes every record to disk, which the laws are checked under.
- **One spill file for each map task, in a directory for each action.** The directory,
  `thresh-<pid>-<n>` under the budget's `spillRoot` (the platform's temporary directory unless
  given), is made the first time a shuffle spills, so an action that never spills makes none.
  `Executor.runNumbered` removes it after the action's last task has finished, not when a stream
  reaches its end, because a stream stopped early (`take`) never says that it ended. A trap stops the
  program and leaves the directory behind (the thread-trap gap above).
- **A reader opens the file for each 64 KiB chunk and closes it again**, so a stream stopped early
  holds no descriptor, any thread may read any file, and the last stage of a sort, which merges a block
  of every map task at once, needs no descriptor per block. A failed read or write of a spill file
  traps, naming the file: a stream of records has no place for an error value.
- **The sort spills sorted runs.** Its map task gathers records as values, since it compares keys,
  counting each by its encoded bytes, so the memory a sort holds is larger than its budget by what a
  value costs over its bytes. When the budget is reached it sorts what it holds (stably) and appends it
  to its spill file as a run. Sixteen runs of one level are merged into one run of the next level,
  appended to the same file: a record is written again once for each level, and reading a task's runs
  back holds a chunk of fewer than sixteen runs for each level. The task's records are the merge of its
  runs, equal keys in the order of the runs, so the sort stays stable. Keys are sampled from each run
  as it is written, about `100 × max(partitions, tasks) / tasks` from each, each weighted by its step;
  a task with one run gives exactly the sample an in-memory sort did. The bounds are an estimate, and
  a budget that divides the runs differently may move them; where every key is sampled (a small input)
  they are the same for every budget.

### Files (decided 2026-12-21)

`textFile`, `textFiles` and `saveAsTextFile` are in `files.avin`, `csvFile` in `csv.avin`.

- **A file is split into byte ranges, and a line belongs to the range its first byte is in.** A range
  that does not start the file starts reading one byte early and passes one line, so it begins at the
  first line that starts inside it; it reads its last line past its end. No line is split, so no
  character is. One partition covers 32 MiB unless the program names a count.
- **A split is read 256 KiB at a time, and the file is open only while a block is read.** A stream
  left half read (`take`) holds no file open; with the file open for the life of the stream, `take(1)`
  over 3,000 partitions ran out of descriptors where the process may open 64. Memory is one block and
  its lines for each partition being read, whatever the file's size.
- **Where errors surface.** What the program can act on is the `Err` of the call that makes the
  dataset, which opens every file once to learn its size: a missing file, a directory, a file that may
  not be read, a glob that finds nothing, a CSV header that is not CSV (`IoError | CsvError`).
  `saveAsTextFile` is an action, so its write errors are its own `Err`. A file that stops being readable
  between the two is a trap naming the file: every step's stream would otherwise have to carry a
  `Result`.
- **A malformed CSV row is a record**, `Err(BadRow)` in its place, so the program drops, counts or
  refuses bad rows with the ordinary steps. It names the row's byte offset, not its line number, which a
  partition cannot know without reading everything before it.
- **A CSV row is one line.** A byte range cannot tell whether it starts inside a quoted field, so a
  quoted field may not hold a line end. The first and last lines of such a row are `BadRow`s; a line
  wholly inside the field can read as a row of its own.
- **Bytes that are not UTF-8 become U+FFFD**, as in the standard library's own line reader.
- **`saveAsTextFile` makes its directory** and refuses one that exists, so two runs never mix. A failure
  leaves the files already written.
- **SIFT waits for the sift package.** In full SIFT a positional row depends on the directives and
  records before it, so a byte range cannot be read alone. SIFT Lines (sift's `stateless.md`) is made
  for it, but its reader, `SiftReader(stateless = true)`, is not implemented; the full reader accepts
  what the profile refuses, and then a record's meaning would depend on where the splits fall.

### `Dataset[T]` is invariant (decided 2026-12-21)

A `Dataset[Dog]` is not a `Dataset[Animal]`; `dogs.map[Animal](d -> d)` widens one, at the cost of
one step the optimizer can fuse away. Covariance was weighed and refused:

- A refined variant fixes only invariant parameters. The shuffle's steps fix the record type
  (`ReducedByKey[K, V](input: Dataset[(K, V)], f: (V, V) -> V) -> Dataset[(K, V)]`, and a sort's
  `K: Ord` gained in the arm), so a covariant `Dataset` would lose exactly the typing the plan's
  later steps need.
- `Filtered(input: Dataset[T], keep: (T) -> bool)` takes `T` in, which `+T` forbids; the variant
  form that would allow it, `Filtered[A: T](…)`, bounding a variant parameter by the type's own
  parameter, is refused by avin (reported to the avin session).
- Records in a dataset are mostly tuples and small value types, where variance does not apply at
  all, so the widening `map` is rare.

## Laws every executor keeps

Stated as contracts and tested as properties across executors:

- The result of a plan does not depend on the executor, the number of partitions or the scheduling
  order. Where order is not part of the operation, results are compared as multisets.
- A shuffle loses and duplicates no record: the multiset of records after it equals the multiset
  before.
- Every record with a given key lands in exactly one partition, the one the partitioner names.
- `reduceByKey(f)` equals `groupByKey().mapValues(_.reduce(f))` for an associative `f`.
- `reduce(f)` for an associative `f`, and `fold(zero, f)` for a `zero` that is an identity of `f`,
  do not depend on the number of partitions; `foreach` visits each record once, in order within a
  partition, with the order of partitions the executor's.

The laws are checked by `tests/laws.avin` on generated inputs at every partition count from 1 to
12, under `Sequential`, under a test executor that runs the partitions backwards, and under `Parallel`
with 1, 2 and 16 workers, each with the default memory budget and with a budget of 0, which spills
every record a shuffle sends. The shuffle's laws take a second partition count for its output.

## Open questions

- The row API: tuples and user records only, or also a schema'd row (SIFT schemas)?
