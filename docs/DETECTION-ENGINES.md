# Detection on Spark and on Flink

**Written 2026-08-07; updated 2026-08-11.** Two implementations of the same daily detection
run, writing the same rows to the same tables: `detect-spark` and `detect-flink`. This is what
each engine forced, and what that costs.

## Measured, 2026-08-07

One corpus, one ruleset, one `report_date` (2026-08-06 — a 72 h window over ~100 M ingested
events), both engines at a matched footprint: **6 concurrent tasks, 6 CPU, 17 GB.**

| | `detect-spark` | `detect-flink` |
|---|---|---|
| `events_scanned` | 91,062,263 | **91,062,263** |
| Candidates derived | 120 written on a clean table | 571, **0 written** |
| Wall clock | **51 / 58 / 91 / 96 s** | **195 s** |
| Footprint | 3 × (2 CPU, 5 GB) + 2 GB driver | 1 × (6 CPU, 15 GB) + 2 GB JobManager |

**Flink is roughly 2–4× slower here**, on the same data, through the same rules, at the same
CPU and memory. The spread in Spark's own numbers (51–96 s) is wider than it looks, so treat
this as "the same order, Flink slower", not as a precise ratio.

Two things make the comparison trustworthy rather than merely favourable to one side.
`events_scanned` is **identical, not approximate** — 91,062,263 both times, derived
independently through two query paths, which is partition and column pruning agreeing exactly.
And Flink writing **0** detections is the anti-join confirming from the other side that it
re-derived findings Spark had already reported: `detection_id` is a hash of the finding, so
equivalence is a set comparison, not a judgement.

The footprint is matched on totals but not on shape: Spark spread its work over three 5 GB
executors, Flink over one 15 GB TaskManager. That is not tuning preference — see
[The scheduler fought back](#the-scheduler-fought-back) — and it means all of Flink's sort spill
landed on one pod where Spark's was spread over three.

---

## The logic is not ported, it is shared

The two jobs do not contain two copies of the detection logic. They call the same objects:

| Module | Holds | Used by |
|---|---|---|
| `rules-engine` | the DSL parser and `FusedDetector` | both |
| `detect-core` | `Ruleset`, `ScanProjection`, `ScanWindow`, `SensorWindows`, `EventDedup` | both |
| `detect-spark` | `RowEventView`, `DetectionPass`, `Schemas`, `ScanCounter` | Spark only |
| `detect-flink` | `RowDataEventView`, `DetectionPass`, `DetectionRows`, `AntiJoin`, … | Flink only |

So "the same rules ran" is true by construction rather than by review. What differs is only
the adapter to the engine's row type and the shape of the dataflow.

That is also what makes the comparison trustworthy. `detection_id` is derived from
`(rule_id, sensor_id, anchor_event_id)`, never generated, so the same corpus and the same
ruleset must produce the same set of detections whichever engine derives them — and running
the Flink job against a table the Spark job already wrote must append exactly **zero** rows.

---

## Operator for operator

| Step | Spark | Flink 2.1 |
|---|---|---|
| Pin the snapshot | `.option("versionAsOf", id)` | `IcebergSource.useSnapshotId(id)` |
| Column pruning | `.select(columns)` | `.project(schema.select(columns))` |
| Partition pruning | two `.where(...)` clauses | `.filters(List<Expression>)` |
| The one shuffle | `.repartition(col("sensor_id"))` | `.partitionCustom(murmur, sensorId)` |
| Local sort | `.sortWithinPartitions(3 cols)` | `.fullWindowPartition().sortPartition(key, ASC)` |
| The pass | `.mapPartitions(fn)` | direct streaming `MapPartitionOperator` chained behind sort |
| Anti-join | `.join(reported, ..., "left_anti")` | union → `keyBy` → group filter, by hand |
| Write | `.writeTo(table).append()` | `IcebergSink.forRowData(...).append()` |
| Audit row | same session, `try/finally` | Iceberg Java API, direct commit |

Both do **one shuffle for the pass and one for the anti-join**. The physical work is the same;
that is deliberate, and it is what makes a wall-clock comparison mean anything.

---

## Where Flink forced a different shape

### 1. There is no relational algebra to borrow

`left_anti` is one method call in Spark. In the DataStream API it is a union, a `keyBy` and a
group filter — about sixty lines with its own tests. It costs the same shuffle either way, so
the difference is authorship, not work. This is the single largest source of extra code in
`detect-flink`, and it is the honest answer to "what does dropping Spark cost you?"

The Table API would have taken it back to a `NOT EXISTS`, at the price of two APIs in one job,
catalog configuration moving into SQL DDL, and snapshot pinning degrading from an explicit
`useSnapshotId` to a query hint.

### 2. `mapPartition` has two implementations and only one of them streams

This is the trap worth knowing, because the wrong choice looks like a simplification:

- **Non-keyed** `mapPartition` → `MapPartitionOperator`, whose `MapPartitionIterator` is a
  bounded queue with a separate UDF thread. It streams, with backpressure — Spark's
  `mapPartitions(Iterator)` semantics exactly.
- **Keyed** `mapPartition` → a window function that **materialises each key's records** before
  calling the function.

So `detect-flink` shuffles with `partitionCustom` rather than `keyBy`, specifically to stay on
the non-keyed path. "Simplifying" it to `keyBy` would silently trade a streaming pass for a
buffering one. The reasoning is in `ScanOrder`'s class comment so the next reader doesn't undo
it.

The anti-join deliberately *does* use the keyed variant, where a group holds at most two rows.

### 2b. The streaming implementation still disabled chaining

The first implementation reached the correct non-keyed operator through the public
`fullWindowPartition().mapPartition()` wrapper. Flink 2.1's wrapper then calls
`disableChaining()` unconditionally: the map-partition UDF consumes a bounded handover queue
on its own thread, so Flink conservatively refuses every upstream and downstream chain.

That policy cost a whole-corpus intermediate here. A fresh 2026-08-11 baseline over
27,714,718 rows showed the Iceberg source writing 8.64 GB into the partition/sort stage, then
the sort writing another **8.42 GB** into a separate detection vertex. The scan took 20.1 s,
the sort 35.8 s, detection 8.6 s, and the Flink job graph 73.0 s.

`DetectionGraph` now constructs the same `MapPartitionOperator` directly through
`DataStream.transform`, allowing it to be the tail of the sort chain. Its output immediately
crosses the keyed anti-join shuffle, so the UDF thread cannot invoke a downstream chained
operator — the risk behind Flink's conservative wrapper does not cross that boundary. The
same-date rerun produced one physical `sort-sensor-time-uid -> fused-detection` vertex:

| | Before | Chained | Change |
|---|---:|---:|---:|
| Rows scanned | 27,714,718 | 27,714,718 | identical |
| Candidates / already reported / written | 115 / 115 / 0 | 115 / 115 / 0 | identical |
| Sort-to-detection intermediate | 8.42 GB | none (69 KB candidates out) | -8.42 GB |
| Sort + detection | 35.8 s + 8.6 s | 33.7 s combined | -24.1% |
| Job graph wall clock | 73.0 s | 60.8 s | **-16.7%** |
| Audit wall clock | 76.8 s | 64.5 s | **-16.0%** |

Both runs used parallelism 6 and one 12 GiB TaskManager. The checked-in comparison footprint
is 15 GiB, but it could not schedule beside the live ingest and planting load; holding the
12 GiB override constant makes this an A/B of the graph change, not a new Spark comparison.

The trade is explicit: `MapPartitionOperator` is `@Internal`. The job already depended on its
queue semantics for bounded memory; it now imports that dependency instead of relying on it
indirectly. `DetectionGraphTest#chainsDetectionBehindTheLocalSort` generates the real Flink
`JobGraph` and fails if the vertices separate again, while the MiniCluster tests cover order,
deduplication, deterministic identities and recycled `RowData` retention.

### 3. The sort key must be flattened into ONE value

`sortPartition` takes a `KeySelector`, and `SortPartitionOperator.getSortFieldIndex()`
allocates `new int[1]` — it compares **exactly one key field**. Hand it a `Tuple3` and Flink
accepts the job, runs it, and orders by the tuple's first component only. Tried on
2026-08-07 to drop the padding below: sensors grouped correctly, their events came out in
arbitrary order, no exception and no warning. The MiniCluster test caught it because it
asserts detections rather than key ordering.

So `(sensor_id, event_timestamp, event_unique_id)` has to become a single comparable value —
here a string with the timestamp zero-padded to 19 characters so lexicographic order matches
numeric order, and a NUL separator that sorts below anything a sensor id can contain. That is
~80 characters per record, paid on every row and written to disk again for every row the sort
spills. Spark sorts on the three columns directly with a compact binary prefix.

**This is the clearest single cost of the DataStream API in this job**, and it is not
removable — only spreadable, by running wider.

### 3b. Batch mode will sort by key and timestamp — but only two keys

Flink's BATCH mode sorts keyed input for free: `VariableLengthByteKeyComparator` compares
serialized key bytes and then `StreamRecord.getTimestamp()`. That is
`(sensor_id, event_timestamp)` at no cost — but there is no slot for a third key, and dedup
rides `event_unique_id` being the third.

Taking the explicit `sortPartition` instead buys the third key back, keeps the non-keyed path,
and uses the same external, spilling sort (`PushSorter`) Spark uses. The cost is a composite
`String` key built per record, because `sortPartition` resolves its key type through
`TypeExtractor` — which also means the key selector must be a named class, not a lambda.

### 4. There is no session after the job ends, and no second job either

Spark writes `edr.rule_runs` from the same session in a `try/finally`. Flink has nothing live
once `execute()` returns *or* throws, and that row has to be written in both cases.

The first implementation was a second one-row batch job, and it **silently wrote nothing**.
Application mode runs `main` inside the JobManager and treats a second submission from the
same `main` as a recovery of the first: `Job … was recovered successfully` immediately
followed by `Application completed SUCCESSFULLY`. A completely successful run left no audit
trail and reported no error anywhere.

It is now written through the Iceberg Java API — one Parquet file, one append commit, no
cluster involved. That is simpler than the job it replaced *and* strictly more capable,
because it works on the failure path. `edr.rule_runs` currently holds four `failed` rows from
this session's broken runs alongside the successful one, which is the property working rather
than a claim about it.

Worth knowing if you write to Iceberg directly: `DataWriter.toDataFile()` rejects an unclosed
writer, and `PartitionKey` reads *internal* representations, so a `GenericRecord` has to go
through `InternalRecordWrapper` or the commit dies with
`Not an instance of java.lang.Integer: 2026-08-05`.

### 5. `RowData` is an interface, so type information is manual

Every operator returning `RowData` needs an explicit `.returns(InternalTypeInfo.of(rowType))`.
Without it Flink's extractor falls back to Kryo, which both serialises badly and disagrees
with what the sink expects. Spark's `Dataset<Row>` carries its schema and needs none of this.

### 6. Column order comes from the table, not from the request

Iceberg's `Schema.select` returns fields in the **table's** order. Spark's `.select(columns)`
returns them in the requested order, so `RowEventView` can index by the projection list.
`RowDataFields` must index by the projected `RowType` instead. Getting this wrong reads
plausible values out of the wrong columns rather than failing — it is pinned by a test.

---

## Where Flink is better

**Snapshot pinning is direct.** Spark reads `SELECT snapshot_id FROM <table>.refs WHERE
name = 'main'` because it reaches Iceberg through the SQL surface. Flink calls
`table.currentSnapshot()`. Fewer layers between intent and manifest.

**The counters may be trustworthy without a workaround.** Spark's accumulator double-counted
retried task attempts — 134,613,958 events reported against a ~67 M window, wrong *precisely
when the run misbehaved* — and had to be replaced by `ScanCounter`, which keys input metrics
by partition. Flink reports accumulators only from task attempts that finished, so the same
double count should not arise. **This is not yet verified.** It is an open item below, not a
claim.

---

## The object-retention hazard, and why it is not a problem

`FusedDetector.Partial` holds `Map<String, EventView> bindings`, so a live partial match keeps
event references alive for up to the DSL's 24h hop limit — and `RowDataEventView`, like its
Spark twin, is a view rather than a copy. Iceberg's Flink reader recycles `RowData`
containers. An aliased row would make a step-1 binding silently start reading a much later
event: false negatives, and worse, plausible false positives.

Spark was safe only because `Dataset.javaRDD()` hands out materialised copies.

`DetectionGraphTest#boundEventsSurviveAReusingReader` puts a deliberately recycling operator
exactly where Iceberg's reader sits and asserts the detection still names the right events.
It passes: the shuffle and the external sort between the reader and the pass deserialise a
fresh instance per record. The view can stay a view — but the test is what keeps that true,
because if it ever stops holding, the failure is silent.

---

## The scheduler fought back

Getting a Flink batch job to *complete* on this cluster took more work than writing it, and
the reasons are operational rather than about detection. Recorded because they are what a
"can we drop Spark?" decision actually turns on.

**A batch job's slot demand FALLS as it schedules.** Flink declares what the current stage
needs, so the number drops — measured 7 → 4 → 3 within ten seconds of the TaskManagers
registering. The slot pool frees the difference, and when the freed slots happen to be every
slot the job holds on one TaskManager, tasks still deploying there die with
`TaskExecutor has no more allocated slots for job`. Every multi-TaskManager run hit this, at
parallelism 6 and 16, repeatedly. Parallelism 4 survived — not because 4 is special, but
because it fitted on a **single** TaskManager, which cannot be emptied while it still holds
work. Raising `slot.idle.timeout` does not fix it: the property loads and the frees still
happen on schedule. Concentrating the slots onto one TaskManager does, structurally.

That is why the measured run above is shaped as one big TaskManager rather than three small
ones, and it is a real constraint on scaling this job out.

**Memory has three knobs and the obvious one is backwards.** The sort's buffers live in
managed memory, so raising `taskmanager.memory.managed.fraction` looks right — but managed
memory comes out of the same container as the task heap. At 0.6 on a 4 GB TaskManager the
heap came out at ~97 MB per slot and the sort died with `OutOfMemoryError`. Back at the 0.4
default the sort spills happily; it is the per-record objects feeding it that need heap.
Separately the *container* was OOMKilled (exit 137) with the JVM perfectly healthy, because
Iceberg's Parquet reader, the S3 client and Netty allocate outside Flink's memory model —
fixed with `taskmanager.memory.jvm-overhead.fraction: 0.2`, which is the same fix and the
same reason as Spark's explicit `spark.executor.memoryOverhead: 1g`.

**Spill is per TaskManager and larger than you would guess.** 32 GiB of scratch was not
enough for a 91 M-row window on one TaskManager; the kubelet evicted the pod mid-sort. The
~80-character sort key is a large part of that, and it is not removable (see §3).

**Config keys that fail loudly are the good case.** Flink 2 rejects the deprecated bare
`restart-strategy` outright when any `restart-strategy.*` key is present, which kills the
deployment at cluster creation with no JobManager pod and no job logs — the error exists only
in the CR's status.

---

## Running the comparison

Both jobs default `--report-date` to yesterday UTC and read the same rules from `/opt/rules`,
fetched there from the rule registry in object storage by an init container — on the Spark
driver and on the Flink JobManager, the two places `main()` runs. Neither image contains
rules: baking them pinned the ruleset to an image digest at the cost of making every new
rule an image build, which requirement F7 forbids. A run is reproducible from
(`ruleset_version`, table snapshot), the pairing `edr.rule_runs` records.

For a bake-off this matters in one practical way: **publish once, then run both engines.**
They resolve the same `pointers/enforce` and therefore compile the same ruleset, which is
what makes the comparison a measurement of the engines rather than of their inputs.

```
# same corpus, same date, both engines
./gradlew :detect-spark:jib :detect-flink:jib

# 1. Spark first, into an empty detections table
# 2. Flink second, same --report-date
#    -> detections_written MUST be 0
#    -> detections_deduped MUST equal Spark's detections_written
# 3. or truncate and reverse the order; the detection sets must be equal on
#    (rule_id, sensor_id, anchor_event_id)
```

Step 2's second assertion is the stronger half, and it is why `detections_deduped` is stored
rather than logged. `detections_written = 0` alone is also what a job that scanned nothing
would report; pairing it with the count the anti-join actually removed turns "wrote nothing"
into "re-derived the same N findings and recognised every one of them". Both engines derive
the number identically, as `candidates - detections_written`.

`edr.rule_runs` distinguishes them: the Flink job's `run_id` defaults to
`detect-flink-<date>` against Spark's `detect-<date>`.

---

## Open items

- **Parallelism beyond 6 does not run here.** Not capacity — the slot-release race above.
  Re-enabling `execution.batch.adaptive.auto-parallelism` is the first thing to try; it was
  disabled only to pin the width for this comparison, and pinning is what makes the declared
  requirement collapse mid-run.
- **Accumulators under task failure are still unverified.** The measured run had no retries.
  Force a task failure and confirm `events_scanned` is not double counted the way Spark's
  accumulator was, before quoting that number from a run that misbehaved.
- **Not wired into Airflow.** `edr_detection_daily` still runs the Spark job. The blocker is
  stated in `infra-setup/dags/flink-apps/README.md`: a same-named FlinkDeployment whose spec
  has not changed is a no-op, so a scheduled run would silently never happen after the first
  night.
- **One engine, not two, is still the prize.** Flink being 2–4× slower on this corpus is a
  price, not a verdict — the run is a nightly batch with hours of headroom, and removing Spark
  removes an operator, a set of catalog wiring, and a second image from the cluster. That
  trade is the decision this document exists to inform; it is not made here.
