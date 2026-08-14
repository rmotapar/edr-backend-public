# What limits ingest throughput

Measured 2026-08-06 on the 10 M-event run, extended 2026-08-07. The first run drained at
**~22,400 events/s**
against a generator pushing 1.42 M/s. Finding and removing the cause took it to
**≥312,578 events/s** — a ~14x change from deleting one operator. The sections below are
in the order the investigation happened; the outcome is in
[Measured: dedup off](#measured-dedup-off-2026-08-06-same-10-m-corpus-same-seed).

## The evidence (first run, dedup ON)

`max_over_time` across the drain window, per operator (ms per second — 1000 = saturated):

| Task | Busy | Backpressured |
|---|---|---|
| `dedup → events: range_shuffle_events` | **1000** | 34 |
| `Source: kafka → normalize → dlq: Writer` | 1000 | **982** |
| `events: Flat Map → events: Writer` | 71 | 0 |
| `events: Committer` | 31 | 0 |
| `dlq: Committer` | 30 | 0 |

Read it in the order the dashboard's panel description prescribes: **the first task to
saturate without being backpressured is the bottleneck.**

- The **dedup/shuffle stage is 100 % busy and only 3 % backpressured** — it is working
  flat out, not waiting on anything downstream. That is the bottleneck.
- The **source is 98 % backpressured** — blocked on dedup. A symptom, not the cause.
- The **Iceberg sink is idle**: 71 ms/s in the writer, ~30 ms/s in the committers. Under
  7 % busy. Object storage, Parquet encoding and the catalog are *not* the constraint,
  which is the opposite of where most people look first.

CPU confirms it: one TaskManager pegged at 1.00 while the other three sat at 0.40–0.61.
Only 8 vCPU are allocated to Flink in total (4 TaskManagers × 2), on nodes shared with
Trino's 20 GiB and Airflow.

## Why that stage is expensive

Dedup keys by `event_unique_id`. Those are uniformly random UUIDs, so **every single event
is serialized and shipped across the network** to whichever subtask owns its key group,
then does a state read and write. The operator's own javadoc already called this out as
"the real price of this operator" — this run put a number on it.

Nothing else in the pipeline moves data between machines. Parse, validate and write are
all partition-local.

## What the design already says about this

The architecture document states a preference we did **not** implement:

> if the stream is keyed by `hash(sensor_id)`, each partition carries a whole sensor, so
> deduplication becomes partition-local and the normalizer needs no network redistribution
> at all — a shuffle-free ingest path

The generator *does* key Kafka messages by `sensor_id`. The ingest job then throws that
partitioning away by keying on `event_unique_id`. So the measured 22k/s is the cost of
ignoring the design's own stated preference — which makes this a genuinely useful number
a finding rather than an embarrassment.

**Caveat worth stating honestly:** simply switching `keyBy(event_unique_id)` to
`keyBy(sensor_id)` moves the same bytes and buys little on its own. Duplicates share a
`sensor_id`, so correctness is preserved, but Flink still shuffles because it cannot know
the input is already partitioned correctly. The shuffle only disappears with
`reinterpretAsKeyedStream`, and that is only *correct* when Kafka's partitioning and
Flink's key groups line up exactly — which requires deliberate alignment, not just
matching counts.

## The levers, cheapest first

1. **Raise parallelism from 8 to 12–16.** There are 16 task slots (4 TMs × 4) and 12 Kafka
   partitions, so 8 leaves capacity unused. Pure config, no rebuild — edit
   `spec.job.parallelism` in `components/flink/ingest-job.yaml`.
2. **Give Flink more CPU.** 8 vCPU total, one node already saturated. Trino is the obvious
   donor: it holds 20 GiB of limits and is idle during an ingest run.
3. **Make ingest dedup optional, and default it off.** DONE — `--dedup`, default false.
   Measured ~14x, see the table above. Architecturally free: *correctness never depended
   on it*. The events table's contract is
   at-least-once and the detection query deduplicates exactly, over a bounded immutable
   snapshot. Dropping the operator removes the only network shuffle in the ingest path
   entirely. Cost: duplicates from upstream replays land in the table (harmless to reports,
   visible as `landed > ingress` in the conservation audit).
4. **A true shuffle-free path** — `reinterpretAsKeyedStream` over the sensor-keyed source —
   is the design's stated ideal and the most work. Worth describing; worth
   building only if the measured number needs to move.

## Measured: dedup off (2026-08-06, same 10 M corpus, same seed)

The operator was made optional (`--dedup`, default off) and the run repeated with
everything else identical.

| | dedup ON | dedup OFF |
|---|---|---|
| 10 M events landed in | 447 s | **≤ 32 s** |
| Sustained ingest | 22,377 events/s | **≥ 312,578 events/s** |
| Peak committed rate (Prometheus) | — | **286,945 records/s** |
| Bottleneck | dedup 1000/1000 busy | nothing saturated (source 473, writer 413) |
| Data files written | 1,024 @ 0.4 MB avg | **128 @ 2.77 MB avg** |
| Bytes/event | 38.4 | 37.2 |
| Landed / distinct / DLQ | 10,002,525 / same / 0 | 10,002,525 / same / 0 |
| Planted vs detected | 180 / 180, 0 spurious | **180 / 180, 0 spurious** |

**Roughly a 14x throughput improvement with correctness untouched** — the detection runs
scanned the same 6.86 M and 8.97 M events and reproduced the same 180 detections exactly.

The second-order effect is the one worth noticing: **eight times fewer files, seven times
larger**. Ingest dedup was not merely costing throughput, it was multiplying the
small-file problem, because stretching 10 M events across ~8 checkpoints instead of ~1
produces ~8x the commits and therefore ~8x the files for the hourly compaction to clean
up. One shuffle was taxing throughput and storage layout at the same time.

## Measured: parallelism 16 at 100 M (2026-08-06)

Parallelism 8 → 16 and a 10× corpus. Slot arithmetic bit first: **the job needs 2× its
parallelism in slots** (`numberOfRequiredSlots=32` for parallelism 16). At 4 slots/TM that
is 8 TaskManagers × 4 GB and two pods stay Pending; at **8 slots/TM it is the same 4 TMs /
16 GB** that already ran at parallelism 8, so the extra parallelism cost no resources at all.

> **Correction (2026-08-07).** This section originally blamed the 2× on the Iceberg sink's
> committer running in its own slot-sharing group. That was wrong. It is the **write
> distribution mode** — see the next section, which removes it and gets the slots back.
> The committer does sit in the default group and costs nothing extra; it shows parallelism
> 16 in the UI, but the pre-commit aggregator's trailing `.global()` pins every committable
> to subtask 0, so 15 of its 16 subtasks are idle by construction.

| | p=8, 10 M | p=16, 100 M |
|---|---|---|
| Generator → Kafka | 1.42 M/s | 1.68 M/s (36 GB in 59.5 s) |
| Peak committed | 286,945/s | **762,847/s** |
| End-to-end (produce → last row landed) | — | 100,021,700 in 393 s = **254,508/s** |
| Landed / DLQ | 10,002,525 / 0 | **100,021,700 / 0** |
| Bytes/event | 37.2 | **35.1** (3.27 GB total) |
| Files | 128 @ 2.77 MB | 1,792 @ 1.87 MB |
| Planted vs detected | 180 / 180, 0 spurious | **600 / 600, 0 spurious** |

**The bottleneck moved.** With dedup gone and real sustained load, the saturating stage is
now the **Iceberg writer** (`events: Flat Map → events: Writer`, 796 busy / 0
backpressured). The source sits at 870 busy but **821 backpressured** — blocked behind the
writer, a symptom again. So the ordering of costs in this pipeline is: dedup shuffle ≫
Parquet-encode-and-upload ≫ everything else. Peak committed throughput nearly tripled
(287 k → 763 k/s) on the same hardware.

Bytes/event keeps improving with scale — 39.9 → 38.4 → 37.2 → **35.1** — as larger files
give the dictionary and run-length encodings more to work with.

Note what did *not* disappear: the Iceberg sink's own `range_shuffle_events` stage is
still in the topology. With dedup gone, no operator saturates at all on this corpus — the
backlog drains before anything reaches steady state — so the next bottleneck is not yet
measurable and would need a larger run to find.

## Measured: the range shuffle removed (2026-08-07, same 100 M corpus)

That `range_shuffle_events` stage was the second shuffle, and it was there by accident.
`ALTER TABLE ... WRITE ORDERED BY` sets a sort order **and silently commits
`write.distribution-mode=range` alongside it**; nobody asked for the distribution mode. With
it set, Iceberg's `addPreWriteTopology` takes the range-shuffle path and puts the flatMap
that chains with the writer into a slot-sharing group of its own — which is where the 2×
slot demand came from, not the committer.

`WRITE LOCALLY ORDERED BY` keeps the sort order without the distribution mode. Slot demand
went **32 → 16** and `shuffle-partition-custom-group` left the graph.

**The first measurement of this was misleading, and the reason is worth keeping.** Halving
slot demand let the operator satisfy parallelism 16 with **2 TaskManagers instead of 4**, so
the burst ran on half the machines: wall clock got *worse* (555 s vs 393 s) while
per-TaskManager throughput rose 42 % (63,626 → 90,109/s sustained). A change that makes a
job cheaper can look like a regression if the scheduler quietly spends the savings.

Putting the four TaskManagers back — parallelism 12 at 3 slots/TM — gives the comparison:

| | p=16, range shuffle | p=12, no range shuffle |
|---|---|---|
| Workers | 4 TM × 2 CPU × 4 GB | **the same** |
| Checkpoint interval | 60 s | 60 s |
| **Peak committed** | 762,847/s | **920,321/s** (+21 %) |
| **End-to-end** (produce → last row landed) | 393 s | **218 s** (1.8×) |
| Landed / lost | 100,021,700 / 0 | **100,020,525 / 0** |
| Bytes/event | 35.1 | 34.9 |
| Files | 1,792 @ 1.87 MB | 468 @ 7.1 MiB |

Per-commit: 920,321/s, then 669,141/s, then a 65,260/s tail as the backlog drained.

**+21 % peak and 1.8× end-to-end on identical hardware while using 25 % fewer slots.**
Removing the shuffle more than paid for dropping parallelism from 16 to 12. One caveat
stated plainly: parallelism moved as well, so this is not a pure single-variable measurement
of the distribution mode — it is the stronger result either way, since less parallelism and
less slot demand produced more throughput.

What it costs is **file count, not compression**. Bytes/event is unchanged (34.9 vs 35.1),
because range distribution was buying clustering, not encoding efficiency. Without it every
writer writes into every partition, so files are smaller and more numerous — which the
compaction DAG already absorbs, and did: the burst was rewritten into 19 files
(`operation: replace`, `added-records == deleted-records`) before it could be examined.

## The honest framing

Neither number is "the system's throughput" on its own. The pair is the point: *the ingest
path was built with a per-event dedup shuffle; we instrumented it, found that one operator
saturated while the sink sat under 7 % busy, established that correctness never depended on
it, made it optional, and measured 14x — plus 8x fewer files as a side effect.*

A measured bottleneck with a known remedy beats a bigger number with no explanation. It
also demonstrates the property the design claims for the whole system: that ingest dedup is
an optimisation and the lakehouse is where correctness is actually enforced. That claim is
now load-bearing rather than decorative — the pipeline runs with it switched off and
produces byte-identical detections.
