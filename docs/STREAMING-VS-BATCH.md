*EDR backend prototype · measured results*

# Streaming vs Batch Detection

The same detection rules were run two ways: a batch job that runs once a night, and a streaming job that runs all the time. Same rules, same events, same detection logic underneath. This is what was measured, and why a real system likely needs both.

## The setup

The prototype simulates a fleet of endpoint sensors. **250,000 sensors** send about **500 million events per day** (~5,800 events per second) into Kafka. Every event is also stored durably in a data lake (Apache Iceberg tables on object storage). The lake currently holds about **2.8 billion events** — six days of data, with older days dropped by retention. Both detection paths have now run for days against this growing corpus, which is where the numbers below come from.

A detection rule looks for a **chain of events on one sensor**. For example: a process starts, then writes a file, then opens a network connection — all within a time window. Every rule is scoped to a single sensor, so sensors can be processed independently.

To check correctness, the event generator hides known attack chains in the data ("planted" attacks), plus near-misses — chains that differ from a real attack in exactly one way. Detection output is compared against that exact ground truth.

Scale note: this is a 0.5% scale model of the design target (50 million sensors, 100 billion events/day). Per-sensor behavior is identical to full scale, so per-sensor numbers extrapolate cleanly; totals need a ×200.

**Batch · Apache Spark**

## The batch job

Runs **once a night**. It reads the last 72 hours of events from the lake, keeps only the columns and event types the rules use, groups events by sensor, sorts them by time, and runs all rules in a single pass over each sensor's timeline. Before writing, it drops anything an earlier run already reported.

When first measured, the lake held a tenth of today's data and a run scanned ~91 million rows in about a minute. The corpus has since grown 15× — the numbers below are from the most recent nightly runs. Wall clock grew with the data, on the same hardware.

Each detection gets an ID computed from **(rule, sensor, first event of the chain)** — not a random ID. If the job runs twice, or two nightly windows overlap, the same finding produces the same ID and is stored only once. Re-runs are safe, and events that arrive late are simply picked up by the next run.

|  |  |
|----|----|
| Rows scanned per run | ~1.4 billion (72-hour window), latest nightly runs |
| Wall clock per run | 9–10 minutes |
| Resources while running | 7 CPU · 17 GB memory (1 driver + 3 workers) |
| Event → detection delay | up to 24 hours (the next nightly run) |
| Correctness | 600 / 600 planted attacks found · 0 false positives (against 210 planted near-misses) |

**Streaming · Apache Flink**

## The streaming job

Runs **continuously**. It reads each event from Kafka the moment it arrives and routes it to that sensor's **session** — a small in-memory object holding the rule state machines and any partly-matched chains for that sensor. The instant an event completes a chain, the job emits a detection.

Detections become queryable in the output table at the next **checkpoint** (Flink's periodic save point — every 60 seconds here, and the checkpoint itself takes under a second).

About that in-memory state: the prototype holds it on the JVM heap, deliberately — to measure what continuous detection costs before paying for the production version. The production design keeps the same state in Flink's managed store (**RocksDB**), where it survives restarts; the costs of that move are stated below. State is also bounded by expiry: a partly-matched chain that has not completed within the longest rule window can never complete, so **every partial expires after 24 hours** (48 hours in the conservative setting).

|  |  |
|----|----|
| Detection latency | p50 25 ms · p95 103 ms · max 386 ms, across the latest 800 detections |
| Queryable in the table | within 60 s (the next checkpoint) |
| Resources | 5 CPU · 10 GB memory, running 24×7 (memory was doubled mid-run — see the learnings) |
| Throughput | ~5,800 events/s steady · 270,000 events/s peak, measured while draining a backlog on the original half-sized worker |
| State held in memory | 410,000 sessions · 2.5 million partly-matched chains · 3.5 GB heap (~4 GB at the 24-hour expiry cap) |
| Correctness | latest injected burst: 200 / 200 found, exact per-rule split · 0 false positives |

The latency numbers were measured during ~20,000 events/s attack bursts — the job keeping up with live traffic, not sitting idle.

**It agrees with batch almost exactly — and the exception is the most useful number in this document.** Detection IDs are computed the same way on both paths, so the two result sets can be compared exactly, across every detection either side has ever written (~2,000 batch, ~1,300 streaming). Every streaming detection whose events the nightly batch has already covered was also found by batch: zero disagreement. In the other direction, exactly **two** detections exist only on the batch side — two attack chains that were in flight while the streaming job was restarting. Streaming dropped them; the nightly batch caught them. More on that restart in the learnings below.

Both paths run the same detection code — the batch pass is built on top of the same per-sensor session logic — so this is one implementation checked two ways, not two implementations that happen to agree today.

## Resources and running cost

|                 | Streaming      | Batch               |
|-----------------|----------------|---------------------|
| Footprint       | 5 CPU · 10 GB  | 7 CPU · 17 GB       |
| Duty cycle      | always on      | ~10 minutes per day |
| Compute per day | ~120 CPU-hours | ~1.2 CPU-hours      |

At this scale, batch compute is roughly **100× cheaper per day**. What the streaming spend buys is latency: milliseconds instead of up to a day. Worth noticing how each side's cost moved as the data grew: the batch run got *longer* (about a minute on the early small corpus, ~10 minutes now, same hardware), while the streaming job got *bigger* — its memory had to be doubled to hold the growing state (the story is in the learnings below).

The planned move to RocksDB changes the shape of the streaming cost, not its class: each worker adds a local SSD for its state, checkpoints grow from megabytes to roughly state-sized (shipped as small increments after the first), and every state access pays a serialization cost — affordable against the 47× throughput headroom measured above.

How each cost grows at full scale (×200 sensors):

- **Batch** scans a ×200 bigger window, so runs need a bigger cluster — but it stays a bounded, once-a-day cost.
- **Streaming** state grows ×200: with the 24-hour partial expiry holding state near ~4 GB at this scale, roughly **800 GB** at full scale (double that for the 48-hour setting) — about 8 GB per worker spread across a fleet of ~100, an ordinary size for RocksDB on local SSD. The size is manageable; *owning* that state is the real work (next section).

Honest caveat: prototype events are ~25× smaller than the design's 10 KB events. The 12 KB-per-sensor figure holds at full scale only if sessions store just the fields the rules reference, not whole raw events.

## Learnings from the streaming job

### State is the hard part, not throughput

Throughput has enormous headroom — the 270,000 events/s peak is about 47× the incoming event rate, measured on a worker half the current size. The real cost is memory state, and running for days made that concrete in a way a short test never did: the job holds every sensor's session and every partly-matched chain in memory, and **the first build never expired them**. Partial matches grew linearly at ~144,000 per hour and never leveled off. Sessions for sensors that went silent stayed in memory too — the session count reads 410,000 for a 250,000-sensor fleet, because the simulated fleet was swapped mid-run and the old sensors' sessions just stayed.

On the original 3 GB worker that was fatal on a ~6-hour clock: the heap filled, the JVM spent all its time on garbage collection, the worker stopped answering health checks, and Flink restarted the job — which reset the state and started the same clock again. **Four crash-restarts in 23 hours.** Memory was doubled to 8 GB to buy runway while the real fix landed.

The real fix is **expiry**. A partial that has not completed within the longest rule window can never complete, so every partial expires after 24 hours (48 hours in the conservative setting), and the same sweep drops sessions left empty by silent sensors. That caps state at roughly one day's worth of partials — about 4 GB at this scale, right where the heap sits now; the 48-hour setting roughly doubles it. State stops growing, and the crash clock stops with it. Compute is not what limits streaming detection; owning state over time is.

### A restart loses in-flight work — first measured, then it happened for real

First the controlled experiment: the worker was killed on purpose while it held **343,212 partly-matched chains**. Flink restarted from its last checkpoint and Kafka reading resumed with no gap — but the prototype keeps sessions on the plain Java heap, outside the checkpoint, so every partial match was lost. Sensor sessions rebuilt in ~9 minutes, because every sensor talks constantly. Partial matches do not rebuild — they only reappear as new chains start, which takes hours.

Then it happened for real. One of the crash-restarts described above hit while two attack chains were mid-flight. Streaming missed both. **The nightly batch caught both** — they are the only two detections in the whole run that exist on the batch side and not the streaming side. That is the backstop argument as a measured fact, not a design opinion.

This is exactly why the production design moves sessions off the heap and into Flink's managed state (**RocksDB**): checkpointed state survives a restart, so both of those chains would have been caught by streaming too. The costs of that move, stated plainly: checkpoints grow from today's ~37 MB to roughly the full state size — about 4 GB at this scale with the 24-hour partial expiry, shipped as small increments after the first — each worker needs a local SSD, the session objects need serializers, every state access pays a serialization cost (covered many times over by the 47× throughput headroom), and rule changes need state-compatibility work so a running job's sessions survive an upgrade.

### Streaming only sees what's in Kafka

Kafka keeps 30 minutes of events here. Anything arriving later — delayed sensors, replays, backfills — is invisible to the streaming job. Batch reads 72 hours from the lake, so late data always gets a second chance. On its own, streaming has no late-data story, and Kafka downtime longer than the retention window is silent data loss for it.

### Trust the data, not the metric

The job's built-in latency metric reported p95 ≈ 4,950,000 ms while the actual detections measured 236 ms. The metric is a sliding window of the last 1,024 samples and was still holding samples from the job's startup catch-up. Latency is measured from the written rows instead: detection time minus the timestamp of the last matched event, per row. Check what a metric actually holds before quoting it.

### Day-to-day operations tilt toward batch

- **Rule changes:** streaming needs a job restart; batch picks up new rules on its next run.
- **Duplicate events** (from producer retries): batch removes them exactly against a pinned table snapshot; streaming can double-count.
- **Audit:** batch writes one ledger row per run — which ruleset ran, how many rows it scanned, what it wrote — so any detection can be traced to its run years later. A continuous job has no "run" to record; its history is a dashboard.

## Conclusion: both are needed

**Streaming is the alert path.** For rules where minutes matter — isolating a host while the attack is still running — milliseconds beat tomorrow morning.

**Batch is the correctness backstop.** Late data, replays, restarts, duplicates, rule backfills, and the audit trail all live on the batch side — and it costs about a hundred times less compute. It has already earned the title: the two attack chains streaming dropped during a crash-restart were caught by the next nightly run.

**They compose cleanly** because both compute the same detection ID from (rule, sensor, first event of the chain). Whatever streaming already reported, batch confirms without re-reporting. Whatever streaming missed — a restart, late data — batch catches within a day.

So the production shape: streaming on the high-severity rules for speed, and the nightly batch over everything for truth.
