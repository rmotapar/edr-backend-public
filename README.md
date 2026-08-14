# EDR Backend Prototype

A working prototype of an EDR (endpoint detection and response) backend, built to put
measured numbers behind a high-scale design: synthetic sensor fleet → Kafka → Flink
ingest → Apache Iceberg data lake → rule-based detection (Spark batch, Flink batch, and
Flink streaming) → per-customer reports.

It runs as a **0.5% scale model** of the design target: 250,000 simulated sensors
producing ~500 million events/day (~5,800 events/s), against a target of 50 million
sensors and 100 billion events/day. Per-sensor behavior is identical to full scale, so
per-sensor numbers extrapolate cleanly.

## Measured highlights

- **Ingest**: ~920,000 events/s peak committed to Iceberg on 4 small Flink workers
  ([INGEST-THROUGHPUT](docs/INGEST-THROUGHPUT.md))
- **Batch detection**: ~1.4 billion rows scanned in ~10 minutes nightly; planted
  ground-truth attacks reproduced exactly — 600/600 found, 0 false positives against
  210 planted near-misses
- **Streaming detection**: p50 25 ms from an attack's last event to the emitted
  detection; both paths derive identical detection IDs, so their outputs are
  set-comparable and mutually deduplicating
  ([STREAMING-VS-BATCH](docs/STREAMING-VS-BATCH.md))

## Modules

| Module | Purpose |
|---|---|
| `common` | Event model from the authoritative JSON schema + the Iceberg DDL contract. Dependency-free on purpose — it lands on both the Flink and Spark classpaths. |
| `rules-engine` | YAML DSL → validated per-sensor state machines. Pure Java, no Spark/Flink. Where the real logic and the real tests live. |
| `detect-core` | The engine-neutral half of detection: `Ruleset`, `ScanProjection`, `ScanWindow`, `SensorWindows`, `EventDedup`. Shared by both engines so the two detection jobs cannot drift. |
| `flink-common` | Iceberg REST catalog loading, shared by the Flink jobs. |
| `generator` | Synthetic sensor fleet → Kafka, keyed by `sensor_id`. Plants ground-truth attack sequences. |
| `ingest-flink` | Kafka → validate → normalize → `edr.events` + `edr.dlq_events`. |
| `detect-spark` | 72h window → one sort → fused pass → `edr.detections` + `edr.rule_runs`. |
| `detect-flink` | The same run on Flink batch, plus `StreamingDetectionJob` for continuous detection from Kafka. See [DETECTION-ENGINES](docs/DETECTION-ENGINES.md). |
| `report` | Per-customer JSON + human-readable reports → object storage + a Postgres index. |

`rules/` at the repo root is the git-backed rule registry — **data, not code**. Adding a
rule is a config merge, never a deploy.

## Design notes worth knowing

- **RE2/J, not `java.util.regex`**: the rule DSL promises linear-time matching, so a rule
  author cannot write a catastrophically backtracking pattern.
- **Detection identity = (rule_id, sensor_id, anchor_event_id)** and `detection_id` is
  derived from it, not random. That one mechanism makes re-runs idempotent, deduplicates
  overlapping daily windows, and guarantees late-arriving data cannot be permanently
  missed.
- **Correctness is measured, not asserted**: the generator plants attack sequences at
  known coordinates plus near-misses that differ from a true positive in exactly one
  dimension; detection must reproduce the planted set exactly.

## Docs

- [RUNBOOK](docs/RUNBOOK.md) — how to run every piece
- [STREAMING-VS-BATCH](docs/STREAMING-VS-BATCH.md) — streaming vs batch detection, measured
- [DETECTION-ENGINES](docs/DETECTION-ENGINES.md) — Spark vs Flink for the same batch job
- [INGEST-THROUGHPUT](docs/INGEST-THROUGHPUT.md) — where the ingest bottlenecks were

## Building

Java 21 target (`./gradlew build`). Container images are built with
[Jib](https://github.com/GoogleContainerTools/jib) onto the official Flink/Spark base
images — no Docker daemon needed.

The Kubernetes side (Kafka, Flink operator, Spark operator, Airflow, Iceberg/Lakekeeper,
Trino, Grafana) lives in a separate infrastructure repo that is not part of this one;
registry and endpoint names in the docs are genericized to `example.com`.
