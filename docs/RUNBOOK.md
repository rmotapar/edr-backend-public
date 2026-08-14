# Runbook — running the EDR prototype end to end

Everything below was executed as written on 2026-08-06 for a 10-million-event run.
Copy-paste order top to bottom.

**For a live demo, skip to §11** — two Airflow DAGs that inject a known attack set and then
detect it over a narrow window, verified on the cluster 2026-08-10. §§1–8 are the manual
path the measurements were taken on, and are still what you reach for when something needs
taking apart.

```sh
export KUBECONFIG=~/.kube/talos-demos-argocd-sa.kubeconfig
```

That kubeconfig, not the others: `~/.kube/talos-demos-kubeconfig.yaml` blocks on an Omni
browser login, and the default `omni-mytalos` context is the *homelab* cluster, not this one.

---

## 0. The one constraint that will bite you

**Kafka retention on `edr-events` is 30 minutes.** Generate events *while Flink is running
and healthy*. If you produce first and start ingest later, the log is truncated and the
events are simply gone — the table stays empty and nothing errors.

Check before you generate:

```sh
kubectl -n primary get flinkdeployment kafka-to-iceberg \
  -o jsonpath='{.status.jobManagerDeploymentStatus}/{.status.jobStatus.state}{"\n"}'
# want: READY/RUNNING
```

`edr_ingest_ondemand` (§11) makes this a task and refuses to produce when it fails, so the
DAG path cannot make this mistake. Everything below still can.

---

## 1. Build and push images (only after a code change)

> **A new detection rule is not a code change.** Rules live in object storage, not in the
> images — see §1b. Adding one never needs anything in this section.

Credentials live in `~/.gradle/gradle.properties` (mode 600) as `giteaUser` / `giteaToken` —
never on a command line, never in the repo.

```sh
cd ~/code/edr-backend-code
./gradlew test                                    # 246 tests across eight modules
./gradlew :generator:jib :ingest-flink:jib :detect-spark:jib :detect-flink:jib :report:jib
```

Jib builds and pushes without a Docker daemon — `jib`, not `jibDockerBuild`, which would
need a local daemon. All five manifests set `imagePullPolicy: Always`, because these are
`:latest` tags and a node that cached an older `:latest` will otherwise silently re-run it.

The long-running ingest job needs a restart to pick up a new image:

```sh
kubectl -n primary delete flinkdeployment kafka-to-iceberg   # Argo recreates it
```

## 1b. Publish the ruleset (after any change under `rules/`)

```sh
./bin/publish-rules.sh            # or --dry-run to see what would be written
```

No build, no push, no restart — that is requirement F7 satisfied by the mechanism rather
than by a process. The script refuses a dirty `rules/`, because the ruleset id is
`git rev-parse HEAD:rules` and an uncommitted rule would name a tree that exists on one
laptop only.

Objects go to `s3://edr-rules/rulesets/<tree-sha>/` and are never overwritten; the last
write is `pointers/enforce`, the single mutable reference in the rule path. Each detection
run's `fetch-rules` init container resolves that pointer once at start and reads only
immutable objects afterwards, so a publish racing a run cannot produce a torn ruleset.

Verify what a run actually compiled:

```sh
git rev-parse HEAD:rules                                          # what should be in force
kubectl -n primary logs <driver-pod> -c fetch-rules               # what the run resolved
# and after the run, the job's own attestation over the bytes it read:
#   SELECT run_id, ruleset_version FROM iceberg.edr.rule_runs ORDER BY started_at DESC LIMIT 5
```

Bucket, keys and the one-time provisioning: `infra-setup/components/secrets/README.md` §4g.
**If the pointer or the `minio-rules` secret is missing the run fails in its init container,
before the JVM starts, and therefore writes no `rule_runs` row** — check the SparkApplication
state and the init-container log rather than the table.

`detect-flink` is a batch job and is not Argo-managed — it is applied per run from
`infra-setup/dags/flink-apps/edr-detect-flink.yaml`, by hand until the DAG is wired. The
operator compares spec, not intent, so re-applying after a FINISHED run does nothing:

```sh
kubectl -n primary delete flinkdeployment edr-detect-flink --ignore-not-found
kubectl -n primary apply -f dags/flink-apps/edr-detect-flink.yaml
```

---

## 2. Reset the tables (optional — do it for a clean measurement)

```sh
cd /tmp && cat > q.py <<'EOF'
import json, urllib.request, ssl, time, sys
ctx = ssl.create_default_context()
def q(sql):
    r = json.load(urllib.request.urlopen(urllib.request.Request(
        'https://trino.lakehouse.example.com/v1/statement',
        data=sql.encode(), headers={'X-Trino-User': 'runbook'}), context=ctx))
    rows = []
    while True:
        rows += r.get('data', [])
        if r.get('error'): return [['ERR', r['error'].get('message', '')[:200]]]
        if not r.get('nextUri'): break
        time.sleep(0.3)
        r = json.load(urllib.request.urlopen(urllib.request.Request(
            r['nextUri'], headers={'X-Trino-User': 'runbook'}), context=ctx))
    return rows
for sql in sys.argv[1:]:
    print(q(sql))
EOF

python3 q.py "DELETE FROM iceberg.edr.events" "DELETE FROM iceberg.edr.detections" \
             "DELETE FROM iceberg.edr.rule_runs" "DELETE FROM iceberg.edr.dlq_events"
```

`q.py` is used for every verification step below.

If the `edr.*` tables do not exist yet, create them by running the detection job once with
`--bootstrap-ddl=true` (it is already in `dags/spark-apps/edr-detection.yaml`).

---

## 3. Generate the corpus

For a **live demo**, use `edr_ingest_ondemand` (§11) instead — it is the same generator with
the preflight, the fleet sizing and the plant arithmetic already worked out. This section is
the backfill path: a historical corpus produced as fast as the broker takes it, which is how
a 72 h window lands in minutes rather than days, and what the throughput baselines were
measured with.

Pin the event-time window explicitly. `--seed` alone does **not** make a run reproducible —
the default window is `now-72h..now`, which moves.

```sh
START=$(date -u -d '-72 hours' +%Y-%m-%dT%H:00:00Z)
END=$(date -u +%Y-%m-%dT%H:00:00Z)
echo "$START .. $END"

kubectl -n primary delete job edr-run10m --ignore-not-found
cat <<EOF | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata: {name: edr-run10m, namespace: primary}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      imagePullSecrets: [{name: gitea-registry}]
      securityContext: {runAsNonRoot: true, runAsUser: 10001, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: gen
          image: registry.example.com/edr/edr-generator:latest
          imagePullPolicy: Always
          args:
            - --mode=backfill
            - --seed=20260806
            - --customers=5
            - --sensors=1667              # 1667 x 2000/day x 3 days = 10,002,000 events
            - --events-per-sensor-per-day=2000
            - --event-time-start=$START
            - --event-time-end=$END
            - --planted-r0001=60
            - --planted-r0002=45
            - --planted-r0003=75
            - --near-misses=10
            - --compression=lz4
            - --threads=4
            - --topic=edr-events
            - --bootstrap-servers=talos-demos-kafka-bootstrap.primary.svc.cluster.local:9092
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}}
          resources: {requests: {cpu: "1", memory: 1Gi}, limits: {memory: 2Gi}}
EOF

kubectl -n primary logs -f job/edr-run10m
```

**Sizing:** events = `sensors x events-per-sensor-per-day x window-days`. For 100 M, use
`--sensors=16670`. For the full 0.5 % model, `--sensors=250000` (1.5 B events — an
overnight run).

**`--mode=steady`** instead produces in real time at `--rate` for `--duration` — use it to
measure freshness rather than peak throughput. Note steady mode stamps events with *now*,
so the corpus spans the run's wall clock, not 72 h. It holds the rate: measured 5,787/s
against a 5,787/s target across 760 s.

**`--duration=PT0S` runs until stopped**, for keeping the pipeline fed rather than taking a
measurement. Stop it with a normal delete — SIGTERM drains the producer and prints the
summary. Planted sequences are scheduled across the first hour only, since an unbounded run
has no window to spread them over.

**Scaling `loadgen` requires `ignoreDifferences`, which the app now has.** Before
2026-08-07 the Argo app relied on omitting `selfHeal`, which does not prevent an automated
sync from reverting drift — `kubectl -n primary scale deploy/loadgen --replicas=N` was undone
within the second and the pod died before producing an event.

---

## 4. Watch it

**Grafana:** <https://grafana.lakehouse.example.com> → **EDR — Ingest Path**
(`/d/edr-ingest/`). The three panels that matter:

- **Records committed /s** — must reconcile with the generator's total (the conservation audit).
- **Backpressure by task** — the *first* task to rise is the bottleneck. Everything upstream
  of it rises afterwards and is a symptom, not the cause.
- **Checkpoint size** — small and flat while `--dedup false` (there is almost no keyed
  state). If you turn dedup on it becomes the dominant term and should plateau rather than
  climb; that is what `--dedup-ttl` bounds.

**From the shell:**

```sh
python3 /tmp/q.py "SELECT count(*) FROM iceberg.edr.events"
```

A 10 M backfill drains in about 30 seconds with dedup off (7.5 minutes with it on).

---

## 5. Detection

The window for report date D is `D-2 00:00 .. D+1 00:00` (the report day plus the 48 h of
lookback any two-hop chain needs). A 72 h corpus therefore needs **two** report dates to be
covered end to end.

```sh
run_detect () {
  D=$1; N="edr-det-${D//-/}"
  kubectl -n primary delete sparkapplication "$N" --ignore-not-found
  python3 - "$D" "$N" <<'PY' | kubectl apply -f -
import sys, yaml
d, n = sys.argv[1], sys.argv[2]
doc = yaml.safe_load(open('~/code/infra-setup/dags/spark-apps/edr-detection.yaml'))
doc['metadata']['name'] = n
doc['spec']['arguments'] = ['--report-date=' + d, '--rules-dir=/opt/rules']  # filled by the init container
print(yaml.safe_dump(doc))
PY
  until kubectl -n primary get sparkapplication "$N" \
      -o jsonpath='{.status.applicationState.state}' | grep -qE 'COMPLETED|FAILED'; do sleep 15; done
  kubectl -n primary logs "$N-driver" | grep -E 'DetectionJob: (run|pruning)'
}

run_detect 2026-08-05
run_detect 2026-08-06
```

The second run is the interesting one: it re-scans the overlap and the anti-join suppresses
everything already reported. Two runs over the same events must not double-report.

Or via Airflow — <https://airflow.lakehouse.example.com>. Three DAGs, three questions:

| DAG | Window | Answers |
|---|---|---|
| `edr_detection_daily` | `D-2 00:00 .. D+1 00:00`, D = yesterday | the scheduled nightly report |
| `edr_detection_ondemand` | the same 72 h, D = today by default | "what does this report day contain" — plus optional `sensor_id` scope and chained reports |
| `edr_detection_window` | `[end - N hours, end)`, N default 2 | "what just landed" — §11 |

`edr_detection_daily` chains detection → reports. The jobs default `--report-date` to
**yesterday UTC**; the templates carry no Jinja on purpose, because Airflow 3 manual runs
have no `logical_date` and date macros fail at render time. The two on-demand templates
*do* carry Jinja, on params and XCom only — those are defined precisely because the run is
manual. Never add `ds`/`logical_date` to any of them.

---

## 6. Reports

```sh
kubectl -n primary delete sparkapplication edr-rep --ignore-not-found
python3 - <<'PY' | kubectl apply -f -
import yaml
doc = yaml.safe_load(open('~/code/infra-setup/dags/spark-apps/edr-report.yaml'))
doc['metadata']['name'] = 'edr-rep'
doc['spec']['arguments'] = ['--report-date=2026-08-05']
print(yaml.safe_dump(doc))
PY
kubectl -n primary logs edr-rep-driver | grep -E 'wrote s3|completeness'
```

Every customer gets a report, including zero-detection ones — a customer must be able to
tell "no malicious activity" from "the system was down".

Read one back:

```sh
AK=$(kubectl -n primary get secret minio-reports -o jsonpath='{.data.access-key}' | base64 -d)
SK=$(kubectl -n primary get secret minio-reports -o jsonpath='{.data.secret-key}' | base64 -d)
mc alias set rep https://truenas.example.com:9000 "$AK" "$SK"
mc ls --recursive rep/reports/
mc cat "rep/reports/report_date=2026-08-05/customer_id=<ID>/report.json" | python3 -m json.tool | head -40
mc alias rm rep
```

Index: `kubectl -n primary exec reports-pg-1 -- psql -U postgres -d reports -c \
  "SELECT customer_id, report_date, total_detections, pipeline_status FROM report_index;"`

---

## 7. Verify — the four checks that matter

**a. Event conservation.** Landed + dead-lettered must equal what the generator reported.

```sh
python3 /tmp/q.py \
  "SELECT count(*) AS landed, count(DISTINCT event_unique_id) AS distinct_ids FROM iceberg.edr.events" \
  "SELECT count(*) AS dlq FROM iceberg.edr.dlq_events"
```

**b. Ground truth — planted must equal detected, exactly.** Regenerate the manifest locally
with the *same seed and the same pinned window*; `--dry-run` skips the broker.

```sh
cd ~/code/edr-backend-code
java -jar generator/build/libs/generator-all.jar --mode=backfill --seed=20260806 \
  --customers=5 --sensors=1667 --events-per-sensor-per-day=2000 \
  --event-time-start=$START --event-time-end=$END \
  --planted-r0001=60 --planted-r0002=45 --planted-r0003=75 --near-misses=10 \
  --threads=4 --dry-run --manifest-out=/tmp/manifest.json
```

```sh
python3 - <<'EOF'
import json, subprocess
planted = {(d['rule_id'], d['sensor_id'], d['anchor_event_id'])
           for d in json.load(open('/tmp/manifest.json'))['detections']}
out = subprocess.run(['python3', '/tmp/q.py',
    'SELECT rule_id, sensor_id, anchor_event_id FROM iceberg.edr.detections'],
    capture_output=True, text=True).stdout
found = {tuple(r) for r in eval(out.strip())}
print(f"planted {len(planted)} | detected {len(found)} | "
      f"missed {len(planted-found)} | spurious {len(found-planted)}")
print("EXACT MATCH" if planted == found else "MISMATCH")
EOF
```

Missed > 0 is a false negative; spurious > 0 means a near-miss was wrongly matched. Both are
detection-logic regressions, not infrastructure problems.

**c. Storage model.** Feeds the deck's extrapolation.

```sh
python3 /tmp/q.py "SELECT sum(file_size_in_bytes) AS bytes, sum(record_count) AS recs,
  round(sum(file_size_in_bytes)*1.0/sum(record_count),1) AS bytes_per_event,
  count(*) AS files, round(avg(file_size_in_bytes)/1048576,1) AS avg_file_mb
  FROM iceberg.edr.\"events\$files\""
```

**d. Run audit.**

```sh
python3 /tmp/q.py "SELECT run_id, status, events_scanned, events_duplicates_dropped,
  detections_written, detections_deduped, ruleset_version
  FROM iceberg.edr.rule_runs ORDER BY started_at"
```

`detections_deduped` is what the anti-join removed — chains this run derived that an earlier
run had already reported. It is the column that tells `detections_written = 0` apart from
"found nothing": a steady rerun contributing zero new rows is idempotency working. Both it
and `events_duplicates_dropped` read **NULL** for runs that predate them, and
`detections_deduped` is NULL for a run that failed before reaching the anti-join.

### Adding the two columns to an existing `edr.rule_runs`

`ALTER TABLE ... ADD COLUMN` is the one statement in the DDL contract that is not idempotent,
so it lives in `Tables.ADDITIONS` rather than `ALL_DDL`, and `--bootstrap-ddl` applies it only
when the column is absent:

```sh
# from the detection job — safe to repeat, it reads the live schema first
spark-submit ... com.rmtronics.edr.detect.DetectionJob --bootstrap-ddl --report-date ...
```

Or by hand, once, against each catalog:

```sql
ALTER TABLE lakehouse.edr.rule_runs ADD COLUMN events_duplicates_dropped BIGINT;
ALTER TABLE lakehouse.edr.rule_runs ADD COLUMN detections_deduped BIGINT;
```

**Do this before running `detect-flink`.** Its audit writer builds the row against the
table's live schema, so an un-migrated table fails the write outright — loudly, at the audit
step, which is the right place for it but is still a failed run.

---

## 8. Measured baseline (2026-08-06, 10,002,525 events)

| | |
|---|---|
| Generator → Kafka | 1,424,333 events/s (513.6 MiB/s), 4 threads |
| Kafka → Iceberg, dedup off, p=16 | **762,847/s peak**; 100 M end-to-end in 393 s |
| Kafka → Iceberg, dedup off, p=8 | ≥312,578 events/s; 10 M in ≤32 s |
| Kafka → Iceberg, dedup on, p=8 | 22,377 events/s; 10 M in 447 s |
| Landed / distinct / DLQ | 10,002,525 / 10,002,525 / 0 |
| Parquet (100 M) | 35.1 bytes/event; 3.27 GB; 1,792 files averaging 1.87 MB |
| Detection | 6.9 M and 9.0 M events scanned, 76 s each |
| Ground truth | 600 planted / 600 detected / 0 missed / 0 spurious (100 M run) |
| Reports | 5 of 5 customers, all COMPLETE |

Ingest dedup is **off** by default (`--dedup` in the FlinkDeployment job args) — it was
the sole bottleneck and removing it was worth ~14x with correctness unchanged. Full
measurements: [INGEST-THROUGHPUT.md](INGEST-THROUGHPUT.md).

---

## 9. Traps already paid for

| Symptom | Cause |
|---|---|
| `landed > produced`, counts will not reconcile | A fresh Flink job reads from `earliest` and re-consumes whatever is **still in the topic** from a previous run. Resetting the tables is not enough — either let the topic drain first (Flink already running), wait out the 30-min retention, or use a new consumer group with `--starting-offsets latest` |
| Detection executors `OOMKilled` at scale | Shuffle/sort buffers are off-heap, so the *container* dies rather than the JVM. Raise `spark.sql.shuffle.partitions` (48 → 200 at 100 M) and set `spark.executor.memoryOverhead` explicitly |
| Two TaskManagers stuck `Pending` | Slot demand is **2× parallelism** (the Iceberg committer is its own slot-sharing group). Raise `taskmanager.numberOfTaskSlots` rather than adding TMs |
| Table stays empty, no errors | Kafka's 30-min retention expired the events before ingest ran |
| Job re-runs old code | `imagePullPolicy: IfNotPresent` on a `:latest` tag — all four manifests now force `Always` |
| SparkApplication FAILED with no driver pod, `spec.initContainers[0].volumeMounts[N].name: Not found` inside a spark-submit stack trace | **spark-operator only copies a `spec.volumes` entry into the pod when a DRIVER or EXECUTOR `volumeMounts` references it.** A volume used solely by an init container is silently dropped and the API server then rejects the pod. Mount it on the driver too, even if the driver never reads it (`edr-detection.yaml`, `hadoop-conf`) |
| Flink JobManager `AccessDeniedException: /opt/flink/tmp`, `unable to generate a JAAS configuration file`, deployment stuck RECONCILING / `jobManagerDeploymentStatus=ERROR` | **The Flink operator REPLACES array fields when layering `spec.jobManager.podTemplate` over `spec.podTemplate`** — it does not merge them by name. Naming only the new volumes drops `flink-tmp`, which `io.tmp.dirs` still points at. Restate *everything* the shared template gave that container: volumes, volumeMounts, ports and env (dropping `env` also loses `LAKEKEEPER_TOKEN` and with it the Iceberg catalog) |
| `cat: Invalid UID, could not determine effective user` from an FsShell init container | Hadoop does a JAAS `UnixPrincipal` login before anything else and needs the uid in `/etc/passwd`. The Spark base image has 185 and not Flink's 9999, so the fetch container sets `runAsUser: 185` explicitly. **`HADOOP_USER_NAME` does not fix this** — the failure is in the JAAS login, before Hadoop reads that variable. Reading back at 9999 still works via the pod's `fsGroup: 9999` (files land `185:9999`, mode 644) |
| Detection run compiled the wrong rules | `publish-rules.sh` wasn't run, or ran before the rule was committed (it refuses a dirty `rules/`). Compare `git rev-parse HEAD:rules` against the tree SHA the `fetch-rules` init container logs |
| `Not authorized: Missing Authorization Header` | Spark has no env substitution in config; the catalog token is applied by `CatalogToken` before session init |
| `Unable to decode Content-Encoding 'zstd'` | `kafka-clients` puts zstd-jni on the classpath; the catalog properties pin `Accept-Encoding: gzip` |
| `NoClassDefFoundError: org/apache/hadoop/conf/Configuration` | Iceberg's Parquet writer needs Hadoop config classes — `hadoop-client-api`/`-runtime` are in the ingest jar |
| Airflow task fails at render with `ts_nodash is undefined` | Airflow 3 manual runs have no `logical_date`. Never put Jinja in `dags/spark-apps/*.yaml` — not even in a comment; the whole file is rendered |
| A `flinkConfiguration` key has no effect | `env.enableCheckpointing()` in the job overrides it silently. Checkpoint/dedup settings live in `spec.job.args` |
| Grafana panel reads "No data" | The metric name is wrong, or the PodMonitor relabelings were trimmed |
| Flink rate panel reads ~0 (or a random small number) under real load | The `*PerSecond` Flink series are meters — already rates. Wrapping one in `rate()` differentiates a rate. Use the gauge bare; reserve `rate()` for true counters |
| A second steady run produces events but no new detections ever appear | Same `--seed` as a previous run. Planted event ids derive from `(seed, sequence index)` only — every plant repeats the earlier run's `(rule_id, sensor_id, anchor_event_id)` identity and idempotency suppresses it. Give every run a fresh explicit `--seed` (convention: the date) |
| Airflow DAG triggers but no Spark driver pods ever appear | Parallel `SparkKubernetesOperator` tasks OOMKill the spark-operator (512 Mi): each submission is a spark-submit JVM inside the controller, and it retries all of them on every restart. Chain the tasks — maintenance gains nothing from parallelism |
| An RBAC check passes and the task still gets a 403 | **`kubectl auth can-i --as=<sa>` lies through the ArgoCD SA kubeconfig.** The impersonation flag never reaches the authorization decision, so what comes back is the caller's rights — and the caller is cluster-admin. It will tell you a service account *that does not exist* can delete nodes. Verify with a `SubjectAccessReview` naming the subject, or by making the real call from a pod running as that SA |
| Airflow task log is nowhere on the scheduler | With KubernetesExecutor the task pod is deleted on completion, so logs are shipped to MinIO. Read them from `edradmin/airflow-logs/dag_id=<dag>/run_id=<run>/task_id=<task>/attempt=1.log` — `airflow tasks log` is not a command in Airflow 3 |
| Every planted chain lands on one producer shard | Carriers sit at every `stride = sensors / chains`-th index and shards are assigned by `index % threads`, so a stride that is a multiple of the shard count sends them all to shard 0. Harmless to correctness, confusing in a rehearsal. `edr_ingest_ondemand` nudges the fleet size until it is not |

---

## 10. Live injection demo

Plant a known attack set into the live, steady-state-fed pipeline, then prove detection
found **exactly** that set — nothing missed, nothing invented — while ~50 planted
detections/day of background corpus flow around it.

```sh
tools/demo-inject.sh                      # ~1 min: plants 50 true + 35 near-misses, fresh seed
run_detect $(date -u +%F)                 # RUNBOOK §5; takes minutes at steady-state corpus size
tools/demo-verify.sh /tmp/edr-demo-<seed>.env
```

What makes the proof honest, and worth saying while it runs:

- The verifier does not read anything back from the injection job. It **regenerates the
  manifest locally** from the same seed and pinned window — the ground truth is
  reproducible by construction, not recorded by the thing being tested.
- The comparison is scoped to the injected carrier sensors, because the steady corpus's
  own planted detections are not spurious just because this demo didn't plant them.
- Every invocation takes a fresh seed. A reused seed replants identities an earlier run
  already owns, and idempotency suppresses all of them (§9) — the failure mode is a demo
  that shows zero.
- The 35 near-misses each differ from a true positive in exactly one dimension; they are
  why `spurious: 0` means something.

**Prefer §11 for a live demo.** This script path plants events into the *past* (backfill),
which makes them late-arriving data and forces detection to open a whole day's partitions.
§11 does the same thing from Airflow, in the present, over a two-hour window. Keep this
section for the late-arrival story, which is what backfill is genuinely for
(`tools/demo-inject-late.sh`).

---

## 11. The DAG-driven demo — inject, then detect (2026-08-10)

Two manual DAGs at <https://airflow.lakehouse.example.com>, no shell required. This is
the path to use live; §10 remains for the late-arrival variant.

**Why it exists.** Background load and ground truth used to be one process, so every count
was a subtraction: *"we found 214, of which 200 were ours"* is an argument, **"we found
exactly the 200 we planted"** is a proof. The steady load plants nothing now
(`components/loadgen/deployment.yaml`, and the running Job), so the only detections in a
window are the ones you asked for.

### a. Inject — `edr_ingest_ondemand`

Trigger DAG w/ config. Every field is optional:

| Field | Default | |
|---|---|---|
| `total_events` | 3,000,000 | approximate — see below |
| `detections` | 200 | **exact**; split 50/30/20 → R-0001=100, R-0002=60, R-0003=40 |
| `rate` | 250,000/s | with the count, sets the duration (3 M → `PT12S`) |
| `near_misses` | 5 | per family, 7 families. Must produce **no** detections |
| `sensors` | 1200 | one carrier per chain, so it must exceed their total |
| `seed` | empty | empty = a fresh minute stamp. **Never reuse one** — §9 |

`--mode=steady`, so every event is stamped **wall-clock now**. These are not late events,
which is what makes the two-hour detection window in (b) legitimate.

> **Exactly 200 detections, approximately 3 M events, and it cannot be the other way
> round.** The run stops on the derived duration; plants ship inside the first ~90 % of it,
> so the number the demo rests on is exact and the one nobody checks is not. Stopping on
> `--max-events` instead would cut off chains scheduled near the end.

`check_ingest_healthy` runs first and aborts before a single event is produced unless
`kafka-to-iceberg` is `READY/RUNNING` — §0 in a task, because a 30-minute retention turns a
dead ingest into a silent shortfall.

Expect in the `produce_events` log (shipped to MinIO — see §9):

```
[gen] note: skipping 5 x R0003_NEAR_LATE_CHILD: needs a window longer than PT25H1S, have PT12S
[gen] planted 230 sequences on 230 carrier sensors
[gen] done  events=2,999,999  rate=251,167/s  avg=249,713/s  1,081.7 MiB  elapsed=12.0s
[gen] ground truth: 200 planted detections, 30 near-misses
```

The skipped family is correct, not a fault: `R0003_NEAR_LATE_CHILD` needs a 25 h gap and a
12-second window has no room for it, so 30 near-misses land rather than 35. Say it before
someone counts.

**Wait for the burst to drain** before detecting. The honest check is the table, not
consumer lag — lag oscillates 35k↔240k as the Iceberg sink checkpoints, which reads like a
backlog and is not:

```sql
SELECT date_format(date_trunc('minute', event_timestamp),'%H:%i') AS minute, count(*)
FROM iceberg.edr.events WHERE event_timestamp >= TIMESTAMP '<burst minute> UTC'
GROUP BY 1 ORDER BY 1;
-- baseline 347,220/min (5,787/s x 60); the burst minute is baseline + 3,000,000;
-- the next minute back at baseline means it has drained
```

### b. Detect — `edr_detection_window`

| Field | Default | |
|---|---|---|
| `window_hours` | 2 | 1..72. Scans `[end - N hours, end)` |
| `end_time` | empty | empty = now UTC. ISO-8601, **seconds required** |
| `sensor_id` | empty | optional scope, same as `edr_detection_ondemand` |

There is no `report_date`: the job derives it from the window's **last instant**, so a
window ending at midnight files under the day it read. Passing both is a hard error rather
than a precedence rule — an audit row must never name a date the scan did not open a
partition for.

**Not** `edr_detection_ondemand`, which reports a *day* over 72 h. Different question,
different guarantees; that DAG is unchanged and still what §10 and the rule demo use.

### c. What it should say

Measured 2026-08-10, 3 M events / 200 detections, against a live steady-state corpus:

| | |
|---|---|
| `run_id` | `detect-2026-08-10-w2h-20260810T2058` |
| `events_scanned` | **62,457,742 in 28 s** (the same corpus over 72 h scanned 355 M) |
| `detections_written` | **200** — R-0001=100, R-0002=60, R-0003=40 |
| `detections_deduped` | 12 |
| distinct sensors / anchors / detection_ids | 200 / 200 / 200 |
| spurious | **0**, against 30 near-misses |

```sql
SELECT run_id, status, events_scanned, detections_written, detections_deduped
FROM iceberg.edr.rule_runs WHERE run_id LIKE 'detect-%-w%h-%' ORDER BY started_at DESC;

-- one carrier per chain, and a cohort nothing else could have written to
SELECT count(*), count(DISTINCT sensor_id), count(DISTINCT detection_id)
FROM iceberg.edr.detections WHERE run_id = '<run_id>';
SELECT count(*) FROM iceberg.edr.detections
WHERE customer_id IN (SELECT DISTINCT customer_id FROM iceberg.edr.detections
                      WHERE run_id = '<run_id>') AND run_id <> '<run_id>';   -- expect 0
```

Three things worth saying out loud while it runs:

- **`detections_deduped` is the anti-join, visible.** A window that also covers an earlier
  injection legitimately re-derives those chains and suppresses every one. Without that
  column the row reads "200 written" with no evidence it correctly declined to write more.
- **200 rows on 200 distinct sensors.** `PlantedSequences` never shares a carrier, because
  R-0003's third step binds by time alone and two chains on one sensor could cross-pollinate
  into a detection nobody planted.
- **Zero detections on that customer from any other run.** The seed derives the customer and
  sensor UUIDs, so the cohort has never existed in this lakehouse before. Nothing else could
  have put a row there — which is what makes 200 a proof rather than a count, and is only
  true because the background load stopped planting.

**What the short window gives up, stated before anyone asks:** it finds chains lying wholly
inside it and can cut one that began earlier. The 48 h lookback is arithmetic on the DSL's
2 hops × 24 h cap, not a tuning knob. That is the right trade for a corpus produced minutes
ago and the wrong one for a scheduled report, which is why the nightly cannot reach this
path. The driver logs it at run time too.

---

## 12. Streaming detection — `edr-detect-stream` (2026-08-12)

The third detection runner: the same rules and the same `FusedDetector` machines, fed one
event at a time from Kafka instead of once a day from Iceberg. Always on, Argo-managed,
writing `edr.detections_stream`. What it costs versus batch, with numbers:
[`docs/STREAMING-VS-BATCH.md`](STREAMING-VS-BATCH.md).

**Dashboard:** <https://grafana.lakehouse.example.com/d/edr-streaming/>

### a. Is it up?

```sh
export KUBECONFIG=~/.kube/talos-demos-argocd-sa.kubeconfig
kubectl -n primary get flinkdeployment edr-detect-stream        # want RUNNING / STABLE
kubectl -n primary logs -l app=edr-detect-stream,component=jobmanager --tail=100
```

Expect in the JobManager log, in this order: `ruleset <sha>` from the `fetch-rules` init
container, then `streaming ruleset <hash>: 3 rules, event_class filter [file, network,
process]`, then `Completed checkpoint N` every 60 s. A first-ever start also logs
`created edr.detections_stream from edr.detections's schema and spec` — the table is
cloned from the batch table's live schema, never from a second copy of the DDL.

```sh
# metrics are scraped by the existing flink-metrics PodMonitor; no monitoring change needed
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090 &
curl -s --get http://localhost:9090/api/v1/query --data-urlencode \
  'query=sum(flink_taskmanager_job_task_operator_trackedSensors{flink_app="edr-detect-stream"})'
# want 250,000 at steady state — the whole 0.5%-model fleet
```

### b. Demo it

1. Open the dashboard. Point at **Sensors tracked** (250,000) and **Live partial matches**
   (the interesting one — half-finished attack chains, hundreds of thousands of them).
2. Trigger `edr_ingest_ondemand` with `total_events=600000`, `detections=10`, `rate=20000`,
   `near_misses=5`, `sensors=1200`, seed empty. **The lowered rate is deliberate**: it makes
   the job detect at arrival rate instead of draining a backlog, which is what the latency
   claim rests on.
3. A red `edr-inject` annotation appears immediately — the DAG's `annotate_grafana` task
   posts it to Grafana before producing a single event.
4. Detections appear on **Detections found (per minute, by rule)** within seconds of their
   completing events. Measured: all 10 landed ~85 s after the annotation, and the burst
   itself is 30 s long.
5. **Say the two-stage latency out loud before anyone asks.** The metric fires in
   milliseconds; the *row* lands on the next checkpoint, up to 60 s later, because the
   Iceberg sink commits on checkpoints. Same freshness/small-files trade the ingest job
   documents.

### c. Verify the table

```sql
-- the burst owns 5 fresh customer ids (fresh seed): expect exactly 5/3/2
SELECT rule_id, count(*) AS n, count(DISTINCT customer_id) AS customers
FROM iceberg.edr.detections_stream
WHERE detected_at > TIMESTAMP '<burst minute>' AT TIME ZONE 'UTC'
GROUP BY 1 ORDER BY 1;

-- REAL latency, per detection: emit time minus the completing event's own timestamp.
-- Use this, NOT the Prometheus histogram — that is a 1024-sample sliding window and at a
-- low detection rate it still carries samples from the job's startup backlog drain.
SELECT count(*) n, min(lat_ms), approx_percentile(lat_ms, 0.5), max(lat_ms)
FROM (SELECT date_diff('millisecond',
                       array_max(transform(matched_events, x -> x.ts)), detected_at) AS lat_ms
      FROM iceberg.edr.detections_stream
      WHERE detected_at > TIMESTAMP '<burst minute>' AT TIME ZONE 'UTC');
-- measured 2026-08-12: n=10, min 4 ms, p50 16 ms, max 236 ms
```

### d. Cross-engine agreement — the proof that matters

`detection_id` is derived from `(rule_id, sensor_id, anchor_event_id)`, so this is an exact
set comparison and not a count that happens to match. Run `edr_detection_window` over the
same period first.

```sql
SELECT count(*) AS stream_only FROM iceberg.edr.detections_stream s
LEFT JOIN iceberg.edr.detections d ON s.detection_id = d.detection_id
WHERE d.detection_id IS NULL;

SELECT count(*) AS batch_only FROM iceberg.edr.detections d
LEFT JOIN iceberg.edr.detections_stream s ON d.detection_id = s.detection_id
WHERE array_min(transform(d.matched_events, x -> x.ts)) > TIMESTAMP '<stream job start>' AT TIME ZONE 'UTC'
  AND s.detection_id IS NULL;
```

Both were **0** on 2026-08-12. A non-zero `stream_only` is most likely the batch window
being too narrow, not a disagreement: a 2 h window left one chain out and `window_hours=4`
took it back to zero. Widen the window before doubting the engines.

### e. Update the rules

```sh
bin/publish-rules.sh                     # same content-addressed publish as every other job
# then, in ~/code/infra-setup:
#   bump spec.restartNonce in components/flink/detect-stream-job.yaml, commit, push
```

**Restarting the JobManager pod is NOT enough, and this is the trap.** With HA on, a
JobManager restart *recovers* the running job from HA metadata — `main()` never re-runs, so
the ruleset is never recompiled and the job keeps enforcing the old one while the mounted
files show the new one. Only a spec change (the nonce) forces a full redeploy.

### f. What a restart costs — say this rather than hide it

```sh
kubectl -n primary delete pod -l app=edr-detect-stream,component=taskmanager
```

Sessions live on the operator heap, not in Flink managed state, so a restart begins with
empty machines. Measured 2026-08-12: **343,212 live partials went to 0**; sensors rebuilt to
250,000 within ~9 minutes because every sensor is talking, but partials were still only
31,525 after 12 minutes because they only reappear as new chains start. Kafka offsets and
Iceberg commits stayed exactly-once — the lag kept its ordinary sawtooth with no gap. Any
chain straddling the restart is missed, and the nightly batch run is what catches it.
