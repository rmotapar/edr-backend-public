#!/usr/bin/env bash
# Late-arriving data, planted on purpose: 50 attack chains whose EVENT time sits inside a
# report day that was closed and reported days ago, produced to Kafka NOW so they land in
# a brand-new snapshot. The demo is the re-run: detection for that day writes exactly
# these 50 and nothing else, because every detection the day already contained was
# reported by an earlier run and the anti-join on the deterministic detection_id removes
# it. That is the design's late-arrival claim (F-series: nothing is permanently missed)
# reduced to a number a room can check.
#
# WHY THE DEFAULT DAY IS today-3 AND NOT YESTERDAY. A run for report_date R scans event
# days R-2..R — ScanWindow's 48h lookback, which exists so a chain crossing midnight is
# not cut in half. So any day is in reach of exactly three consecutive daily cycles, and
# the earliest day a FUTURE nightly can still touch is today-2. Plant on today-3 and the
# only run that can ever consume these 50 is the one triggered on stage. Plant on
# yesterday and tonight's nightly eats the demo. --report-date overrides, --force is
# required if the date chosen is still inside a scheduled run's window.
#
# WHY EVERY CHAIN FITS INSIDE THE ONE DAY. The window is D 00:00 .. D 23:00 UTC, so a
# chain and its benign noise are wholly inside the report day rather than straddling
# midnight. A chain that starts on D-1 would be visible to a different set of cycles than
# one that starts on D, and "these 50 belong to day D" would stop being a clean sentence.
#
# WHY THE SEED IS THE IDENTITY. Fleet derives customer and sensor uuids from
# (seed, index) — nothing is stored — so a fresh seed is a customer that has never
# existed in this lakehouse and 50 sensors that have never reported. That is what makes
# the count provable rather than approximate: no other corpus, past demo or steady
# loadgen can put a row on these sensors. Pass --seed=<the same value> to plant into
# the same synthetic customer again.
#
# Proof half: tools/demo-verify-late.sh. See also tools/demo-inject.sh, which plants into
# the live present; this one plants into the past.
set -euo pipefail
export KUBECONFIG=~/.kube/talos-demos-argocd-sa.kubeconfig

HERE=$(cd "$(dirname "$0")" && pwd)
JAR="$HERE/../generator/build/libs/generator-all.jar"

REPORT_DATE=$(date -u -d '3 days ago' +%F)
SEED=""
R1=25; R2=15; R3=10; NM=0
SENSORS=200; EPD=500
CUSTOMERS=1
FORCE=0; WAIT=1; PLAN_ONLY=0

usage() {
  cat <<'EOF'
demo-inject-late.sh — plant late-arriving detections inside an already-reported day

  --report-date=YYYY-MM-DD          default: today-3 UTC (out of reach of every
                                    scheduled run; see the header)
  --seed=<long>                     default: fresh minute stamp. The seed IS the
                                    customer and sensor identity.
  --r0001=<n> --r0002=<n> --r0003=<n>   default 25/15/10 = 50 detections
  --near-misses=<n>                 default 0, per near-miss family (7 families).
                                    Raising it adds precision evidence, not detections.
  --sensors=<n>                     default 200; must exceed the chain count, one
                                    carrier sensor per chain
  --events-per-sensor-per-day=<n>   default 500 background events
  --customers=<n>                   default 1, so all 50 land under one new customer
  --force                           plant even on a date a scheduled run can still reach
  --plan-only                       run every check and build the answer key, produce
                                    nothing — the rehearsal that costs the demo nothing
  --no-wait                         return without waiting for the ingest commit

Writes /tmp/edr-late-<seed>.env, which tools/demo-verify-late.sh replays.
EOF
}

for arg in "$@"; do
  case "$arg" in
    --report-date=*) REPORT_DATE=${arg#*=} ;;
    --seed=*) SEED=${arg#*=} ;;
    --r0001=*) R1=${arg#*=} ;;
    --r0002=*) R2=${arg#*=} ;;
    --r0003=*) R3=${arg#*=} ;;
    --near-misses=*) NM=${arg#*=} ;;
    --sensors=*) SENSORS=${arg#*=} ;;
    --events-per-sensor-per-day=*) EPD=${arg#*=} ;;
    --customers=*) CUSTOMERS=${arg#*=} ;;
    --force) FORCE=1 ;;
    --plan-only) PLAN_ONLY=1 ;;
    --no-wait) WAIT=0 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option '$arg'" >&2; usage >&2; exit 2 ;;
  esac
done

die() { echo "ABORT: $*" >&2; exit 1; }
trino() { python3 "$HERE/trino_query.py" "$1"; }

# Metadata only — Iceberg keeps a per-partition record count, so this costs a manifest
# read rather than a scan of half a billion rows. It is also the exact landing check
# below: nothing else writes into a past day, so every row this number gains is ours.
day_rows() {
  trino "SELECT coalesce(sum(record_count), 0) FROM iceberg.edr.\"events\$partitions\"
         WHERE partition.event_timestamp_day = DATE '$REPORT_DATE'"
}

# What the demo run will read: ScanWindow is [D-2 00:00, D+1 00:00), so three day
# partitions. Worth knowing before the trigger and not after — the same metadata that
# makes the landing check free also prices the run, and the difference between a quiet
# day and a full one is 30 seconds of stage time against ten minutes.
window_rows() {
  trino "SELECT coalesce(sum(record_count), 0) FROM iceberg.edr.\"events\$partitions\"
         WHERE partition.event_timestamp_day >= DATE '$(date -u -d "$REPORT_DATE -2 days" +%F)'
           AND partition.event_timestamp_day <= DATE '$REPORT_DATE'"
}

# ---- preflight ----------------------------------------------------------------------

# A malformed date must fail here and not become a plausible wrong day: 2026-08-32 would
# otherwise reach the generator as a parse error 30 seconds later, and 2026-8-7 would
# reach Iceberg as a partition nobody queries.
[[ $REPORT_DATE =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "--report-date must be YYYY-MM-DD, got '$REPORT_DATE'"
[ "$(date -u -d "$REPORT_DATE" +%F 2>/dev/null)" = "$REPORT_DATE" ] || die "'$REPORT_DATE' is not a real date"

TODAY=$(date -u +%F)
UNREACHABLE_BEFORE=$(date -u -d '2 days ago' +%F)   # earliest day a future nightly still scans
[[ "$REPORT_DATE" < "$TODAY" ]] || die "--report-date must be in the past — 'late arrival' means the day was already reported"
if [[ ! "$REPORT_DATE" < "$UNREACHABLE_BEFORE" ]] && [ "$FORCE" -ne 1 ]; then
  # Deliberately blunt: the script cannot know whether the demo is in an hour or
  # tomorrow, and only the second case is actually unsafe. edr_detection_daily is
  # `0 4 * * *` for yesterday, so it reads event days >= $UNREACHABLE_BEFORE and would
  # consume these 50 the next time it fires.
  die "$REPORT_DATE is still inside the scan window of the nightly (0 4 * * * UTC, which
     reads event days >= $UNREACHABLE_BEFORE).
     Safe anyway IF you inject after today's 04:00 UTC run and demo the same day — then
     --force is the right call. Not safe if the demo slips a day, or if you inject
     before 04:00. Alternatives: --report-date=$(date -u -d '3 days ago' +%F), which no
     scheduled run can ever reach, or pause edr_detection_daily for the day."
fi

[ -f "$JAR" ] || die "generator-all.jar missing — run: ./gradlew :generator:shadowJar"

# 30-minute Kafka retention: events produced while ingest is down do not queue, they
# vanish, and the demo discovers it at verify time.
HEALTH=$(kubectl -n primary get flinkdeployment kafka-to-iceberg \
  -o jsonpath='{.status.jobManagerDeploymentStatus}/{.status.jobStatus.state}')
[ "$HEALTH" = "READY/RUNNING" ] || die "ingest is $HEALTH, not READY/RUNNING — events would be lost"

# The claim on stage is "exactly these 50 are new". It only holds if the day's own
# detections were already reported by an earlier run; otherwise the demo run reports
# those too and the number is 50 + whatever the day always had.
PRIOR=$(trino "SELECT count(*) FROM iceberg.edr.rule_runs
                WHERE report_date = DATE '$REPORT_DATE' AND status = 'success'")
if [ "${PRIOR:-0}" -eq 0 ]; then
  echo "WARNING: no successful run for $REPORT_DATE in edr.rule_runs. The demo run will"
  echo "         report everything that day contains, not just these 50. Run detection"
  echo "         for $REPORT_DATE once BEFORE injecting to prime the anti-join."
fi

SEED=${SEED:-$(date -u +%Y%m%d%H%M)}
START="${REPORT_DATE}T00:00:00Z"
END="${REPORT_DATE}T23:00:00Z"
NAME="edr-late-${SEED}"
STATE="/tmp/${NAME}.env"
MANIFEST="/tmp/${NAME}-manifest.json"
GEN_ARGS=(
  --mode=backfill
  --seed="$SEED"
  --customers="$CUSTOMERS"
  --sensors="$SENSORS"
  --events-per-sensor-per-day="$EPD"
  --event-time-start="$START"
  --event-time-end="$END"
  --planted-r0001="$R1"
  --planted-r0002="$R2"
  --planted-r0003="$R3"
  --near-misses="$NM"
  --threads=1
)

echo "report_date=$REPORT_DATE  window=$START .. $END  seed=$SEED"
echo "planting r0001=$R1 r0002=$R2 r0003=$R3 near-misses=${NM}x7 across $SENSORS sensors / $CUSTOMERS customer(s)"
echo

# Build the answer key locally first. It costs a second, it fails fast on a configuration
# the cluster would only reject after the pod pulls, and it is the same regeneration
# demo-verify-late.sh does — so a manifest that comes out here is a verify that will work.
java -jar "$JAR" "${GEN_ARGS[@]}" --dry-run --manifest-out="$MANIFEST" >/dev/null \
  || die "the generator rejected this configuration — nothing was produced"
PLANNED=$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["detections"]))' "$MANIFEST")
echo "answer key: $PLANNED planted detections -> $MANIFEST"

ROWS_BEFORE=$(day_rows)
echo "edr.events rows already in day $REPORT_DATE: $ROWS_BEFORE"

# 2.13 M events/s is measured, not modelled: rule_runs has a 900,988,296-event run of the
# full three-day window in 422 s (report_date 2026-08-09). Driver startup is on top.
SCAN=$(window_rows)
echo "the run for $REPORT_DATE will scan $SCAN events (days $(date -u -d "$REPORT_DATE -2 days" +%F)..$REPORT_DATE)"
echo "  -> roughly $((SCAN / 2130000))s of detection, plus ~60-90s of pod startup"
echo

if [ "$PLAN_ONLY" -eq 1 ]; then
  echo "--plan-only: every check passed, nothing produced. Drop the flag to plant."
  exit 0
fi

# ---- produce ------------------------------------------------------------------------

kubectl -n primary delete job "$NAME" --ignore-not-found >/dev/null
cat <<EOF | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata: {name: ${NAME}, namespace: primary}
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 86400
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
$(for a in "${GEN_ARGS[@]}"; do echo "            - ${a}"; done)
            - --compression=lz4
            - --topic=edr-events
            - --bootstrap-servers=talos-demos-kafka-bootstrap.primary.svc.cluster.local:9092
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}}
          resources: {requests: {cpu: "1", memory: 1Gi}, limits: {memory: 2Gi}}
EOF

kubectl -n primary wait --for=condition=Ready pod -l "job-name=${NAME}" --timeout=120s >/dev/null
LOG="/tmp/${NAME}.log"
kubectl -n primary logs -f "job/${NAME}" | tee "$LOG"

PRODUCED=$(sed -n 's/.*produced \([0-9,]*\) events.*/\1/p' "$LOG" | tr -d ',' | tail -1)
[ -n "$PRODUCED" ] || die "the generator never reported a produced count — see $LOG"

cat > "$STATE" <<EOF
SEED=$SEED
REPORT_DATE=$REPORT_DATE
START=$START
END=$END
R1=$R1
R2=$R2
R3=$R3
NM=$NM
SENSORS=$SENSORS
EPD=$EPD
CUSTOMERS=$CUSTOMERS
PLANNED=$PLANNED
PRODUCED=$PRODUCED
ROWS_BEFORE=$ROWS_BEFORE
INJECTED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EOF

# ---- wait for the rows to be visible ------------------------------------------------

# Ingest commits to Iceberg on checkpoint (60s), so the rows are in Kafka before they are
# queryable. Triggering detection in that gap is the one way to make a correct pipeline
# look broken on stage, so this waits on the partition's own record count rather than on
# a clock. At least PRODUCED, never exactly: the table's contract is at-least-once, and a
# Flink restart mid-produce legitimately lands a few rows twice.
if [ "$WAIT" -eq 1 ]; then
  WANT=$((ROWS_BEFORE + PRODUCED))
  echo
  echo "waiting for day $REPORT_DATE to reach $WANT rows (was $ROWS_BEFORE, produced $PRODUCED)"
  for _ in $(seq 1 30); do
    NOW=$(day_rows)
    if [ "$NOW" -ge "$WANT" ]; then
      echo "landed: $NOW rows (+$((NOW - ROWS_BEFORE)))"
      break
    fi
    printf '  %s rows...\r' "$NOW"
    sleep 10
  done
  [ "${NOW:-0}" -ge "$WANT" ] || echo "
WARNING: still $NOW of $WANT after 5 minutes. Ingest may be lagging — check the Flink UI
         before triggering detection, or the run will scan a snapshot without the late rows."
fi

echo
echo "state saved: $STATE"
echo
echo "next — the demo run, for THIS date and no other:"
echo "  kubectl -n primary exec deploy/airflow-scheduler -c scheduler -- \\"
echo "    airflow dags trigger edr_detection_ondemand --conf '{\"report_date\": \"$REPORT_DATE\"}'"
echo "  (or the Airflow UI: edr_detection_ondemand -> Trigger DAG w/ config -> report_date=$REPORT_DATE)"
echo "then prove it:"
echo "  tools/demo-verify-late.sh $STATE"
