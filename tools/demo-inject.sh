#!/usr/bin/env bash
# Live-demo injection: plant a known attack set NOW, then prove detection finds
# exactly that set (tools/demo-verify.sh). See RUNBOOK §10.
#
# Every invocation gets a FRESH seed (RUNBOOK §9: planted event ids derive from
# (seed, sequence index) alone, so a reused seed replants identities an earlier
# run already owns and idempotency suppresses every one of them — the demo would
# show zero). The window is 26 h: long enough for every rule and every near-miss
# family (R0003's late-child variant needs >PT25H5M), recent enough to sit inside
# today's report window (D-2 00:00 .. D+1 00:00).
set -euo pipefail
export KUBECONFIG=~/.kube/talos-demos-argocd-sa.kubeconfig

SEED=${SEED:-$(date -u +%Y%m%d%H%M)}
START=$(date -u -d '-26 hours' +%Y-%m-%dT%H:00:00Z)
END=$(date -u +%Y-%m-%dT%H:00:00Z)
R1=${R1:-25}; R2=${R2:-15}; R3=${R3:-10}; NM=${NM:-5}
SENSORS=1000; EPD=2000
NAME="edr-demo-${SEED}"
STATE="/tmp/${NAME}.env"

# The one constraint that bites (RUNBOOK §0): Kafka retention is 30 min, so
# ingest must be up BEFORE we produce, or the events silently vanish.
HEALTH=$(kubectl -n primary get flinkdeployment kafka-to-iceberg \
  -o jsonpath='{.status.jobManagerDeploymentStatus}/{.status.jobStatus.state}')
if [ "$HEALTH" != "READY/RUNNING" ]; then
  echo "ABORT: ingest is $HEALTH, not READY/RUNNING — events would be lost" >&2
  exit 1
fi

echo "seed=$SEED window=$START..$END planting r0001=$R1 r0002=$R2 r0003=$R3 near-misses=${NM}x7"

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
            - --mode=backfill
            - --seed=${SEED}
            - --customers=5
            - --sensors=${SENSORS}
            - --events-per-sensor-per-day=${EPD}
            - --event-time-start=${START}
            - --event-time-end=${END}
            - --planted-r0001=${R1}
            - --planted-r0002=${R2}
            - --planted-r0003=${R3}
            - --near-misses=${NM}
            - --compression=lz4
            - --threads=4
            - --topic=edr-events
            - --bootstrap-servers=talos-demos-kafka-bootstrap.primary.svc.cluster.local:9092
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}}
          resources: {requests: {cpu: "1", memory: 1Gi}, limits: {memory: 2Gi}}
EOF

kubectl -n primary wait --for=condition=Ready pod -l "job-name=${NAME}" --timeout=120s >/dev/null
kubectl -n primary logs -f "job/${NAME}"

cat > "$STATE" <<EOF
SEED=$SEED
START=$START
END=$END
R1=$R1
R2=$R2
R3=$R3
NM=$NM
SENSORS=$SENSORS
EPD=$EPD
EOF
echo
echo "state saved: $STATE"
echo "next: run detection for today (RUNBOOK §5, run_detect $(date -u +%F)), then:"
echo "      tools/demo-verify.sh $STATE"
