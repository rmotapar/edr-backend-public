#!/usr/bin/env bash
# The proof half of the demo: regenerate the injected run's manifest locally
# (same seed + pinned window => byte-identical ground truth, no file ever leaves
# the cluster) and compare it against edr.detections. See RUNBOOK §10.
#
# The comparison is SCOPED to the manifest's carrier sensors: the live table
# also holds the steady-state corpus's detections, which are not spurious just
# because this demo didn't plant them.
set -euo pipefail
STATE=${1:?usage: demo-verify.sh /tmp/edr-demo-<seed>.env}
# shellcheck disable=SC1090
source "$STATE"

JAR="$(dirname "$0")/../generator/build/libs/generator-all.jar"
[ -f "$JAR" ] || { echo "generator-all.jar missing — run: ./gradlew :generator:shadowJar" >&2; exit 1; }

MANIFEST="/tmp/edr-demo-${SEED}-manifest.json"
java -jar "$JAR" --mode=backfill --seed="$SEED" \
  --customers=5 --sensors="$SENSORS" --events-per-sensor-per-day="$EPD" \
  --event-time-start="$START" --event-time-end="$END" \
  --planted-r0001="$R1" --planted-r0002="$R2" --planted-r0003="$R3" \
  --near-misses="$NM" --threads=4 --dry-run --manifest-out="$MANIFEST" >/dev/null

python3 - "$MANIFEST" <<'PY'
import json, ssl, sys, time, urllib.request
from collections import Counter

planted = {(d['rule_id'], d['sensor_id'], d['anchor_event_id'])
           for d in json.load(open(sys.argv[1]))['detections']}
carriers = {p[1] for p in planted}

ctx = ssl.create_default_context()
def q(sql):
    r = json.load(urllib.request.urlopen(urllib.request.Request(
        'https://trino.lakehouse.example.com/v1/statement',
        data=sql.encode(), headers={'X-Trino-User': 'demo'}), context=ctx))
    rows = []
    while True:
        rows += r.get('data', [])
        if r.get('error'): raise SystemExit('trino: ' + r['error'].get('message', ''))
        if not r.get('nextUri'): return rows
        time.sleep(0.3)
        r = json.load(urllib.request.urlopen(urllib.request.Request(
            r['nextUri'], headers={'X-Trino-User': 'demo'}), context=ctx))

found = {tuple(r) for r in q('SELECT rule_id, sensor_id, anchor_event_id FROM iceberg.edr.detections')
         if r[1] in carriers}

missed, spurious = planted - found, found - planted
by_rule = Counter(p[0] for p in planted)
print(f"planted {len(planted)} ({', '.join(f'{r}={n}' for r, n in sorted(by_rule.items()))})")
print(f"found on carrier sensors: {len(found)} | missed: {len(missed)} | spurious: {len(spurious)}")
for t in sorted(missed):   print('  MISSED  ', *t)
for t in sorted(spurious): print('  SPURIOUS', *t)
print('EXACT MATCH' if not missed and not spurious else 'MISMATCH')
sys.exit(0 if not missed and not spurious else 1)
PY
