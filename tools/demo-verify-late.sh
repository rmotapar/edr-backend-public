#!/usr/bin/env bash
# The proof half of the late-arrival demo: regenerate the injected run's answer key
# locally from the seed (same seed + same pinned window => byte-identical ground truth,
# and no file ever leaves the cluster to be compared against itself), then check it
# against edr.detections.
#
# Three claims are checked, not one:
#   1. every planted chain was detected                       — recall, scoped to carriers
#   2. nothing else fired on those sensors                    — precision
#   3. every row was written AFTER the injection              — these are new rows, not
#      a previous run's that happened to match. Without this the demo proves nothing: a
#      reused seed replants identities the table already owns, idempotency correctly
#      suppresses all of them, and "50 found" would be 50 rows from last week.
#
# Scoped to the carrier sensors, as tools/demo-verify.sh is: the live table also holds
# the steady corpus's detections, which are not spurious just because this demo did not
# plant them.
set -euo pipefail
STATE=${1:?usage: demo-verify-late.sh /tmp/edr-late-<seed>.env}
# shellcheck disable=SC1090
source "$STATE"

HERE=$(cd "$(dirname "$0")" && pwd)
JAR="$HERE/../generator/build/libs/generator-all.jar"
[ -f "$JAR" ] || { echo "generator-all.jar missing — run: ./gradlew :generator:shadowJar" >&2; exit 1; }

MANIFEST="/tmp/edr-late-${SEED}-manifest.json"
java -jar "$JAR" --mode=backfill --seed="$SEED" \
  --customers="$CUSTOMERS" --sensors="$SENSORS" --events-per-sensor-per-day="$EPD" \
  --event-time-start="$START" --event-time-end="$END" \
  --planted-r0001="$R1" --planted-r0002="$R2" --planted-r0003="$R3" \
  --near-misses="$NM" --threads=1 --dry-run --manifest-out="$MANIFEST" >/dev/null

python3 - "$MANIFEST" "$HERE" "$REPORT_DATE" "$INJECTED_AT" <<'PY'
import json
import sys
from collections import Counter
from datetime import datetime, timezone

manifest_path, tools_dir, report_date, injected_at = sys.argv[1:5]
# The demo's preflight greps `git status --short` for a clean tree, and an import that
# drops tools/__pycache__/ there mid-demo reads as an uncommitted change.
sys.dont_write_bytecode = True
sys.path.insert(0, tools_dir)
from trino_query import query  # noqa: E402  — path is set one line up, on purpose

manifest = json.load(open(manifest_path))
planted = {(d['rule_id'], d['sensor_id'], d['anchor_event_id']) for d in manifest['detections']}
# near-miss carriers belong in the scope too: a rule firing on one of them is the
# precision failure this corpus exists to catch, and it would otherwise go unseen
carriers = {p[1] for p in planted} | {n['sensor_id'] for n in manifest['near_misses']}
injected = datetime.strptime(injected_at, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)

sensor_list = ', '.join("'%s'" % s for s in sorted(carriers))
rows = query("""
    SELECT rule_id, sensor_id, anchor_event_id, customer_id,
           cast(report_date AS varchar), cast(detected_at AS varchar)
    FROM iceberg.edr.detections
    WHERE sensor_id IN (%s)
""" % sensor_list)

found = {(r[0], r[1], r[2]) for r in rows}
missed, spurious = planted - found, found - planted

by_rule = Counter(p[0] for p in planted)
print('planted %d (%s) on %d carrier sensors'
      % (len(planted), ', '.join('%s=%d' % kv for kv in sorted(by_rule.items())), len(carriers)))
print('found   %d | missed: %d | spurious: %d' % (len(found), len(missed), len(spurious)))


def show(label, triples, limit=10):
    """Truncated, because a run that found nothing at all would otherwise bury the
    diagnosis under 50 uuids nobody can read from the back of a room."""
    for t in sorted(triples)[:limit]:
        print('  %s' % label, *t)
    if len(triples) > limit:
        print('  ... and %d more' % (len(triples) - limit))


show('MISSED  ', missed)
show('SPURIOUS', spurious)

customers = sorted({r[3] for r in rows})
print('customer_id: %s' % (', '.join(customers) or '(none — nothing detected on these sensors yet)'))

filed = Counter(r[4] for r in rows)
print('filed under report_date: %s'
      % (', '.join('%s=%d' % kv for kv in sorted(filed.items())) or '(nothing)'))
wrong_day = {d for d in filed if d != report_date}
if wrong_day:
    print('  NOTE: a run for %s also covers day %s (the 48h lookback), and whichever run'
          % (', '.join(sorted(wrong_day)), report_date))
    print('        fires first owns the rows. Trigger the demo run with an explicit report_date.')

# detected_at is the only thing that separates "the run just wrote these" from "they were
# already there"; run_id is detect-<report_date> and repeats across re-runs of a day.
stale = [r for r in rows if (r[0], r[1], r[2]) in planted
         and datetime.strptime(r[5][:19], '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc) < injected]
if stale:
    print('  %d row(s) predate the injection at %s — a reused seed replanted identities the'
          % (len(stale), injected_at))
    print('  table already owned, and idempotency suppressed the new copies.')

print()
print('edr.rule_runs for %s (most recent first):' % report_date)
runs = query("""
    SELECT cast(finished_at AS varchar), status, events_scanned, detections_written,
           detections_deduped, ruleset_version
    FROM iceberg.edr.rule_runs WHERE report_date = DATE '%s'
    ORDER BY started_at DESC LIMIT 5
""" % report_date)
print('  %-27s %-8s %14s %10s %9s  %s'
      % ('finished_at', 'status', 'events_scanned', 'written', 'deduped', 'ruleset'))
for r in runs:
    print('  %-27s %-8s %14s %10s %9s  %s' % tuple('' if v is None else v for v in r))

ok = not missed and not spurious and not stale and len(planted) > 0
print()
print('EXACT MATCH' if ok else 'MISMATCH')
sys.exit(0 if ok else 1)
PY
