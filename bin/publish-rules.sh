#!/usr/bin/env bash
#
# Publish the rule registry to object storage, so that adding a detection rule is a
# config merge and never an image build (requirement F7).
#
# The ruleset id is `git rev-parse HEAD:rules` — git's own tree hash for the directory.
# It changes if and only if a rule changes, it is identical on every machine, and it
# names a commit someone reviewed. A tarball digest would do none of that: plain `tar`
# embeds mtimes and directory order, so the same rules hash differently on every run.
#
# Objects are written before the pointer, and that ordering is the whole atomicity
# argument: the pointer never names a prefix that is not fully written, so a publish
# racing a detection run is impossible rather than merely unlikely.
#
#   ./bin/publish-rules.sh              # publish HEAD's rules/, move the enforce pointer
#   ./bin/publish-rules.sh --dry-run    # print what would happen, touch nothing
#
set -euo pipefail

ALIAS="${RULES_MC_ALIAS:-edrminio}"
BUCKET="${RULES_BUCKET:-edr-rules}"
POINTER="${RULES_POINTER:-enforce}"
DRY_RUN=0
[[ "${1:-}" == "--dry-run" ]] && DRY_RUN=1

cd "$(dirname "$0")/.."

# Uncommitted rules are not a ruleset: the id would name a tree that exists nowhere but
# this laptop, and `rule_runs.ruleset_version` would point at something unreviewable.
if ! git diff --quiet HEAD -- rules/ || [[ -n "$(git ls-files --others --exclude-standard rules/)" ]]; then
    echo "error: rules/ has uncommitted changes — commit them first." >&2
    git status --short -- rules/ >&2
    exit 1
fi

SHA="$(git rev-parse HEAD:rules)"
DEST="$ALIAS/$BUCKET/rulesets/$SHA"
COUNT="$(git ls-tree --name-only "HEAD:rules" | grep -c '\.yaml$' || true)"

echo "ruleset  $SHA  ($COUNT rules, from $(git rev-parse --short HEAD))"
echo "target   s3://$BUCKET/rulesets/$SHA/"

if [[ $DRY_RUN == 1 ]]; then
    git ls-tree --name-only "HEAD:rules" | sed 's/^/         /'
    echo "pointer  s3://$BUCKET/pointers/$POINTER -> $SHA  (dry run, nothing written)"
    exit 0
fi

# Content-addressed, so a re-publish of an unchanged tree is a no-op by construction:
# same SHA, same prefix, same bytes. Re-uploading is cheaper than checking.
while IFS= read -r f; do
    [[ "$f" == *.yaml ]] || continue
    # >/dev/null because `mc pipe --quiet` still prints a byte-count line, and this
    # script is read aloud during the demo — one line per rule, not two.
    git show "HEAD:rules/$f" | mc pipe --quiet "$DEST/$f" >/dev/null
    echo "  put    $f"
done < <(git ls-tree --name-only "HEAD:rules")

# Last, and only now: the one mutable reference in the system. Until this line lands,
# the new ruleset is fully present but no run can see it.
printf '%s\n' "$SHA" | mc pipe --quiet "$ALIAS/$BUCKET/pointers/$POINTER" >/dev/null
echo "pointer  s3://$BUCKET/pointers/$POINTER -> $SHA"
echo
echo "The next detection run resolves this pointer at start. No image build, no restart."
