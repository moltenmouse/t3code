#!/usr/bin/env bash
# Weekly (or on demand) sync of the Aiva patch queue onto upstream main (AIV-870). Run by an Aiva session on a build
# box, never on GitHub CI (CI is for publishing only). It never moves `aiva`, releases or deploys anything.
#
#   .aiva/scripts/sync-upstream.sh [upstream ref, default upstream/main]
#
# 1. Fetches upstream and rebases the queue (`aiva`, one commit per patch on upstream main) onto it as
#    `aiva-sync-<yyyymmdd>`. A conflict stops the sync and names each patch commit that conflicts and its files:
#    resolve them (keeping each fix in its own patch's commit), then run it again with SYNC_CONTINUE=1.
# 2. Checks: install, typecheck and lint (`effect-tsgo vp check`), AIVA_PATCHES.md against the code
#    (check-patches.mjs), the patches' tests (apps/server/src/aiva), the server suites the patches hook into, and
#    the provider packages. The agent context budget test says when the patches' MCP tool fields need a new number.
# 3. Writes the result to .aiva/sync/<date>.md: upstream's range, new upstream MCP tools (for the sidecar's hidden
#    list), new [NBR] commits (wire changes for aiva-core's readers), settings whose defaults changed, and each check.
#
# Afterwards (the session, by hand): build the CLI archive (aiva-release's steps), run aiva-core's end-to-end tests
# on a throwaway t3 (hub/tests: the hub-free set and the HUB_ENV set) and the opening/streaming benchmarks against the
# current release, push the branch, and send the report. James decides on promoting it to `aiva` and releasing.
set -euo pipefail
cd "${AIVA_REPO_ROOT:-$(git rev-parse --show-toplevel)}"
if [ -n "${TMPDIR:-}" ] && [ "${#TMPDIR}" -gt 60 ]; then export TMPDIR=/tmp; fi
ref="${1:-upstream/main}"
day="$(date -u +%Y%m%d)"
branch="aiva-sync-$day"
report=".aiva/sync/$day.md"
git remote get-url upstream >/dev/null 2>&1 || git remote add upstream https://github.com/pingdotgg/t3code.git
git fetch -q upstream main
git fetch -q origin aiva
old_base="$(git merge-base origin/aiva "$ref")"
if [ "${SYNC_CONTINUE:-0}" != 1 ]; then
  git switch -q -C "$branch" origin/aiva
  if ! git rebase -q --onto "$ref" "$old_base" "$branch"; then
    echo "Conflicts replaying $(git log -1 --format='%h %s' REBASE_HEAD 2>/dev/null || echo 'a patch'):"
    git diff --name-only --diff-filter=U | sed 's/^/  /'
    echo "Resolve, git rebase --continue, then: SYNC_CONTINUE=1 $0 $ref"
    exit 2
  fi
fi
mkdir -p .aiva/sync
vp=node_modules/.bin/vp
COREPACK_ENABLE_DOWNLOAD_PROMPT=0 corepack pnpm install --frozen-lockfile >/dev/null
status=0
run() { local name="$1"; shift; if "$@" >".aiva/sync/$day-$name.log" 2>&1; then echo "- $name: passed" >>"$report.checks"; else echo "- $name: FAILED (.aiva/sync/$day-$name.log)" >>"$report.checks"; status=1; fi; }
: >"$report.checks"
run check node_modules/.bin/effect-tsgo "$vp" check --no-fmt --quiet
run ledger node .aiva/scripts/check-patches.mjs
run patch-tests "$vp" test run apps/server/src/aiva
run server-tests bash -c "cd apps/server && ../../node_modules/.bin/vp test run src/orchestration-v2 src/provider src/mcp src/usage src/workspace src/scheduledTasks src/vcs src/persistence src/relay src/peer"
for p in provider-core provider-acp provider-opencode provider-cursor client-runtime contracts; do
  run "pkg-$p" "$vp" test run --config vite.config.ts --dir "packages/$p"
done
tools() { git grep -h -oE 'Tool\.make\([[:space:]]*"[a-z][a-z0-9_]+"' "$1" -- apps/server/src/mcp | sed 's/.*"\(.*\)"/\1/' | sort -u; }
{
  echo "# Upstream sync $day"
  echo
  echo "Branch \`$branch\`: the patch queue on \`$(git rev-parse --short "$ref")\` ($(git log -1 --format=%cs "$ref")), $(git rev-list --count "$old_base..$ref") upstream commits since the last base \`$(git rev-parse --short "$old_base")\`."
  echo
  echo "## Checks"; cat "$report.checks"
  echo
  echo "## For aiva-core"
  echo "- New t3 agent tools (hide them in the sidecar's HIDDEN_T3_TOOLS or leave them): $(comm -13 <(tools "$old_base") <(tools "$ref") | tr '\n' ' ')"
  echo "- [NBR] wire changes upstream marks:"; git log --format='  - %h %s' "$old_base..$ref" | grep -F '[NBR]' || echo "  - none"
  echo "- Settings defaults changed:"; git diff "$old_base" "$ref" -- packages/contracts/src/settings.ts | grep -E '^[-+].*withDecodingDefault' | sed 's/^/  /' || echo "  - none"
} >"$report"
rm -f "$report.checks"
echo "Report: $report"
exit "$status"
