#!/usr/bin/env bash
# Runs the Aiva patch tests (apps/server/src/aiva), or only the files whose names contain a filter.
# Args: [filter…]
set -euo pipefail
cd "${AIVA_REPO_ROOT:-$(git rev-parse --show-toplevel)}"
# vp makes a unix socket under TMPDIR, and an agent's scratch TMPDIR can be longer than a socket path may be.
if [ -n "${TMPDIR:-}" ] && [ "${#TMPDIR}" -gt 60 ]; then export TMPDIR=/tmp; fi
# A fresh checkout gets the lockfile's packages first, after t3's own worktree setup if that is still running.
while [ -f .t3/setup-running ] && kill -0 "$(cat .t3/setup-running)" 2>/dev/null; do sleep 5; done
if [ ! -x node_modules/.bin/vp ]; then
  echo "Installing the workspace's packages (corepack pnpm install --frozen-lockfile)…"
  COREPACK_ENABLE_DOWNLOAD_PROMPT=0 corepack pnpm install --frozen-lockfile
fi
vp=node_modules/.bin/vp
# Each filter is a file name within apps/server/src/aiva (`approvals`, `purge.test`).
paths=(apps/server/src/aiva)
if [ "$#" -gt 0 ]; then paths=("${@/#/apps/server/src/aiva/}"); fi
exec "$vp" test run "${paths[@]}"
