#!/usr/bin/env bash
# Builds the server bundle with the web app in it (apps/server/dist), what `t3 start` runs; publishes nothing.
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
# The t3 package's build task: the web app's build, then tsdown, then dist/client from the web app.
"$vp" run --filter t3 build
ls -l apps/server/dist/bin.mjs apps/server/dist/client/index.html
du -sh apps/server/dist
