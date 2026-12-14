#!/usr/bin/env bash
# Typechecks every package and lints the whole repo (lint warnings don't fail it).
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
status=0
echo "== lint"
"$vp" lint --report-unused-disable-directives || status=1
echo "== typecheck"
"$vp" run -r --concurrency-limit 4 typecheck || status=1
if [ "$status" -eq 0 ]; then echo "Typecheck and lint passed."; else echo "Typecheck or lint failed (see above)." >&2; fi
exit "$status"
