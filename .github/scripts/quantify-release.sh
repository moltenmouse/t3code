#!/usr/bin/env bash
# Records a published release in its Quantify release pipeline (AIV-707), as old Aiva's
# quantify-dev-release.sh did: one POST to Quantify's release ingest with the commit, a name and a
# version. Quantify links the tickets from the merged pull requests itself.
#
#   QUANTIFY_KEY       the pipeline's key (a repository secret). Unset: skipped with a notice.
#   QUANTIFY_NAME      e.g. "Aiva Sidecar 0.9.115" (at most 200 characters)
#   QUANTIFY_VERSION   e.g. 0.9.115 (at most 100 characters, unique in the pipeline)
#   QUANTIFY_COMMIT    the full 40-hex commit (default: GITHUB_SHA)
#   QUANTIFY_IDEMPOTENCY_KEY   default: the name and the commit, so a re-run replays
#   QUANTIFY_URL       default: https://api.quantify.team/api/v1/release-ingest/sync
#   QUANTIFY_RETRY_DELAY_SECONDS   default 10
#
# 201 is a new release; 200 a replay or the release Quantify already had: both are success.
# 503, 429, 502, 504 and network errors are retried twice with the same key and body; 401, 409
# and 422 aren't. A failure is a warning, never a failed publish: this always exits 0.
# The key reaches curl on stdin, never its command line, and nothing here prints it.
set +x
set -uo pipefail

summary="${GITHUB_STEP_SUMMARY:-/dev/null}"

note() { echo "::notice::$1"; echo "Quantify: $1" >> "$summary"; }
warn() { echo "::warning::$1"; echo "Quantify: $1" >> "$summary"; exit 0; }

# JSON string, for the few characters a name or version may hold.
json_string() {
  local s="$1"
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  printf '"%s"' "$s"
}

if [ -z "${QUANTIFY_KEY:-}" ]; then
  note "no pipeline key (repository secret) set, so ${QUANTIFY_NAME:-this release} isn't recorded."
  exit 0
fi
url="${QUANTIFY_URL:-https://api.quantify.team/api/v1/release-ingest/sync}"
name="${QUANTIFY_NAME:-}"
version="${QUANTIFY_VERSION:-}"
sha="${QUANTIFY_COMMIT:-${GITHUB_SHA:-}}"
sha="$(printf '%s' "$sha" | tr '[:upper:]' '[:lower:]')"
[[ "$sha" =~ ^[0-9a-f]{40}$ ]] || warn "the commit '${sha:0:60}' isn't a full 40-character SHA; not recorded."
[ -n "$name" ] && [ "${#name}" -le 200 ] || warn "the release name is empty or over 200 characters; not recorded."
[ -n "$version" ] && [ "${#version}" -le 100 ] || warn "the version is empty or over 100 characters; not recorded."
if [[ "$name$version" =~ [[:cntrl:]] ]]; then warn "the name or version has control characters; not recorded."; fi
idem="${QUANTIFY_IDEMPOTENCY_KEY:-}"
if [ -z "$idem" ]; then
  idem="$(printf '%s' "$name" | tr '[:upper:]' '[:lower:]' | tr -c 'a-z0-9.' '-')-${sha:0:12}"
fi
delay="${QUANTIFY_RETRY_DELAY_SECONDS:-10}"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
body="$work/body.json"
printf '{"commitSha":"%s","name":%s,"version":%s}' "$sha" "$(json_string "$name")" "$(json_string "$version")" > "$body"
echo "Recording in Quantify: $(cat "$body") (idempotency key $idem)"

attempt=0
max_retries=2
while :; do
  attempt=$((attempt + 1))
  curl_exit=0
  status="$(curl --silent --show-error --connect-timeout 10 --max-time 120 \
    --header @- \
    --header "Idempotency-Key: $idem" \
    --header 'Content-Type: application/json' \
    --data-binary @"$body" \
    --dump-header "$work/headers" --output "$work/response" --write-out '%{http_code}' \
    "$url" <<<"Authorization: Bearer $QUANTIFY_KEY")" || curl_exit=$?
  retry=""
  case "$curl_exit" in
    0) case "$status" in 429 | 502 | 503 | 504) retry="HTTP $status" ;; esac ;;
    5 | 6 | 7 | 18 | 28 | 35 | 52 | 55 | 56) retry="a network error (curl exit $curl_exit)" ;;
  esac
  if [ -z "$retry" ] || [ "$attempt" -gt "$max_retries" ]; then
    break
  fi
  # Retry-After in seconds, if it's a small number; else the default.
  wait_for="$(grep -i '^retry-after:' "$work/headers" 2>/dev/null | tail -n 1 | tr -dc '0-9')"
  if [ -z "$wait_for" ] || [ "${#wait_for}" -gt 3 ] || [ "$wait_for" -gt 120 ]; then wait_for="$delay"; fi
  echo "Quantify attempt $attempt got $retry; retrying in $wait_for s"
  sleep "$wait_for"
done

# Only named fields of the answer, never the raw body.
field() { sed -n "s/.*\"$1\"[[:space:]]*:[[:space:]]*\"\{0,1\}\([^\",}]*\).*/\1/p" "$work/response" 2>/dev/null | head -n 1; }

if [ "$curl_exit" -eq 0 ] && { [ "$status" = 200 ] || [ "$status" = 201 ]; }; then
  what="created"
  [ "$status" = 200 ] && what="already recorded (replay or existing release)"
  note "recorded $name: $what, release $(field releaseId) (HTTP $status, $attempt attempt(s))."
  exit 0
fi
detail="$(field detail)"
[ -n "$detail" ] || detail="$(field title)"
case "$curl_exit:$status" in
  0:401) warn "the pipeline key was refused (HTTP 401): wrong, revoked or inactive. $name isn't recorded; replace the secret and re-run this job." ;;
  0:409) warn "Quantify refused $name (HTTP 409, $(field code)): the version or idempotency key conflicts with another release. ${detail:0:300}" ;;
  0:422) warn "Quantify couldn't record $name (HTTP 422). ${detail:0:300}" ;;
  0:*) warn "Quantify answered HTTP $status after $attempt attempt(s); $name isn't recorded. ${detail:0:300}" ;;
  *) warn "couldn't reach Quantify after $attempt attempt(s) (curl exit $curl_exit); $name isn't recorded." ;;
esac
