// P34 (Aiva): a server with no GitHub credential failed every thread's branch pull request lookup
// after each of its runs, each failure first running git for the branch's remote and head (on
// node-002 about seven a minute). Automatic lookups back off while the failures say no credential.
import * as Cause from "effect/Cause";

const MISSING_CREDENTIAL_TAGS = new Set(["GitHubCliMissingError", "GitHubNotSignedInError"]);
const BACKOFF_BASE_MS = 60_000;
const BACKOFF_MAX_MS = 30 * 60_000;

function namesMissingCredential(value: unknown, depth = 0): boolean {
  if (typeof value !== "object" || value === null || depth > 8) return false;
  const tag = (value as { readonly _tag?: unknown })._tag;
  if (typeof tag === "string" && MISSING_CREDENTIAL_TAGS.has(tag)) return true;
  return namesMissingCredential((value as { readonly cause?: unknown }).cause, depth + 1);
}

/** True when a lookup failed because the server has no credential for the forge. */
export function failedForMissingCredential(cause: Cause.Cause<unknown>): boolean {
  return cause.reasons.some(
    (reason) => Cause.isFailReason(reason) && namesMissingCredential(reason.error),
  );
}

/** Doubling back-off from a minute to half an hour; a lookup that works ends it. */
export function makeMissingCredentialBackoff() {
  let streak = 0;
  let untilMs = 0;
  return {
    holds: (nowMs: number) => nowMs < untilMs,
    failed: (nowMs: number) => {
      // Concurrent lookups fail together; they count once.
      if (nowMs < untilMs) return;
      streak += 1;
      untilMs = nowMs + Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * 2 ** (streak - 1));
    },
    worked: () => {
      streak = 0;
      untilMs = 0;
    },
  };
}
