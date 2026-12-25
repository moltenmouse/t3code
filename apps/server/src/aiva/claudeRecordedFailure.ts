/** P52: what a Claude turn had recorded of its failure when its result was lost, so that its end isn't a good one. */
import type { SDKAssistantMessage } from "@anthropic-ai/claude-agent-sdk";
import type { OrchestrationV2ProviderFailure } from "@t3tools/contracts";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";

export interface ClaudeTurnRecord {
  /** What Claude's latest own message said went wrong: `null` nothing, `undefined` it has sent none. */
  readonly latestAssistantError: SDKAssistantMessage["error"] | null | undefined;
  readonly latestAssistantText: string;
  readonly latestAssistantRateLimit: {
    readonly type: string | null;
    readonly resetAt: string | null;
  } | null;
  readonly rejectedRateLimitTypes: ReadonlySet<string>;
  readonly rateLimitResetTimes: ReadonlyMap<string, string | null>;
  readonly authenticationFailureMessage: string | undefined;
  readonly compactionFailure: { readonly message: string | undefined } | null;
}

/** The latest reset, as the turn's result would have it: unknown if any limit's is. */
const resetAt = (turn: ClaudeTurnRecord): string | null => {
  const times = [...turn.rateLimitResetTimes.values()];
  const own = turn.latestAssistantRateLimit;
  if (own !== null && own.type !== null && !turn.rateLimitResetTimes.has(own.type))
    times.push(own.resetAt);
  const known = times.filter((time) => time !== null);
  return known.length === 0 || known.length < times.length ? null : known.toSorted().at(-1)!;
};

export const claudeRecordedFailure = (
  turn: ClaudeTurnRecord,
): OrchestrationV2ProviderFailure | null => {
  // Claude calls a refused permission a failed sign-in too, and signing in can't grant it.
  if (
    turn.latestAssistantError === "authentication_failed" &&
    /\bAPI Error: 403\b/.test(turn.latestAssistantText)
  )
    return makeProviderFailure({
      class: "provider_error",
      code: "api_error_403",
      message: turn.latestAssistantText,
    });
  if (turn.latestAssistantError === "authentication_failed")
    return makeProviderFailure({
      class: "provider_error",
      code: "authentication_failed",
      message: turn.authenticationFailureMessage,
    });
  // A /compact has no message of its own. After one that went well, a limit no longer stands.
  const compaction =
    turn.latestAssistantError === undefined && turn.rejectedRateLimitTypes.size > 0
      ? turn.compactionFailure
      : null;
  if (turn.latestAssistantError !== "rate_limit" && compaction === null) return null;
  return makeProviderFailure({
    class: "usage_limit",
    code: compaction === null ? "api_error_429" : "compaction_failed",
    message:
      compaction?.message ??
      "Claude usage limit reached. Send the message again once the limit resets.",
    retryable: compaction === null ? true : null,
    resetAt: resetAt(turn),
  });
};
