import { describe, expect, it } from "@effect/vitest";
import * as Cause from "effect/Cause";

import { failedForMissingCredential, makeMissingCredentialBackoff } from "./missingCredential.ts";

describe("missing credential back-off", () => {
  it("recognises a credential error however deep the provider wrapped it", () => {
    const missing = {
      _tag: "SourceControlProviderError",
      cause: { _tag: "GitHubFailure", cause: { _tag: "GitHubCliMissingError" } },
    };
    const signedOut = {
      _tag: "SourceControlProviderError",
      cause: { _tag: "GitHubNotSignedInError" },
    };
    const rateLimited = {
      _tag: "SourceControlProviderError",
      cause: { _tag: "GitHubApiRateLimitError" },
    };
    expect(failedForMissingCredential(Cause.fail(missing))).toBe(true);
    expect(failedForMissingCredential(Cause.fail(signedOut))).toBe(true);
    expect(failedForMissingCredential(Cause.fail(rateLimited))).toBe(false);
    expect(failedForMissingCredential(Cause.die(missing))).toBe(false);
  });

  it("doubles to half an hour, counts concurrent failures once and ends when a lookup works", () => {
    const backoff = makeMissingCredentialBackoff();
    expect(backoff.holds(0)).toBe(false);
    backoff.failed(0);
    backoff.failed(10);
    expect(backoff.holds(59_999)).toBe(true);
    expect(backoff.holds(60_000)).toBe(false);
    backoff.failed(60_000);
    expect(backoff.holds(60_000 + 119_999)).toBe(true);
    expect(backoff.holds(60_000 + 120_000)).toBe(false);
    for (let at = 200_000, i = 0; i < 10; i++, at += 31 * 60_000) backoff.failed(at);
    const last = 200_000 + 9 * 31 * 60_000;
    expect(backoff.holds(last + 30 * 60_000 - 1)).toBe(true);
    expect(backoff.holds(last + 30 * 60_000)).toBe(false);
    backoff.worked();
    expect(backoff.holds(last)).toBe(false);
  });
});
