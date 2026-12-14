import { describe, expect, it } from "@effect/vitest";

import { aivaAntigravityFamily } from "./antigravityLimitLabels.ts";

// AIV-672 review: `agy usage` names its groups "Gemini Models", "Claude and GPT models"; Aiva's Limits cards keep
// the names they showed for these buckets before.
describe("Antigravity limit families", () => {
  it("names each bucket as Aiva did before, whatever agy calls its group", () => {
    expect(
      [
        ["gemini-5h", "Gemini Models"],
        ["gemini-weekly", "Gemini Models"],
        ["gemini-argon-weekly", "Gemini 4 Argon models"],
        ["gemini-carbon-5h", undefined],
        ["3p-5h", "Claude and GPT models"],
        ["3p-weekly", "Claude and GPT models"],
      ].map(([id, group]) => aivaAntigravityFamily(id!, group)),
    ).toEqual([
      "Gemini",
      "Gemini",
      "Gemini Argon",
      "Gemini Carbon",
      "Claude & GPT (shared)",
      "Claude & GPT (shared)",
    ]);
  });

  it("keeps agy's own group name for a bucket it never had", () => {
    expect(aivaAntigravityFamily("flash-daily", " Flash models ")).toBe("Flash models");
    expect(aivaAntigravityFamily("flash-daily", undefined)).toBe("Antigravity");
  });
});
