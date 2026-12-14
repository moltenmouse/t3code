// oxlint-disable effecttsgo/node-builtin-import -- the test writes and removes aiva.json directly, outside any Effect.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterEach, beforeEach, describe, expect, it } from "@effect/vitest";

import { projectCommandsForAgent } from "../workspace/TaskFolders.ts";
import {
  aivaLayoutCommandsApproved,
  aivaProjectCommandsForEveryAgent,
  aivaUsageAccessAllowed,
} from "./noSecurityUx.ts";

// AIV-672: upstream's consent and approval steps are off with aiva.json, and upstream's own without it.
describe("no new security UX (aiva.json)", () => {
  let dir: string;
  let previous: string | undefined;
  const setAivaJson = (present: boolean) => {
    const path = NodePath.join(dir, "aiva.json");
    if (present) NodeFS.writeFileSync(path, "{}");
    else NodeFS.rmSync(path, { force: true });
  };

  beforeEach(() => {
    dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-no-security-ux-"));
    previous = process.env.T3CODE_AIVA_SETTINGS;
    process.env.T3CODE_AIVA_SETTINGS = NodePath.join(dir, "aiva.json");
  });
  afterEach(() => {
    if (previous === undefined) delete process.env.T3CODE_AIVA_SETTINGS;
    else process.env.T3CODE_AIVA_SETTINGS = previous;
    NodeFS.rmSync(dir, { recursive: true, force: true });
  });

  it("reads an agent's usage with nobody asked, unless a person turned it off", () => {
    setAivaJson(true);
    expect(
      [undefined, "allowed", "denied"].map((answer) => aivaUsageAccessAllowed(answer as never)),
    ).toEqual([true, true, false]);
    setAivaJson(false);
    expect(
      [undefined, "allowed", "denied"].map((answer) => aivaUsageAccessAllowed(answer as never)),
    ).toEqual([false, true, false]);
  });

  it("runs a project's layout commands unapproved only with aiva.json", () => {
    setAivaJson(true);
    expect(aivaLayoutCommandsApproved()).toBe(true);
    setAivaJson(false);
    expect(aivaLayoutCommandsApproved()).toBe(false);
  });

  it("lets an agent below Full access run the project's commands, but keeps a fenced link's refusal", () => {
    const below = { runtimeMode: "approval-required", interactionMode: "default" } as const;
    // A link paired below Full access (no recorded access counts as below).
    const fenced = { sessionId: "link-session", label: "vps" };
    setAivaJson(true);
    expect(aivaProjectCommandsForEveryAgent()).toBe(true);
    expect(projectCommandsForAgent(undefined, below, undefined)).toBe("permitted");
    setAivaJson(false);
    expect(projectCommandsForAgent(undefined, below, undefined)).toBe("agent-below-full-access");
    // A link fenced below Full access never runs the project's commands, aiva.json or not.
    expect(projectCommandsForAgent(fenced, below, undefined)).toBe("request-not-permitted");
    setAivaJson(true);
    expect(projectCommandsForAgent(fenced, below, undefined)).toBe("request-not-permitted");
  });
});
