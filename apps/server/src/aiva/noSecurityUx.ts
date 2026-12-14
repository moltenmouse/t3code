/**
 * AIV-672: upstream's consent and approval steps that would change how Aiva works for people, off with `aiva.json`.
 * Aiva's sessions, account pool and usage counting run with nobody at t3's own apps to answer a prompt, so each step
 * keeps what t3 did before it arrived. Without `aiva.json` every check is upstream's.
 */
import { type ProviderUsageAccess, providerUsageAccessAllowed } from "@t3tools/contracts";

import { loadAivaSettings } from "./settings.ts";

const aivaPresent = () => loadAivaSettings() !== null;

/**
 * Whether t3 may read an agent's usage history and sign-in. Upstream reads nothing until a person answers for each
 * agent; with `aiva.json` an unanswered agent counts as allowed, and a person can still turn one off.
 */
export const aivaUsageAccessAllowed = (
  usageAccess: ProviderUsageAccess | undefined,
  enabled: boolean = aivaPresent(),
): boolean => (enabled ? providerUsageAccessAllowed(usageAccess) : usageAccess === "allowed");

/** With `aiva.json`, a project's worktree layout commands run without a person approving their text. */
export const aivaLayoutCommandsApproved = (enabled: boolean = aivaPresent()): boolean => enabled;

/**
 * With `aiva.json`, an agent's thread mode doesn't hold a project's setup and layout commands (or a push's hooks) for
 * a person. Links paired below Full access keep their fence.
 */
export const aivaProjectCommandsForEveryAgent = (enabled: boolean = aivaPresent()): boolean =>
  enabled;
