/**
 * P50 (AIV-899): a thread Aiva tags `access:ask` runs read-only in any runtime mode: a read-only sandbox and no
 * approvals. Aiva's own MCP servers stay pre-approved there; the sidecar refuses what a level doesn't allow.
 * Off without aiva.json.
 */
import { loadAivaSettings, type AivaSettings } from "./settings.ts";

/** The tag the sidecar puts on a thread answering someone whose level is Ask. */
const AIVA_ASK_TAG = "access:ask";

/** Whether a thread with these tags runs read-only. */
export const aivaAskOnly = (
  tags: ReadonlyArray<string> | undefined,
  enabled: boolean = loadAivaSettings() !== null,
): boolean => enabled && (tags ?? []).includes(AIVA_ASK_TAG);

/** What an Ask thread's runtime policy gets: a read-only sandbox, and nothing ever asked of a person. */
export const AIVA_ASK_POLICY = {
  approvalPolicy: "never",
  // Reading anywhere (Claude's read-only tools are allowed, not just offered); writing nowhere, no network.
  sandboxPolicy: { type: "readOnly", access: { type: "fullAccess" }, networkAccess: false },
} as const;

/** Claude's allow rules for Aiva's own MCP servers (`mcp__<name>`), pre-approved in a read-only sandbox. */
export const aivaServerAllowRules = (
  settings: AivaSettings | null = loadAivaSettings(),
): ReadonlyArray<string> =>
  settings === null ? [] : Object.keys(settings.mcpServers).map((name) => `mcp__${name}`);
