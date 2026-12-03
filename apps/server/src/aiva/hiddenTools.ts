/**
 * P41: t3 tools `aiva.json` hides, where no provider deny list reaches (tool_search, tool_call, an agent's tool
 * list). Calls by name stay open: the sidecar calls some of them as the thread (delegate_task, t3_thread_send).
 */
import { type AivaSettings, loadAivaSettings } from "./settings.ts";

export function aivaHiddenTool(
  name: string,
  settings: AivaSettings | null = loadAivaSettings(),
): boolean {
  return settings?.disabledTools.includes(name) === true;
}
