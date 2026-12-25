/**
 * P54 (AIV-997): a parent's records of its sub-sessions' tasks. A lead session has thousands, many of one turn, so
 * opening it sends only those it shows and those at work.
 */
import type { OrchestrationV2TurnItem } from "@t3tools/contracts";

import { loadAivaSettings } from "./settings.ts";

const enabledNow = () => loadAivaSettings() !== null;

/**
 * The tasks a snapshot's rows name: a sub-session's own row, and a report's tasks. `undefined`: send every task of the
 * runs those rows belong to, as upstream does.
 */
export function aivaNamedTasks(
  items: ReadonlyArray<OrchestrationV2TurnItem>,
  enabled: boolean = enabledNow(),
): ReadonlyArray<string> | undefined {
  if (!enabled) return undefined;
  return items.flatMap((item) =>
    item.type === "subagent"
      ? [item.subagentId]
      : item.type === "notification" && item.source.kind === "delegated_task"
        ? item.source.taskIds
        : [],
  );
}
