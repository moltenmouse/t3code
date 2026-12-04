/**
 * P44: `thread.parent.set` moves a thread under another parent in its project, or to the top level; its sub-sessions
 * take its new root. A parent that is the thread or under it is refused. The old parent's delegated tasks for it
 * can't follow (they're records on its runs): they end there, and nobody is woken when it next finishes.
 */
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Subagent,
  ThreadId,
} from "@t3tools/contracts";

import {
  type LinkedChildLineage,
  type LinkedChildParent,
  linkedChildLineage,
} from "./linkedChild.ts";

/** The thread's lineage under `parent`, or at the top level when `parent` is null; or why it can't be. */
export const parentSetLineage = (
  thread: Pick<OrchestrationV2AppThread, "id" | "projectId">,
  parentThreadId: ThreadId | null,
  parent: LinkedChildParent | null,
): LinkedChildLineage =>
  parentThreadId === null
    ? { lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: thread.id } }
    : linkedChildLineage(parent, thread.projectId);

/** The result an old parent's task gets when its thread moves away, so it reads as ended. */
export const PARENT_SET_TASK_RESULT =
  "This sub-session was moved to another parent session, so it no longer reports here.";

const ENDED = new Set<OrchestrationV2Subagent["status"]>([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
]);

/** What the old parent still owes or waits on for a task of the moved thread. */
export const leftTask = (
  task: Pick<OrchestrationV2Subagent, "origin" | "childThreadId" | "status" | "completionDelivery">,
  childThreadId: ThreadId,
): { readonly dispose: boolean; readonly cancel: boolean } | null => {
  if (task.origin !== "app_owned" || task.childThreadId !== childThreadId) return null;
  const state = task.completionDelivery?.state;
  const dispose = state !== "acknowledged" && state !== "delivered" && state !== "disposed";
  const cancel = !ENDED.has(task.status);
  return dispose || cancel ? { dispose, cancel } : null;
};
