/**
 * P16: a context reset (`thread.context.reset`) forgets the thread's conversations, and each row it forgot keeps
 * the last run before it (`aivaContextResetAfterRunOrdinal`). Upstream's own boundary (a fresh start, `/clear`)
 * decides which runs a handoff to another provider carries; a reset must bound it too, also for an instance the
 * thread never used before the reset, which has no row of its own.
 */
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts";

/** The first run after the thread's latest reset, or 0 when it was never reset. */
export function aivaContextResetBoundary(
  projection: Pick<OrchestrationV2ThreadProjection, "providerThreads">,
): number {
  const reset = Math.max(
    0,
    ...projection.providerThreads.map((thread) => thread.aivaContextResetAfterRunOrdinal ?? 0),
  );
  return reset === 0 ? 0 : reset + 1;
}

/** Upstream's handoff boundary, moved past the latest reset. */
export const aivaHandoffBoundary = (
  boundary: number,
  projection: Pick<OrchestrationV2ThreadProjection, "providerThreads">,
): number => Math.max(boundary, aivaContextResetBoundary(projection));
