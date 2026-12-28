/**
 * P52: a turn whose end t3 missed is ended when Claude says it's over: its adapter hands the turn over once Claude is
 * idle (`CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS`) or starts a turn by itself. Off without aiva.json.
 */
import {
  type NodeId,
  type OrchestrationV2Run,
  type RunAttemptId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as RunExecutionService from "../orchestration-v2/RunExecutionService.ts";
import { loadAivaSettings } from "./settings.ts";

/** A turn Claude has ended, and how. */
export interface EndedTurn {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly attemptId: RunAttemptId;
  readonly rootNodeId: NodeId;
  readonly terminal: Extract<
    ProviderAdapter.ProviderAdapterV2Event,
    { readonly type: "turn.terminal" }
  >;
  /** P64: whether events its adapter sent haven't been passed on yet. */
  readonly eventsOnTheWay: () => boolean;
}

/** P64: counts what an adapter sends until t3 has finished with it, or takes no more. */
export const countEventsOnTheWay = () => {
  let count = 0;
  let over = false;
  return {
    sent: () => {
      count++;
    },
    handled: (events: "one" | "all") => {
      if (events === "all") over = true;
      else count--;
    },
    any: () => !over && count > 0,
  };
};

export interface EndedTurnsShape {
  readonly offer: (turn: EndedTurn) => Effect.Effect<void>;
  readonly take: Effect.Effect<EndedTurn>;
}

/** The default drops turns; the adapters and the worker below share the live layer. */
export class EndedTurns extends Context.Reference<EndedTurnsShape>(
  "t3/aiva/missedTurnEnd/EndedTurns",
  {
    defaultValue: () => ({ offer: () => Effect.void, take: Effect.never }),
  },
) {}

export const layerEndedTurns = Layer.effect(
  EndedTurns,
  Effect.map(Queue.unbounded<EndedTurn>(), (queue) => ({
    offer: (turn: EndedTurn) =>
      Effect.suspend(() =>
        loadAivaSettings() === null ? Effect.void : Effect.asVoid(Queue.offer(queue, turn)),
      ),
    take: Queue.take(queue),
  })),
);

/**
 * How long t3 gets to write the end itself, which it does from the same report: it's usually there within the first
 * wait. The later ones are for a t3 that's behind.
 */
const CHECKS = ["2 seconds", "5 seconds", "10 seconds", "15 seconds", "30 seconds"] as const;
const LOOK_AGAIN = "30 seconds";
/**
 * P64: how many more looks a turn gets while t3 still has its events to store: an hour. A t3 that's behind has needed 11
 * minutes, so this is only for an event that never gets through, whose turn would stay open until t3 restarts.
 */
const LOOKS_WHILE_WAITING = 120;
/** A turn that isn't stored as ended yet is left as it is, ended unless its events still wait, or ended anyway. */
type Look = "leave" | "end" | "end anyway";

type Terminal = EndedTurn["terminal"]["status"];
const isTerminal = (status: string): status is Terminal =>
  status === "completed" ||
  status === "interrupted" ||
  status === "failed" ||
  status === "cancelled";
const isOpen = (run: OrchestrationV2Run): boolean =>
  run.status === "starting" || run.status === "running";

const make = Effect.gen(function* () {
  const ids = yield* IdAllocator.IdAllocatorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const runExecution = yield* RunExecutionService.RunExecutionServiceV2;

  /** Ends the turn's run if t3 still has it open. `false`: t3 hasn't written the turn's end yet. */
  const settle = Effect.fn("aiva.missedTurnEnd.settle")(function* (
    turn: EndedTurn,
    look: Look,
    waiting: boolean,
  ) {
    const records = yield* projections.getRunProviderRecords(
      turn.threadId,
      turn.runId,
      turn.rootNodeId,
    );
    const stale = records.runs.find((candidate) => candidate.id === turn.runId);
    // The run has another turn now (a restart or a retry), or has ended.
    if (stale === undefined || !isOpen(stale) || stale.activeAttemptId !== turn.attemptId)
      return true;
    const attempt = records.attempts.find((candidate) => candidate.id === turn.attemptId);
    if (attempt === undefined) return true;
    const run = { ...stale, startedAt: stale.startedAt ?? attempt.startedAt };

    if (isTerminal(attempt.status)) {
      // The end was written and something put the run back since. Only the run itself is wrong. Its delegated
      // completion is left out, as t3 does when it ends a run, so what's stored stays.
      const { delegatedCompletion: _delegatedCompletion, ...stored } = run;
      const completedAt = attempt.completedAt ?? (yield* DateTime.now);
      const scopeId = records.nodes.find((node) => node.id === turn.rootNodeId)?.checkpointScopeId;
      // The row can be from before its checkpoint was saved. One that never was isn't taken now: the folder has moved on.
      const checkpointId =
        run.checkpointId ??
        (yield* projections.getThreadRecords(turn.threadId, ["checkpoints"])).checkpoints.find(
          (checkpoint) =>
            checkpoint.runId === run.id &&
            checkpoint.scopeId === scopeId &&
            checkpoint.ordinalWithinScope === run.ordinal,
        )?.id ??
        null;
      const written = yield* eventSink.writeIfRunCurrent({
        threadId: turn.threadId,
        runId: run.id,
        activeAttemptId: turn.attemptId,
        expectedStatus: run.status,
        events: [
          {
            id: yield* ids.allocate.event({ threadId: turn.threadId }),
            type: "run.updated",
            threadId: turn.threadId,
            runId: run.id,
            nodeId: turn.rootNodeId,
            providerInstanceId: run.providerInstanceId,
            occurredAt: yield* DateTime.now,
            payload: { ...stored, status: attempt.status, completedAt, checkpointId },
          },
        ],
        effects: [],
      });
      if (written.committed) yield* report(turn, "put back");
      return true;
    }
    const rootNode = records.nodes.find((candidate) => candidate.id === turn.rootNodeId);
    const providerThread = records.providerThreads.find(
      (candidate) => candidate.id === turn.terminal.providerThreadId,
    );
    const providerTurn = records.providerTurns.find(
      (candidate) => candidate.id === turn.terminal.providerTurnId,
    );
    // A run and its attempt start in one write, so a run at "starting" with an attempt that runs was put back to
    // before it, and t3's own end is refused. Its adapter's last events before that end are the provider turn's own
    // and, with the same time, the thread's with the work it left: with both stored, so is what the turn said.
    const refused =
      run.status === "starting" &&
      attempt.status === "running" &&
      providerTurn !== undefined &&
      providerTurn.completedAt !== null &&
      isTerminal(providerTurn.status) &&
      providerThread !== undefined &&
      DateTime.isGreaterThanOrEqualTo(providerThread.updatedAt, providerTurn.completedAt);
    if (look === "leave" && !refused) return false;
    const scopeId = rootNode?.checkpointScopeId ?? null;
    if (rootNode === undefined || providerThread === undefined || scopeId === null) return true;
    const { scope } = yield* projections.getCheckpointCaptureContext(turn.threadId, {
      runId: run.id,
      scopeId,
    });
    if (scope === undefined) return true;
    // A failure is stored as it comes in, and its reset time can be better than the one handed over here.
    const { turnItems: failures } = yield* projections.getThreadRecords(
      turn.threadId,
      ["turnItems"],
      { turnItemRunIds: [run.id], turnItemTypes: ["error"], turnItemStatuses: ["failed"] },
    );
    const failureItemPersisted = failures.some(
      (item) => item.providerTurnId === turn.terminal.providerTurnId,
    );
    // The one thing stored after those two.
    const failureMissing = turn.terminal.status === "failed" && !failureItemPersisted;
    if (look === "leave" && failureMissing) return false;
    // Ended now, the turn would be reported without what's still to be stored: its answer, or the work it left running.
    if (look === "end" && waiting) return false;
    const ended = yield* runExecution.writeMissedEnd({
      run,
      rootNode,
      attempt,
      providerThread,
      checkpointScope: scope,
      terminal: turn.terminal,
      failureItemPersisted,
      ...(providerTurn === undefined || isTerminal(providerTurn.status)
        ? {}
        : {
            abandonedProviderTurn: {
              ...providerTurn,
              status: turn.terminal.status,
              completedAt: yield* DateTime.now,
            },
          }),
    });
    if (ended) yield* report(turn, "never written");
    return true;
  });

  const report = (turn: EndedTurn, end: "put back" | "never written") =>
    Effect.logWarning("aiva.missed-turn-end", {
      threadId: turn.threadId,
      runId: turn.runId,
      status: turn.terminal.status,
      end,
    });

  /** `true`: nothing more to check. */
  const settled = (turn: EndedTurn, look: Look, waiting: boolean) =>
    settle(turn, look, waiting).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("aiva.missed-turn-end.check-failed", {
          threadId: turn.threadId,
          runId: turn.runId,
          cause,
        }).pipe(Effect.as("failed" as const)),
      ),
    );

  return {
    check: Effect.fn("aiva.missedTurnEnd.check")(function* (turn: EndedTurn) {
      let failed = false;
      let waited = false;
      for (let look = 1; ; look++) {
        const early = CHECKS[look - 1];
        yield* Effect.sleep(early ?? LOOK_AGAIN);
        // Asked before the records are read: what t3 stores in between is in them. In the order the events go, and an
        // event may be on its way from the one to the other just then, so it takes two looks that find none.
        const waits =
          turn.eventsOnTheWay() || (yield* eventSink.providerEventsWaiting(turn.threadId));
        const waiting = waits || waited;
        waited = waits;
        const done = yield* settled(
          turn,
          look < CHECKS.length
            ? "leave"
            : look < CHECKS.length + LOOKS_WHILE_WAITING
              ? "end"
              : "end anyway",
          waiting,
        );
        if (done === true) return;
        if (done === false) failed = false;
        else if (look >= CHECKS.length) {
          // One more try, and no more.
          if (failed) return;
          failed = true;
        }
      }
    }),
  };
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const turns = yield* EndedTurns;
    const { check } = yield* make;
    yield* turns.take.pipe(
      Effect.flatMap((turn) => Effect.forkScoped(check(turn))),
      Effect.forever,
      Effect.forkScoped,
    );
  }),
);
