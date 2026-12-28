import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as TestClock from "effect/testing/TestClock";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as RunExecutionService from "../orchestration-v2/RunExecutionService.ts";
import * as MissedTurnEnd from "./missedTurnEnd.ts";

const turn = {
  threadId: "thread",
  runId: "run",
  attemptId: "attempt",
  rootNodeId: "node",
  terminal: {
    status: "completed",
    providerThreadId: "provider-thread",
    providerTurnId: "provider-turn",
  },
  eventsOnTheWay: () => false,
} as unknown as MissedTurnEnd.EndedTurn;

/** The net over a store whose first `failures` reads fail, and a turn that was put back to working. */
const checks = (failures: number) =>
  Effect.gen(function* () {
    const turns = yield* Queue.unbounded<MissedTurnEnd.EndedTurn>();
    let reads = 0;
    let writes = 0;
    yield* Layer.build(
      MissedTurnEnd.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.succeed(MissedTurnEnd.EndedTurns, {
              offer: (ended: MissedTurnEnd.EndedTurn) => Effect.asVoid(Queue.offer(turns, ended)),
              take: Queue.take(turns),
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getRunProviderRecords: () =>
                Effect.suspend(() =>
                  ++reads <= failures
                    ? Effect.die("database is locked")
                    : Effect.succeed({
                        runs: [
                          {
                            id: turn.runId,
                            status: "running",
                            activeAttemptId: turn.attemptId,
                            checkpointId: "checkpoint",
                          },
                        ],
                        attempts: [{ id: turn.attemptId, status: "completed", completedAt: null }],
                        nodes: [],
                        providerThreads: [],
                        providerTurns: [],
                      } as never),
                ),
            }),
            Layer.mock(EventSink.EventSinkV2)({
              providerEventsWaiting: () => Effect.succeed(false),
              writeIfRunCurrent: () =>
                Effect.sync(() => {
                  writes += 1;
                  return { committed: true, storedEvents: [] };
                }),
            }),
            Layer.mock(RunExecutionService.RunExecutionServiceV2)({}),
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
          ),
        ),
      ),
    );
    yield* Queue.offer(turns, turn);
    return {
      at: (time: "2 seconds" | "7 seconds" | "1 hour") =>
        Effect.gen(function* () {
          yield* TestClock.adjust(time);
          return { reads, writes };
        }),
    };
  });

it.effect("a check that fails leaves the later ones", () =>
  Effect.gen(function* () {
    const { at } = yield* checks(1);
    assert.deepEqual(yield* at("2 seconds"), { reads: 1, writes: 0 });
    assert.deepEqual(yield* at("7 seconds"), { reads: 2, writes: 1 });
  }).pipe(Effect.scoped),
);

it.effect("two checks that fail far apart leave the later ones", () =>
  Effect.gen(function* () {
    const stored: Stored = {
      runStatus: "running",
      turnStatus: "running",
      threadAt: 0,
      errors: [],
      waits: true,
    };
    const { after } = yield* unended(stored, "completed");
    yield* after("10 minutes");
    for (let time = 0; time < 2; time++) {
      stored.fails = true;
      assert.equal(yield* after("30 seconds"), 0);
      stored.fails = false;
      assert.equal(yield* after("10 minutes"), 0);
    }
    stored.waits = false;
    assert.equal(yield* after("1 minute"), 1);
  }).pipe(Effect.scoped),
);

it.effect("the last check gets one more try if it fails, and no more", () =>
  Effect.gen(function* () {
    const recovers = yield* checks(5);
    assert.deepEqual(yield* recovers.at("1 hour"), { reads: 6, writes: 1 });
    const broken = yield* checks(100);
    assert.deepEqual(yield* broken.at("1 hour"), { reads: 6, writes: 0 });
  }).pipe(Effect.scoped),
);

/** What t3 has stored of a turn that Claude has ended, and whether more of it still waits. */
interface Stored {
  runStatus: "starting" | "running";
  turnStatus: string;
  threadAt: number;
  errors: ReadonlyArray<string>;
  waits: boolean;
  comes?: boolean;
  fails?: boolean;
}
/** The net over a turn whose end t3 hasn't written; the test changes `stored` as it goes. */
const unended = (stored: Stored, status: "completed" | "failed") =>
  Effect.gen(function* () {
    const turns = yield* Queue.unbounded<MissedTurnEnd.EndedTurn>();
    const scopeId = "scope";
    let ended = 0;
    yield* Layer.build(
      MissedTurnEnd.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.succeed(MissedTurnEnd.EndedTurns, {
              offer: (given: MissedTurnEnd.EndedTurn) => Effect.asVoid(Queue.offer(turns, given)),
              take: Queue.take(turns),
            }),
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getRunProviderRecords: () =>
                Effect.sync(() => {
                  if (stored.fails === true) throw new Error("database is locked");
                  return {
                    runs:
                      ended > 0
                        ? []
                        : [
                            {
                              id: turn.runId,
                              status: stored.runStatus,
                              activeAttemptId: turn.attemptId,
                              startedAt: null,
                            },
                          ],
                    attempts: [
                      {
                        id: turn.attemptId,
                        status: "running",
                        startedAt: DateTime.makeUnsafe(0),
                      },
                    ],
                    nodes: [{ id: turn.rootNodeId, checkpointScopeId: scopeId }],
                    providerThreads: [
                      {
                        id: turn.terminal.providerThreadId,
                        updatedAt: DateTime.makeUnsafe(stored.threadAt),
                      },
                    ],
                    providerTurns: [
                      {
                        id: turn.terminal.providerTurnId,
                        status: stored.turnStatus,
                        completedAt:
                          stored.turnStatus === "running" ? null : DateTime.makeUnsafe(1),
                      },
                    ],
                  } as never;
                }),
              getCheckpointCaptureContext: () =>
                Effect.succeed({ scope: { id: scopeId } } as never),
              getThreadRecords: () =>
                Effect.sync(
                  () =>
                    ({
                      turnItems: stored.errors.map((providerTurnId) => ({ providerTurnId })),
                    }) as never,
                ),
            }),
            Layer.mock(EventSink.EventSinkV2)({
              providerEventsWaiting: (threadId) =>
                Effect.sync(() => stored.waits && threadId === turn.threadId),
            }),
            Layer.mock(RunExecutionService.RunExecutionServiceV2)({
              writeMissedEnd: () => Effect.sync(() => ++ended > 0),
            }),
            IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
          ),
        ),
      ),
    );
    yield* Queue.offer(turns, {
      ...turn,
      terminal: { ...turn.terminal, status },
      eventsOnTheWay: () => stored.comes === true,
    } as MissedTurnEnd.EndedTurn);
    return { after: (time: Duration.Input) => Effect.map(TestClock.adjust(time), () => ended) };
  });

it.effect.each([
  ["before its provider turn has ended", "running", 1, "completed", [], 0],
  ["before the work it left is stored", "completed", 0, "completed", [], 0],
  ["once both are stored", "completed", 1, "completed", [], 1],
  ["before its error is stored", "failed", 1, "failed", [], 0],
  ["once its error is stored", "failed", 1, "failed", ["provider-turn"], 1],
] as const)("a turn put back to starting: %s", ([, turnStatus, threadAt, status, errors, ends]) =>
  Effect.gen(function* () {
    const { after } = yield* unended(
      { runStatus: "starting", turnStatus, threadAt, errors, waits: false },
      status,
    );
    assert.equal(yield* after("2 seconds"), ends);
    // Its last check ends it anyway, as any other turn.
    assert.equal(yield* after("1 hour"), 1);
  }).pipe(Effect.scoped),
);

it.effect.each(["completed", "failed"] as const)(
  "a turn t3 is behind with waits though its end is stored: %s",
  (status) =>
    Effect.gen(function* () {
      const stored: Stored = {
        runStatus: "running",
        turnStatus: "running",
        threadAt: 0,
        errors: [],
        waits: true,
      };
      const { after } = yield* unended(stored, status);
      assert.equal(yield* after("10 minutes"), 0);
      // The work it left running comes after these.
      Object.assign(stored, { turnStatus: status, errors: ["provider-turn"] });
      assert.equal(yield* after("10 minutes"), 0);
      stored.waits = false;
      assert.equal(yield* after("1 minute"), 1);
    }).pipe(Effect.scoped),
);

it.effect("a turn t3 is behind with is ended once two looks find nothing of it", () =>
  Effect.gen(function* () {
    const stored: Stored = {
      runStatus: "running",
      turnStatus: "running",
      threadAt: 0,
      errors: [],
      waits: false,
      comes: true,
    };
    const { after } = yield* unended(stored, "completed");
    assert.equal(yield* after("10 minutes"), 0);
    // Passed on by its session, it waits for the store.
    Object.assign(stored, { waits: true, comes: false });
    assert.equal(yield* after("10 minutes"), 0);
    // One look can fall between the two.
    stored.waits = false;
    assert.equal(yield* after("30 seconds"), 0);
    assert.equal(yield* after("30 seconds"), 1);
  }).pipe(Effect.scoped),
);

it("counts events until t3 has finished with them, or takes no more", () => {
  const events = MissedTurnEnd.countEventsOnTheWay();
  assert.isFalse(events.any());
  events.sent();
  events.sent();
  events.handled("one");
  assert.isTrue(events.any());
  events.handled("one");
  assert.isFalse(events.any());
  events.sent();
  events.handled("all");
  events.sent();
  assert.isFalse(events.any());
});

it.effect("a turn with an event that never gets through is ended after an hour", () =>
  Effect.gen(function* () {
    const stored = { turnStatus: "running", threadAt: 0, errors: [], waits: true };
    const { after } = yield* unended({ ...stored, runStatus: "running" }, "completed");
    assert.equal(yield* after("1 hour"), 0);
    assert.equal(yield* after("2 minutes"), 1);
  }).pipe(Effect.scoped),
);
