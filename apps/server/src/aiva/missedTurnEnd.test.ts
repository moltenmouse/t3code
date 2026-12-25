import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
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
  terminal: { status: "completed", providerThreadId: "provider-thread" },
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

it.effect("the last check gets one more try if it fails, and no more", () =>
  Effect.gen(function* () {
    const recovers = yield* checks(5);
    assert.deepEqual(yield* recovers.at("1 hour"), { reads: 6, writes: 1 });
    const broken = yield* checks(100);
    assert.deepEqual(yield* broken.at("1 hour"), { reads: 6, writes: 0 });
  }).pipe(Effect.scoped),
);
