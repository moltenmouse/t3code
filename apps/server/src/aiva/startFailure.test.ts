import { assert, describe, it } from "@effect/vitest";
import {
  NodeId,
  ProviderInstanceId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import type * as EventSink from "../orchestration-v2/EventSink.ts";
import type * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { aivaFailUnstartedRun } from "./startFailure.ts";

const threadId = ThreadId.make("thread:p31-attempt");
const runId = RunId.make("run:p31-attempt");
const providerInstanceId = ProviderInstanceId.make("codex");
const providerThreadId = ProviderThreadId.make("provider-thread:p31-attempt");
const first = RunAttemptId.make("attempt:p31:first");
const replacement = RunAttemptId.make("attempt:p31:steer");

const attempt = (
  id: RunAttemptId,
  reason: "initial" | "steering_restart",
  status: "pending" | "superseded",
) => ({
  id,
  runId,
  attemptOrdinal: id === first ? 1 : 2,
  rootNodeId: NodeId.make(`node:${id}`),
  providerInstanceId,
  providerThreadId,
  providerTurnId: null,
  reason,
  status,
  startedAt: null,
  completedAt: null,
});

/** The rows a start reads; `active` is the run's current attempt. */
const settle = (active: RunAttemptId, error: unknown) =>
  Effect.gen(function* () {
    const writes: Array<{
      readonly activeAttemptId: string;
      readonly nodes: ReadonlyArray<unknown>;
      readonly run: unknown;
    }> = [];
    const attempts = [
      attempt(first, "initial", active === first ? "pending" : "superseded"),
      ...(active === replacement ? [attempt(replacement, "steering_restart", "pending")] : []),
    ];
    const projection = {
      runs: [
        {
          id: runId,
          threadId,
          status: "starting",
          activeAttemptId: active,
          rootNodeId: NodeId.make(`node:${active}`),
          providerThreadId,
          providerInstanceId,
          delegatedCompletion: { disposition: "open", nextGeneration: 1, delivery: null },
        },
      ],
      attempts,
      nodes: attempts.map((candidate) => ({ id: candidate.rootNodeId, status: "pending" })),
      turnItems: [],
    };
    let events = 0;
    yield* aivaFailUnstartedRun({
      projectionStore: {
        getTurnStartContext: () => Effect.succeed(projection),
      } as unknown as ProjectionStore.ProjectionStoreV2Shape,
      eventSink: {
        writeIfRunCurrent: (input: {
          readonly activeAttemptId: string;
          readonly events: ReadonlyArray<{
            readonly type: string;
            readonly nodeId?: unknown;
            readonly payload: unknown;
          }>;
        }) =>
          Effect.sync(() => {
            writes.push({
              activeAttemptId: input.activeAttemptId,
              nodes: input.events.map((event) => event.nodeId),
              run: input.events.find((event) => event.type === "run.updated")?.payload,
            });
          }),
      } as unknown as EventSink.EventSinkV2Shape,
      idAllocator: {
        derive: { runSignalTurnItem: () => "turn-item:p31" },
        allocate: { event: () => Effect.sync(() => `event:p31:${++events}`) },
      } as never,
      threadId,
      runId,
      error,
    });
    return writes;
  });

// AIV-672 review: a steer can commit a replacement attempt while the first one's start fails. P31 settles the
// attempt that failed, never the replacement.
describe("P31 settles the attempt that failed", () => {
  it.effect("fails the named attempt while it is still the run's", () =>
    Effect.gen(function* () {
      const writes = yield* settle(first, { _tag: "ProviderTurnStartError", attemptId: first });
      assert.deepEqual(
        writes.map((write) => write.activeAttemptId),
        [first],
      );
      assert.isTrue(writes[0]!.nodes.every((node) => node === NodeId.make(`node:${first}`)));
      // A child's report may have been claimed on the run since it was read; without the field, that one stays.
      assert.notProperty(writes[0]!.run, "delegatedCompletion");
    }),
  );

  it.effect("leaves a steer's replacement alone when the old attempt's start failed", () =>
    Effect.gen(function* () {
      assert.deepEqual(
        yield* settle(replacement, { _tag: "ProviderTurnStartError", attemptId: first }),
        [],
      );
    }),
  );

  it.effect("without a named attempt, fails only one no steer made", () =>
    Effect.gen(function* () {
      const unread = new Error("the first read failed");
      assert.deepEqual(
        (yield* settle(first, unread)).map((write) => write.activeAttemptId),
        [first],
      );
      assert.deepEqual(yield* settle(replacement, unread), []);
    }),
  );
});
