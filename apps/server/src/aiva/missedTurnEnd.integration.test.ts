/** P52 with t3's own orchestrator and Claude adapter (claudeWorld.testkit.ts). */
import { assert, it } from "@effect/vitest";
import { MessageId, NodeId, type OrchestrationV2Run, RunId, ThreadId } from "@t3tools/contracts";
import {
  makeProviderFailure,
  makeProviderFailureTurnItem,
} from "@t3tools/provider-core/server/failure";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import * as ClaudeAdapterV2 from "../orchestration-v2/Adapters/ClaudeAdapterV2.ts";
import {
  background,
  frame,
  inWorld,
  result,
  says,
  state,
  threadId,
  useAivaJson,
  type World,
} from "./claudeWorld.testkit.ts";

useAivaJson();

it.effect("24 December: a turn put back to working ends once Claude is idle", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Done."), result());
      yield* t3.setBack("first");
      yield* t3.send("person");
      yield* TestClock.adjust("100 seconds");
      yield* t3.settle;
      // Time alone ends nothing: Claude hasn't said it's idle.
      assert.equal(yield* t3.statusOf("first"), "running");
      assert.equal(yield* t3.statusOf("person"), "queued");

      yield* t3.claude(state("idle"));
      yield* TestClock.adjust("2 seconds");
      yield* t3.settle;
      const { runs, attempts } = yield* t3.projection;
      const first = runs.find((run) => run.userMessageId === "first");
      assert.equal(first?.status, "completed");
      assert.deepEqual(
        first?.completedAt,
        attempts.find((attempt) => attempt.id === first?.activeAttemptId)?.completedAt,
      );
      assert.equal(yield* t3.statusOf("person"), "running");
      assert.lengthOf(t3.prompts, 2);
    }),
  ),
);

it.effect("a turn put back after its checkpoint was saved keeps that one", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Done."), result());
      const first = Effect.map(t3.projection, ({ runs }) =>
        runs.find((run) => run.userMessageId === "first"),
      );
      const checkpointId = (yield* first)?.checkpointId;
      assert.isString(checkpointId);
      yield* t3.setBack("first", { checkpointId: null });
      assert.isNull((yield* first)?.checkpointId);
      yield* t3.send("person");

      yield* t3.claude(state("idle"));
      yield* TestClock.adjust("2 seconds");
      yield* t3.settle;
      assert.equal((yield* first)?.status, "completed");
      assert.equal((yield* first)?.checkpointId, checkpointId);
      assert.equal(yield* t3.statusOf("person"), "running");
    }),
  ),
);

it.effect("24 December: a turn put back before its checkpoint was saved ends without one", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.send("person");
      let captures = 0;
      // The order it had that night: the end, then the old row, then the checkpoint, which gives up.
      t3.duringCapture(
        Effect.suspend(() =>
          ++captures === 1 ? t3.setBack("first").pipe(Effect.orDie) : Effect.void,
        ),
      );
      yield* t3.claude(t3.answers("Done."), result(), state("idle"));
      const first = Effect.map(t3.projection, ({ runs }) =>
        runs.find((run) => run.userMessageId === "first"),
      );
      assert.equal(captures, 1);
      assert.equal((yield* first)?.status, "running");

      yield* TestClock.adjust("2 seconds");
      yield* t3.settle;
      assert.equal((yield* first)?.status, "completed");
      assert.isNull((yield* first)?.checkpointId);
      assert.equal(captures, 1);
      assert.equal(yield* t3.statusOf("person"), "running");
    }),
  ),
);

it.effect(
  "24 December: a turn Claude starts by itself ends the old one, and its limit is seen",
  () =>
    inWorld((t3) =>
      Effect.gen(function* () {
        yield* t3.send("first");
        yield* t3.claude(t3.answers("Building."), background("task_started"), result());
        yield* t3.setBack("first");
        // No idle here: the self-started turn alone is enough.
        yield* t3.claude(
          background("task_notification"),
          frame({ type: "system", subtype: "init" }),
          says("You've hit your limit", { error: "rate_limit", api_error_status: 429 }),
          result({
            is_error: true,
            terminal_reason: "api_error",
            api_error_status: 429,
            result: "API Error: Request rejected (429)",
            origin: { kind: "task-notification" },
          }),
        );
        assert.equal(yield* t3.statusOf("first"), "running");
        const own = (run: OrchestrationV2Run) => run.userMessageId !== "first";
        assert.equal(yield* t3.statusOf(own), "queued");

        yield* TestClock.adjust("2 seconds");
        yield* t3.settle;
        assert.equal(yield* t3.statusOf("first"), "completed");
        assert.equal(yield* t3.statusOf(own), "failed");
        const { runs, turnItems } = yield* t3.projection;
        const failure = turnItems.find(
          (item) => item.type === "error" && item.runId === runs.find(own)?.id,
        );
        assert.equal(failure?.type === "error" ? failure.failure?.class : undefined, "usage_limit");
      }),
    ),
);

it.effect("a turn whose end t3 never wrote is ended in full, once t3 has had its time", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Done."));
      yield* t3.send("person");
      const open = yield* t3.projection;
      const run = open.runs.find((candidate) => candidate.userMessageId === "first")!;
      const attempt = open.attempts.find((candidate) => candidate.id === run.activeAttemptId)!;
      const providerTurn = open.providerTurns.find(
        (candidate) => candidate.runAttemptId === attempt.id,
      )!;
      // What the adapter hands over; t3 itself never hears of this end.
      yield* t3.endedTurns.offer({
        threadId,
        runId: run.id,
        attemptId: attempt.id,
        rootNodeId: run.rootNodeId!,
        eventsOnTheWay: () => false,
        terminal: {
          type: "turn.terminal",
          driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
          providerThreadId: attempt.providerThreadId,
          providerTurnId: providerTurn.id,
          runOrdinal: run.ordinal,
          status: "completed",
          failure: null,
          threadDisposition: "reusable",
        },
      });
      yield* t3.settle;
      yield* TestClock.adjust("40 seconds");
      yield* t3.settle;
      assert.equal(yield* t3.statusOf("first"), "running");
      yield* TestClock.adjust("30 seconds");
      yield* t3.settle;

      const after = yield* t3.projection;
      assert.equal(yield* t3.statusOf("first"), "completed");
      assert.equal(after.attempts.find((entry) => entry.id === attempt.id)?.status, "completed");
      assert.equal(after.nodes.find((entry) => entry.id === run.rootNodeId)?.status, "completed");
      assert.equal(
        after.providerTurns.find((entry) => entry.id === providerTurn.id)?.status,
        "completed",
      );
      assert.notEqual(yield* t3.statusOf("person"), "queued");
    }),
  ),
);

it.effect("25 December: a turn that runs while a report of it is withdrawn ends as it should", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.dispatch("first");
      const first = Effect.map(t3.projection, ({ runs }) =>
        runs.find((run) => run.userMessageId === "first")!,
      );
      const run = yield* first;
      assert.equal(run.status, "starting");
      const now = yield* DateTime.now;
      const at = { threadId, providerInstanceId: run.providerInstanceId, occurredAt: now };
      const report = {
        ...run,
        id: RunId.make("run:report"),
        ordinal: 2,
        userMessageId: MessageId.make("report"),
        rootNodeId: null,
        activeAttemptId: null,
        status: "queued" as const,
        queuePosition: 1,
      };
      const generation = 1;
      yield* t3.write({
        ...at,
        type: "run.updated",
        runId: run.id,
        payload: {
          ...run,
          delegatedCompletion: {
            disposition: "open",
            nextGeneration: 2,
            delivery: { generation, messageId: report.userMessageId, taskIds: [] },
          },
        },
      });
      yield* t3.write({ ...at, type: "run.updated", runId: report.id, payload: report });
      yield* t3.write({
        ...at,
        type: "message.updated",
        runId: report.id,
        payload: {
          id: report.userMessageId,
          threadId,
          runId: report.id,
          nodeId: null,
          role: "user",
          createdBy: "agent",
          creationSource: "mcp",
          text: "A task is done.",
          attachments: [],
          streaming: false,
          createdAt: now,
          updatedAt: now,
          delegatedCompletion: { parentRunId: run.id, generation, taskIds: [] },
        },
      });
      // The withdrawal has read the turn as it starts. The turn runs and ends before that's written; what Claude says
      // of it waits, as t3 stores a turn's first event under the lock the withdrawal holds.
      t3.duringWithdrawal(
        Effect.gen(function* () {
          yield* t3.settle;
          assert.equal((yield* first).status, "running");
          yield* t3.claude(t3.answers("Done."), result(), state("idle"));
          assert.equal((yield* first).status, "running");
        }).pipe(Effect.orDie),
      );
      yield* t3.withdraw(report.id);
      assert.equal((yield* first).delegatedCompletion?.disposition, "disposed");
      yield* t3.settle;
      assert.equal((yield* first).status, "completed");
      assert.isNotNull((yield* first).startedAt);
      yield* t3.send("person");
      assert.equal(yield* t3.statusOf("person"), "running");
    }),
  ),
);

it.effect("25 December: a turn put back to starting while it ran ends once Claude is idle", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      const first = Effect.map(t3.projection, ({ runs }) =>
        runs.find((run) => run.userMessageId === "first")!,
      );
      const run = yield* first;
      assert.equal(run.status, "running");
      // What a command that read it before it ran wrote over it.
      yield* t3.write({
        type: "run.updated",
        threadId,
        runId: run.id,
        nodeId: run.rootNodeId!,
        providerInstanceId: run.providerInstanceId,
        occurredAt: yield* DateTime.now,
        payload: { ...run, status: "starting", startedAt: null },
      });
      yield* t3.send("person");
      yield* t3.claude(t3.answers("Done."), result(), state("idle"));
      // t3's own end is refused: it expects a running turn.
      assert.equal((yield* first).status, "starting");
      assert.equal(yield* t3.statusOf("person"), "queued");
      yield* TestClock.adjust("2 seconds");
      yield* t3.settle;
      assert.deepEqual((yield* first).startedAt, run.startedAt);
      assert.isNotNull((yield* first).checkpointId);
      assert.equal((yield* first).status, "completed");
      assert.equal(yield* t3.statusOf("person"), "running");
    }),
  ),
);

/** A sub-session whose task is still open after its first turn. */
const openTask = Effect.fnUntraced(function* (t3: World) {
  const parentId = ThreadId.make("thread:parent");
  yield* t3.createThread(parentId);
  yield* t3.send("first");
  yield* t3.claude(t3.answers("Not done yet."), result(), state("idle"));
  // Its task is still open: it takes a second turn.
  const { thread, runs } = yield* t3.projection;
  const now = yield* DateTime.now;
  const taskId = NodeId.make("node:task");
  const parentRun = {
    ...runs[0]!,
    id: RunId.make("run:parent"),
    threadId: parentId,
    userMessageId: MessageId.make("message:parent"),
    activeAttemptId: null,
    checkpointId: null,
  };
  yield* t3.write({
    type: "run.updated",
    threadId: parentId,
    runId: parentRun.id,
    occurredAt: now,
    payload: parentRun,
  });
  yield* t3.write({
    type: "subagent.updated",
    threadId: parentId,
    runId: parentRun.id,
    occurredAt: now,
    payload: {
      id: taskId,
      threadId: parentId,
      runId: parentRun.id,
      parentNodeId: parentRun.rootNodeId!,
      origin: "app_owned",
      createdBy: "agent",
      driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
      providerInstanceId: parentRun.providerInstanceId,
      providerThreadId: null,
      childThreadId: threadId,
      nativeTaskRef: null,
      prompt: "Do it.",
      title: "Do it",
      model: null,
      completionWake: "always",
      completionDelivery: { state: "pending", observedByRunId: null },
      status: "running",
      result: null,
      startedAt: now,
      completedAt: null,
      updatedAt: now,
    },
  });
  yield* t3.write({
    type: "thread.metadata-updated",
    threadId,
    occurredAt: now,
    payload: {
      ...thread,
      lineage: {
        parentThreadId: parentId,
        relationshipToParent: "subagent",
        rootThreadId: parentId,
      },
      forkedFrom: { type: "node", nodeId: taskId },
    },
  });
  const parent = t3.read(parentId);
  return {
    task: Effect.map(parent, ({ subagents }) => subagents[0]!),
    reports: Effect.map(parent, ({ messages }) =>
      messages.flatMap((message) =>
        message.delegatedCompletion === undefined ? [] : [message.text],
      ),
    ),
  };
});

/** What a command that read the run before it ran wrote over it. */
const putBackToStart = Effect.fnUntraced(function* (t3: World, id: string) {
  const run = (yield* t3.projection).runs.find((candidate) => candidate.userMessageId === id)!;
  assert.equal(run.status, "running");
  yield* t3.write({
    type: "run.updated",
    threadId,
    runId: run.id,
    occurredAt: yield* DateTime.now,
    payload: { ...run, status: "starting", startedAt: null },
  });
  return run;
});

it.effect("25 December: a sub-session's turn ended that way still reports its answer", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      const { task, reports } = yield* openTask(t3);
      yield* t3.send("second");
      yield* t3.settle;
      yield* putBackToStart(t3, "second");
      yield* t3.claude(t3.answers("The answer."), result(), state("idle"));
      assert.equal((yield* task).status, "running");
      yield* TestClock.adjust("2 seconds");
      yield* t3.settle;
      assert.equal((yield* task).status, "completed");
      assert.equal((yield* task).result, "The answer.");
      assert.lengthOf(yield* reports, 1);
      assert.include((yield* reports)[0], "The answer.");
    }),
  ),
);

it.effect("a turn put back to starting isn't ended before its answer is stored", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      const { task, reports } = yield* openTask(t3);
      yield* t3.dispatch("second");
      yield* t3.dispatch("third");
      const third = (yield* t3.projection).runs.find((run) => run.userMessageId === "third")!;
      assert.equal(third.status, "queued");
      // A slow command holds the thread's lock from before the turn starts, and storing a turn's first event takes it.
      const held = yield* Deferred.make<void>();
      const holds = yield* Deferred.make<void>();
      t3.duringWithdrawal(Effect.andThen(Deferred.succeed(holds, undefined), Deferred.await(held)));
      const withdrawal = yield* Effect.forkChild(t3.withdraw(third.id));
      yield* Deferred.await(holds);
      yield* t3.settle;
      const second = yield* putBackToStart(t3, "second");
      yield* t3.claude(t3.answers("The answer."), result(), state("idle"));
      const stored = Effect.map(t3.projection, ({ runs, providerTurns }) => ({
        run: runs.find((run) => run.id === second.id)?.status,
        turn: providerTurns.find((turn) => turn.runAttemptId === second.activeAttemptId)?.status,
      }));
      yield* TestClock.adjust("2 seconds");
      yield* t3.settleLocked;
      assert.deepEqual(yield* stored, { run: "starting", turn: undefined });
      assert.equal((yield* task).status, "running");
      assert.lengthOf(yield* reports, 0);

      yield* Deferred.succeed(held, undefined);
      yield* Fiber.join(withdrawal);
      yield* t3.settle;
      assert.deepEqual(yield* stored, { run: "starting", turn: "completed" });
      yield* TestClock.adjust("5 seconds");
      yield* t3.settle;
      assert.equal((yield* stored).run, "completed");
      assert.equal((yield* task).result, "The answer.");
      yield* TestClock.adjust("2 minutes");
      yield* t3.settle;
      assert.lengthOf(yield* reports, 1);
      assert.include((yield* reports)[0], "The answer.");
    }),
  ),
);

it.effect("28 December: a turn whose answer t3 stores minutes late isn't ended before it", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      const { task, reports } = yield* openTask(t3);
      yield* t3.dispatch("second");
      yield* t3.dispatch("third");
      const { runs } = yield* t3.projection;
      const second = runs.find((run) => run.userMessageId === "second")!;
      const third = runs.find((run) => run.userMessageId === "third")!;
      const held = yield* Deferred.make<void>();
      const holds = yield* Deferred.make<void>();
      t3.duringWithdrawal(Effect.andThen(Deferred.succeed(holds, undefined), Deferred.await(held)));
      const withdrawal = yield* Effect.forkChild(t3.withdraw(third.id));
      yield* Deferred.await(holds);
      yield* t3.settle;
      yield* t3.claude(t3.answers("The answer."), result(), state("idle"));
      yield* TestClock.adjust("5 minutes");
      yield* t3.settleLocked;
      assert.lengthOf(yield* reports, 0);

      yield* Deferred.succeed(held, undefined);
      yield* Fiber.join(withdrawal);
      yield* t3.settle;
      yield* TestClock.adjust("1 minute");
      yield* t3.settle;
      const after = yield* t3.projection;
      assert.equal(after.runs.find((run) => run.id === second.id)?.status, "completed");
      assert.equal((yield* task).result, "The answer.");
      assert.lengthOf(yield* reports, 1);
      assert.include((yield* reports)[0], "The answer.");
    }),
  ),
);

it.effect("a turn isn't ended while what it said waits behind t3's own write", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      const { task, reports } = yield* openTask(t3);
      yield* t3.send("second");
      const held = yield* Deferred.make<void>();
      const holds = yield* Deferred.make<void>();
      t3.duringWrite(
        "provider-session.updated",
        Effect.andThen(Deferred.succeed(holds, undefined), Deferred.await(held)),
      );
      // Its first request: t3 stores that Claude is connecting before it passes on what comes next.
      yield* t3.claude(
        frame({ type: "system", subtype: "status", status: "requesting" }),
        t3.answers("The answer."),
        result(),
        state("idle"),
      );
      yield* Deferred.await(holds);
      yield* TestClock.adjust("5 minutes");
      yield* t3.settle;
      assert.equal(yield* t3.statusOf("second"), "running");
      assert.lengthOf(yield* reports, 0);

      yield* Deferred.succeed(held, undefined);
      yield* t3.settle;
      assert.equal(yield* t3.statusOf("second"), "completed");
      assert.equal((yield* task).result, "The answer.");
      assert.lengthOf(yield* reports, 1);
      assert.include((yield* reports)[0], "The answer.");
    }),
  ),
);

it.effect("a turn whose end is stored isn't ended before the work it left is stored too", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      const { task, reports } = yield* openTask(t3);
      yield* t3.send("second");
      // Unlike a command, a workflow holds the task's report until it's done.
      yield* t3.claude(t3.answers("Building."), background("task_started", "local_workflow"));
      const held = yield* Deferred.make<void>();
      const holds = yield* Deferred.make<void>();
      t3.duringWrite(
        "provider-thread.updated",
        Effect.andThen(Deferred.succeed(holds, undefined), Deferred.await(held)),
      );
      yield* t3.claude(result(), state("idle"));
      yield* Deferred.await(holds);
      yield* TestClock.adjust("5 minutes");
      yield* t3.settleLocked;
      const { providerTurns } = yield* t3.projection;
      assert.equal(providerTurns.at(-1)?.status, "completed");
      assert.equal(yield* t3.statusOf("second"), "running");
      assert.equal((yield* task).status, "running");
      assert.lengthOf(yield* reports, 0);

      yield* Deferred.succeed(held, undefined);
      yield* t3.settle;
      assert.equal(yield* t3.statusOf("second"), "completed");
      assert.lengthOf(yield* reports, 0);

      yield* t3.claude(
        background("task_notification"),
        state("running"),
        says("It's built."),
        result(),
        state("idle"),
      );
      yield* TestClock.adjust("2 minutes");
      yield* t3.settle;
      assert.equal((yield* task).result, "It's built.");
      assert.lengthOf(yield* reports, 1);
    }),
  ),
);

it.effect("a turn put back to starting that hits its limit keeps the error t3 stored", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.settle;
      yield* putBackToStart(t3, "first");
      const resetsAt = 1_800_000_000;
      yield* t3.claude(
        frame({
          type: "rate_limit_event",
          rate_limit_info: { status: "rejected", rateLimitType: "seven_day", resetsAt },
        }),
        says("You've hit your limit", {
          error: "rate_limit",
          api_error_status: 429,
          user_message_uuid: t3.prompts.at(-1),
        }),
        result({
          is_error: true,
          terminal_reason: "api_error",
          api_error_status: 429,
          result: "API Error: Request rejected (429)",
        }),
        state("idle"),
      );
      const errors = Effect.map(t3.projection, ({ turnItems }) =>
        turnItems.filter((item) => item.type === "error"),
      );
      const stored = yield* errors;
      assert.equal(yield* t3.statusOf("first"), "starting");
      assert.lengthOf(stored, 1);
      assert.equal(stored[0]?.failure?.class, "usage_limit");
      assert.equal(
        stored[0]?.failure?.resetAt,
        DateTime.formatIso(DateTime.makeUnsafe(resetsAt * 1000)),
      );

      yield* TestClock.adjust("2 seconds");
      yield* t3.settle;
      assert.equal(yield* t3.statusOf("first"), "failed");
      assert.deepEqual(yield* errors, stored);
    }),
  ),
);

it.effect("a usage limit t3 stored keeps its reset time when its turn is ended", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Working."));
      const { runs, attempts, providerTurns } = yield* t3.projection;
      const run = runs[0]!;
      const attempt = attempts.find((candidate) => candidate.id === run.activeAttemptId)!;
      const failure = makeProviderFailure({ class: "usage_limit", message: "Limit reached." });
      const terminal = {
        type: "turn.terminal",
        driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
        providerThreadId: attempt.providerThreadId,
        providerTurnId: providerTurns.find((turn) => turn.runAttemptId === attempt.id)!.id,
        runOrdinal: run.ordinal,
        status: "failed",
        failure,
        failureItemOrdinal: 900,
        threadDisposition: "reusable",
      } as const;
      const now = yield* DateTime.now;
      const resetAt = DateTime.formatIso(DateTime.add(now, { days: 2 }));
      // Written as the limit came in, with a reset time t3 found out itself; only the turn's end is missing.
      yield* t3.write({
        type: "turn-item.updated",
        threadId,
        runId: run.id,
        nodeId: run.rootNodeId!,
        providerInstanceId: run.providerInstanceId,
        occurredAt: now,
        payload: makeProviderFailureTurnItem({
          ...terminal,
          threadId,
          runId: run.id,
          nodeId: run.rootNodeId,
          itemOrdinal: 900,
          failure: { ...failure, resetAt },
          occurredAt: now,
        }),
      });
      yield* t3.endedTurns.offer({
        threadId,
        runId: run.id,
        attemptId: attempt.id,
        rootNodeId: run.rootNodeId!,
        eventsOnTheWay: () => false,
        terminal,
      });
      yield* t3.settle;
      yield* TestClock.adjust("70 seconds");
      yield* t3.settle;
      assert.equal(yield* t3.statusOf("first"), "failed");
      const errors = (yield* t3.projection).turnItems.filter((item) => item.type === "error");
      assert.deepEqual(
        errors.map((item) => item.failure?.resetAt),
        [resetAt],
      );
    }),
  ),
);

it.effect("a turn that ends as it should is left as it is", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Done."), result(), state("idle"));
      const ended = (yield* t3.projection).runs;
      yield* t3.send("person");
      yield* TestClock.adjust("2 minutes");
      yield* t3.settle;
      const { runs } = yield* t3.projection;
      assert.deepEqual(
        runs.find((run) => run.userMessageId === "first")?.completedAt,
        ended[0]?.completedAt,
      );
      // The next turn runs on, however long it's quiet.
      assert.equal(yield* t3.statusOf("person"), "running");
    }),
  ),
);
