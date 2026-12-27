/** P57 with t3's own orchestrator and Claude adapter (claudeWorld.testkit.ts). */
import { assert, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  type OrchestrationV2Run,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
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

const stoppedResult = () =>
  result({ stop_reason: "tool_use", terminal_reason: "aborted_tools", result: undefined });
const init = () => frame({ type: "system", subtype: "init" });
/** What Claude 2.1.354 says from the Stop until it's gone, when a slow answer keeps it from saying more. */
const takesItUp = () => [stoppedResult(), init()];

const runsOf = (t3: World) =>
  Effect.map(t3.projection, ({ runs }) =>
    runs
      .toSorted((left, right) => left.ordinal - right.ordinal)
      .map((run) => `${run.status}${run.queueHeld === true ? " held" : ""}`),
  );

/** A sub-session that finishes while the parent's turn runs, so that t3 writes its report into that turn. */
const reportComes = Effect.fnUntraced(function* (t3: World) {
  const childId = ThreadId.make("thread:child");
  const taskId = NodeId.make("node:task");
  const now = yield* DateTime.now;
  const parentRun = (yield* t3.projection).runs.find((run) => run.status === "running")!;
  yield* t3.createThread(childId);
  yield* t3.write({
    type: "subagent.updated",
    threadId,
    runId: parentRun.id,
    occurredAt: now,
    payload: {
      id: taskId,
      threadId,
      runId: parentRun.id,
      parentNodeId: parentRun.rootNodeId!,
      origin: "app_owned",
      createdBy: "agent",
      driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
      providerInstanceId: parentRun.providerInstanceId,
      providerThreadId: null,
      childThreadId: childId,
      nativeTaskRef: null,
      prompt: "Measure it.",
      title: "Measure it",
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
  const child = (yield* t3.read(childId)).thread;
  yield* t3.write({
    type: "thread.metadata-updated",
    threadId: childId,
    occurredAt: now,
    payload: {
      ...child,
      lineage: {
        parentThreadId: threadId,
        relationshipToParent: "subagent",
        rootThreadId: threadId,
      },
      forkedFrom: { type: "node", nodeId: taskId },
    },
  });
  const run: OrchestrationV2Run = {
    ...parentRun,
    id: RunId.make("run:child"),
    threadId: childId,
    ordinal: 1,
    providerThreadId: null,
    userMessageId: MessageId.make("message:child"),
    rootNodeId: null,
    activeAttemptId: null,
    checkpointId: null,
    delegatedTaskId: taskId,
    status: "completed",
    completedAt: now,
  };
  const messageId = MessageId.make("message:answer");
  const at = { threadId: childId, runId: run.id, occurredAt: now };
  yield* t3.write({
    ...at,
    type: "run.updated",
    payload: { ...run, status: "running", completedAt: null },
  });
  yield* t3.write({
    ...at,
    type: "message.updated",
    payload: {
      createdBy: "agent",
      creationSource: "provider",
      id: messageId,
      threadId: childId,
      runId: run.id,
      nodeId: null,
      role: "assistant",
      text: "It is 42.",
      attachments: [],
      streaming: false,
      createdAt: now,
      updatedAt: now,
    },
  });
  yield* t3.write({
    ...at,
    type: "turn-item.updated",
    payload: {
      id: TurnItemId.make("item:answer"),
      threadId: childId,
      runId: run.id,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 150,
      status: "completed",
      title: null,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
      type: "assistant_message",
      messageId,
      text: "It is 42.",
      streaming: false,
    },
  });
  yield* t3.write({ ...at, type: "run.updated", payload: run });
  yield* t3.settle;
});

const reportsOf = (t3: World) =>
  Effect.map(t3.projection, ({ messages, runs }) =>
    messages
      .filter((message) => message.delegatedCompletion !== undefined)
      .map((message) => ({
        text: message.text,
        run: runs.find((run) => run.userMessageId === message.id)?.status,
      })),
  );

it.effect.each(["nothing yet", "a first word"] as const)(
  "a message Claude takes up as it closes opens no turn: %s",
  (answers) =>
    inWorld((t3) =>
      Effect.gen(function* () {
        yield* t3.send("first");
        yield* t3.claude(t3.answers("Working."));
        yield* t3.steer("written");
        yield* t3.stop([...takesItUp(), ...(answers === "a first word" ? [says("Sure")] : [])]);
        assert.deepEqual(yield* runsOf(t3), ["interrupted"]);
        yield* TestClock.adjust("2 minutes");
        yield* t3.settle;
        const { runs, turnItems, messages } = yield* t3.projection;
        assert.lengthOf(runs, 1);
        assert.isFalse(messages.some((message) => message.text === "Sure"));
        // t3 says so, as it did before: the message stays, and a person decides.
        assert.isTrue(
          turnItems.some(
            (item) => item.type === "system_notice" && item.message.includes("Message written"),
          ),
        );
        yield* t3.send("next");
        yield* t3.claude(t3.answers("Hello."), result());
        assert.deepEqual(yield* runsOf(t3), ["interrupted", "completed"]);
      }),
    ),
);

it.effect("a stopped session stays stopped after a restart, and takes the next message", () =>
  inWorld(
    (t3) =>
      Effect.gen(function* () {
        yield* t3.send("first");
        yield* t3.claude(t3.answers("Working."));
        yield* t3.steer("written");
        yield* t3.stop(takesItUp());
      }),
    (t3) =>
      Effect.gen(function* () {
        yield* t3.settle;
        yield* TestClock.adjust("2 minutes");
        yield* t3.settle;
        assert.deepEqual(yield* runsOf(t3), ["interrupted"]);
        yield* t3.send("next");
        yield* t3.claude(t3.answers("Hello."), result());
        assert.deepEqual(yield* runsOf(t3), ["interrupted", "completed"]);
      }),
  ),
);

it.effect("a report Claude hadn't read at the Stop waits for the next turn, then is read", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Working."));
      yield* reportComes(t3);
      assert.lengthOf(t3.prompts, 2);
      assert.lengthOf(yield* reportsOf(t3), 1);
      assert.deepEqual(yield* runsOf(t3), ["running"]);
      yield* t3.stop(takesItUp());
      assert.deepEqual(yield* runsOf(t3), ["interrupted", "queued held"]);
      yield* TestClock.adjust("2 minutes");
      yield* t3.settle;
      assert.deepEqual(yield* runsOf(t3), ["interrupted", "queued held"]);
      const reports = yield* reportsOf(t3);
      assert.lengthOf(reports, 1);
      assert.include(reports[0]!.text, "It is 42.");
      // Nobody is asked to send it again.
      assert.isFalse(
        (yield* t3.projection).turnItems.some((item) => item.type === "system_notice"),
      );

      yield* t3.send("next");
      yield* t3.claude(t3.answers("Hello."), result());
      assert.equal(yield* t3.statusOf("next"), "completed");
      assert.deepEqual(
        (yield* reportsOf(t3)).map(({ run }) => run),
        ["running"],
      );
      yield* t3.claude(t3.answers("I see."), result());
      assert.deepEqual(
        (yield* reportsOf(t3)).map(({ run }) => run),
        ["completed"],
      );
      assert.lengthOf(t3.prompts, 4);
    }),
  ),
);

it.effect("such a report waits through a restart too", () =>
  inWorld(
    (t3) =>
      Effect.gen(function* () {
        yield* t3.send("first");
        yield* t3.claude(t3.answers("Working."));
        yield* reportComes(t3);
        yield* t3.stop(takesItUp());
      }),
    (t3) =>
      Effect.gen(function* () {
        yield* t3.settle;
        yield* TestClock.adjust("2 minutes");
        yield* t3.settle;
        assert.deepEqual(yield* runsOf(t3), ["interrupted", "queued held"]);
        yield* t3.send("next");
        yield* t3.claude(t3.answers("Hello."), result());
        yield* t3.claude(t3.answers("I see."), result());
        assert.deepEqual(
          (yield* reportsOf(t3)).map(({ run }) => run),
          ["completed"],
        );
      }),
  ),
);

it.effect("a report Claude had read by the Stop isn't given again", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Working."));
      yield* reportComes(t3);
      yield* t3.claude(t3.answers("So it's 42."));
      yield* t3.stop([stoppedResult()]);
      assert.deepEqual(yield* runsOf(t3), ["interrupted"]);
    }),
  ),
);

it.effect("a turn whose Claude died as it began one by itself ends", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Building."), background("task_started"), result());
      yield* t3.dies(background("task_notification"), init(), says("The build"));
      yield* TestClock.adjust("2 minutes");
      yield* t3.settle;
      assert.deepEqual(yield* runsOf(t3), ["completed", "interrupted"]);
      yield* t3.send("next");
      yield* t3.claude(t3.answers("Hello."), result());
      assert.equal(yield* t3.statusOf("next"), "completed");
    }),
  ),
);

it.effect("a turn Claude started by itself ends when Claude dies in it", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Building."), background("task_started"), result());
      yield* t3.claude(background("task_notification"), init(), says("The build"));
      assert.deepEqual(yield* runsOf(t3), ["completed", "running"]);
      yield* t3.dies();
      assert.deepEqual(yield* runsOf(t3), ["completed", "failed"]);
    }),
  ),
);

it.effect("an ordinary Stop is as it was, and so is a turn Claude starts by itself later", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Working."));
      yield* t3.stop([stoppedResult()]);
      assert.deepEqual(yield* runsOf(t3), ["interrupted"]);
      yield* t3.send("next");
      yield* t3.claude(t3.answers("Building."), background("task_started"), result());
      yield* t3.claude(
        background("task_notification"),
        init(),
        says("Built."),
        result(),
        state("idle"),
      );
      assert.deepEqual(yield* runsOf(t3), ["interrupted", "completed", "completed"]);
    }),
  ),
);

it.effect(
  "a turn Claude starts by itself between the Stop and t3 getting to it doesn't stay open",
  () =>
    inWorld((t3) =>
      Effect.gen(function* () {
        yield* t3.send("first");
        yield* t3.claude(t3.answers("Building."), background("task_started"));
        yield* t3.stop([], [result(), background("task_notification"), init(), says("Built.")]);
        yield* TestClock.adjust("2 minutes");
        yield* t3.settle;
        // t3 had opened it before it got to the Stop; it ends at once, with nothing in it.
        assert.deepEqual(yield* runsOf(t3), ["interrupted", "completed"]);
        yield* t3.send("next");
        yield* t3.claude(t3.answers("Hello."), result());
        assert.equal(yield* t3.statusOf("next"), "completed");
      }),
    ),
);

it.effect("a message sent while Claude closes runs next, and the unread report after it", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Working."));
      yield* reportComes(t3);
      yield* t3.stop(takesItUp(), [], t3.dispatch("next"));
      assert.deepEqual(yield* runsOf(t3), ["interrupted", "running", "queued held"]);
      yield* t3.claude(t3.answers("Hello."), result());
      yield* t3.claude(t3.answers("I see."), result());
      assert.deepEqual(yield* runsOf(t3), ["interrupted", "completed", "completed"]);
      assert.deepEqual(
        (yield* reportsOf(t3)).map(({ run }) => run),
        ["completed"],
      );
    }),
  ),
);

it.effect.each(["restart", "stall"] as const)(
  "an answer Claude had finished by itself is still shown after a %s of the turn that hides it",
  (what) =>
    inWorld((t3) =>
      Effect.gen(function* () {
        yield* t3.send("first");
        yield* t3.claude(t3.answers("Building."), background("task_started"), result());
        yield* t3.send("second");
        // It answers the build it had started before it takes the message up.
        yield* t3.claude(
          background("task_notification"),
          init(),
          says("Built."),
          result({ origin: { kind: "task-notification" } }),
        );
        yield* t3.claude(t3.answers("Working."));
        assert.deepEqual(yield* runsOf(t3), ["completed", "running", "queued"]);

        t3.closesWith(stoppedResult(), init(), says("Never mind."), result());
        if (what === "restart") {
          yield* t3.steer("instead", "restart_active");
          yield* t3.settle;
          yield* t3.claude(t3.answers("Instead."), result());
        } else {
          yield* t3.claude(
            frame({
              type: "system",
              subtype: "api_retry",
              attempt: 1,
              max_retries: 10,
              retry_delay_ms: 1_000,
              error_status: 529,
              error: "overloaded",
            }),
          );
          yield* TestClock.adjust("10 minutes");
          yield* t3.settle;
        }
        yield* TestClock.adjust("2 minutes");
        yield* t3.settle;
        assert.deepEqual(yield* runsOf(t3), [
          "completed",
          what === "restart" ? "completed" : "failed",
          "completed",
        ]);
        const { messages, runs } = yield* t3.projection;
        const own = runs.find((run) => run.ordinal === 3)!;
        assert.deepEqual(
          messages
            .filter((message) => message.role === "assistant" && message.runId === own.id)
            .map((message) => message.text),
          ["Built."],
        );
        assert.isFalse(messages.some((message) => message.text === "Never mind."));
      }),
    ),
);

it.effect("a Stop of what a finished turn left running opens no turn either", () =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Building."), background("task_started"), result());
      yield* t3.stop([background("task_notification"), init(), says("Built.")]);
      yield* TestClock.adjust("2 minutes");
      yield* t3.settle;
      assert.deepEqual(yield* runsOf(t3), ["completed"]);
      yield* t3.send("next");
      yield* t3.claude(t3.answers("Hello."), result());
      assert.deepEqual(yield* runsOf(t3), ["completed", "completed"]);
    }),
  ),
);

it.effect.each([
  { model: "the same model", id: undefined },
  { model: "another model", id: "claude-opus-4-6" },
])("a message sent while a stopped Claude lingers gets a new one: $model", ({ id }) =>
  inWorld((t3) =>
    Effect.gen(function* () {
      yield* t3.send("first");
      yield* t3.claude(t3.answers("Working."), background("task_started"));
      yield* t3.steer("written");
      yield* t3.stopLingering(stoppedResult(), init(), says("Sure"));
      assert.deepEqual(yield* runsOf(t3), ["interrupted"]);
      yield* t3.send("next", id);
      yield* t3.settle;
      assert.equal(t3.opened(), 2);
      assert.lengthOf(t3.prompts, 3);
      yield* t3.goesAtLast(says("Never mind."), result());
      assert.deepEqual(yield* runsOf(t3), ["interrupted", "running"]);
      yield* t3.claude(t3.answers("Building."), background("task_started"), result());
      // The new one's own turn has only its own words.
      yield* t3.claude(background("task_notification"), init(), says("Built."), result());
      assert.deepEqual(yield* runsOf(t3), ["interrupted", "completed", "completed"]);
      assert.deepEqual(
        (yield* t3.projection).messages
          .filter((message) => message.role === "assistant")
          .map((message) => message.text),
        ["Working.", "Building.", "Built."],
      );
    }),
  ),
);
