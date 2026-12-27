// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
/** P52 with t3's own orchestrator and Claude adapter; only Claude's frames are made up, as its CLI 2.1.322 sends them. */
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import type { SDKMessage } from "@anthropic-ai/claude-agent-sdk";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import {
  ClaudeSettings,
  CommandId,
  type EventId,
  MessageId,
  NodeId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  RunId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import {
  makeProviderFailure,
  makeProviderFailureTurnItem,
} from "@t3tools/provider-core/server/failure";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as TestClock from "effect/testing/TestClock";

import * as ClaudeAdapterV2 from "../orchestration-v2/Adapters/ClaudeAdapterV2.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as MissedTurnEnd from "./missedTurnEnd.ts";

const aivaJson = NodePath.join(
  NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "missed-turn-end-")),
  "aiva.json",
);
const before = process.env.T3CODE_AIVA_SETTINGS;
beforeAll(() => {
  NodeFS.writeFileSync(aivaJson, "{}");
  process.env.T3CODE_AIVA_SETTINGS = aivaJson;
});
afterAll(() => {
  if (before === undefined) delete process.env.T3CODE_AIVA_SETTINGS;
  else process.env.T3CODE_AIVA_SETTINGS = before;
  NodeFS.rmSync(NodePath.dirname(aivaJson), { recursive: true, force: true });
});

const settings = Schema.decodeSync(ClaudeSettings)({});
const sessionId = "missed-turn-end";
const threadId = ThreadId.make("thread:missed-turn-end");
const modelSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-sonnet-4-6",
};
let nextFrame = 0;
const frame = (value: Record<string, unknown>): SDKMessage =>
  ({ uuid: `frame-${++nextFrame}`, session_id: sessionId, ...value }) as unknown as SDKMessage;

const state = (value: "idle" | "running" | "requires_action") =>
  frame({ type: "system", subtype: "session_state_changed", state: value });
const says = (text: string, extra: Record<string, unknown> = {}) =>
  frame({
    type: "assistant",
    parent_tool_use_id: null,
    message: {
      id: `msg-${++nextFrame}`,
      role: "assistant",
      type: "message",
      model: modelSelection.model,
      content: [{ type: "text", text }],
      stop_reason: null,
      stop_sequence: null,
      usage: { input_tokens: 1, output_tokens: 1 },
    },
    ...extra,
  });
const result = (extra: Record<string, unknown> = {}) =>
  frame({
    type: "result",
    subtype: "success",
    is_error: false,
    num_turns: 1,
    result: "",
    stop_reason: "end_turn",
    terminal_reason: "completed",
    permission_denials: [],
    duration_ms: 1,
    duration_api_ms: 1,
    total_cost_usd: 0,
    usage: { input_tokens: 1, output_tokens: 1 },
    modelUsage: {},
    ...extra,
  });
const background = (subtype: "task_started" | "task_notification") =>
  frame({
    type: "system",
    subtype,
    task_id: "build",
    tool_use_id: "tool-build",
    ...(subtype === "task_started"
      ? { description: "Background build", is_backgrounded: true, task_type: "local_bash" }
      : { status: "completed", output_file: "/tmp/build.output", summary: "Build completed" }),
  });

const makeWorld = Effect.fn("missedTurnEnd.makeWorld")(function* () {
  const cwd = yield* checkpointWorkspace("missed-turn-end");
  const sdkMessages = yield* Queue.unbounded<SDKMessage>();
  const prompts: Array<string> = [];
  const dependencies = {
    fileSystem: yield* FileSystem.FileSystem,
    path: yield* Path.Path,
    random: yield* SecureRandom.SecureRandom,
    idAllocator: yield* IdAllocator.IdAllocatorV2,
  };
  const services =
    yield* Effect.context<
      Effect.Services<ReturnType<typeof ClaudeAdapterV2.makeClaudeAdapterV2>>
    >();
  let endedTurns: MissedTurnEnd.EndedTurnsShape | undefined;
  let duringCapture: Effect.Effect<void> = Effect.void;
  let duringWithdrawal: Effect.Effect<void> | undefined;
  /** Runs what a test wants while t3 takes a turn's checkpoint, once it has read the turn. */
  const wrapProjectionStore = (
    store: ProjectionStore.ProjectionStoreV2Shape,
  ): ProjectionStore.ProjectionStoreV2Shape => ({
    ...store,
    getCheckpointCaptureContext: (...args) =>
      store.getCheckpointCaptureContext(...args).pipe(Effect.tap(() => duringCapture)),
    getThreadRecords: (id, fields, filter) =>
      store.getThreadRecords(id, fields, filter).pipe(
        Effect.tap(() => {
          const effect = duringWithdrawal;
          if (effect === undefined || filter?.subagentRunIds === undefined) return Effect.void;
          duringWithdrawal = undefined;
          return effect;
        }),
      ),
  });
  const registry = ProviderAdapterRegistry.layerFromAdaptersEffect(
    Effect.gen(function* () {
      endedTurns = yield* MissedTurnEnd.EndedTurns;
      const adapter = yield* ClaudeAdapterV2.makeClaudeAdapterV2({
        instanceId: modelSelection.instanceId,
        settings,
        environment: {},
        attachmentsDir: cwd,
        ...dependencies,
        continuationRequests: yield* ProviderContinuationRequests.ProviderContinuationRequests,
        endedTurns,
        queryRunner: {
          allocateSessionId: Effect.succeed(sessionId),
          open: () =>
            Effect.succeed({
              messages: Stream.fromQueue(sdkMessages),
              offer: (message) => Effect.sync(() => void prompts.push(message.uuid ?? "")),
              setModel: () => Effect.void,
              applyFlagSettings: () => Effect.void,
              setPermissionMode: () => Effect.void,
              renameSession: () => Effect.void,
              backgroundTasks: () => Effect.succeed(false),
              mcpServerStatus: Effect.succeed([]),
              readMcpResource: () => Effect.die("unexpected MCP resource read"),
              callMcpTool: () => Effect.die("unexpected MCP tool call"),
              mcpAuthenticate: () => Effect.die("unexpected MCP sign-in"),
              mcpSubmitOAuthCallbackUrl: () => Effect.die("unexpected MCP sign-in"),
              reconnectMcpServer: () => Effect.die("unexpected MCP reconnect"),
              listPermissionRules: Effect.die("unexpected permission rules read"),
              stopTask: () => Effect.void,
              interrupt: Effect.void,
              close: Effect.void,
            }),
          forkSession: () => Effect.die("unused"),
          subagentLaunchToolUseId: () => Effect.succeed(null),
          subagentModel: () => Effect.succeed(null),
          assertComplete: Effect.void,
        },
      }).pipe(Effect.provideContext(services));
      return [adapter];
    }),
  );
  const world = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const createThread = (id: ThreadId) =>
      orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make(`create:${id}`),
        threadId: id,
        projectId: ProjectId.make("project:missed-turn-end"),
        title: "Missed turn end",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: cwd,
        createdBy: "user",
        creationSource: "web",
      });
    yield* createThread(threadId);
    let written = 0;
    const projection = orchestrator.getThreadProjection(threadId);
    /** A person's message, sent the way the app does when the session is busy. */
    const dispatch = (id: string) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(id),
        threadId,
        messageId: MessageId.make(id),
        text: `Message ${id}`,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
      });
    const send = (id: string) => Effect.andThen(dispatch(id), worker.drain());
    const withdraw = (runId: RunId) =>
      orchestrator.dispatch({
        type: "queued-run.cancel",
        commandId: CommandId.make("mcp:withdraw"),
        threadId,
        runId,
      });
    const statusOf = (find: string | ((run: OrchestrationV2Run) => boolean)) =>
      Effect.map(
        projection,
        ({ runs }) =>
          runs.find((run) => (typeof find === "string" ? run.userMessageId === find : find(run)))
            ?.status,
      );
    /** Lets t3 do what it has to, without its clock moving. */
    const settleWith = Effect.fnUntraced(function* (work: ReturnType<typeof worker.drain>) {
      for (let round = 0; round < 40; round++) {
        yield* work;
        // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- its Git runs in child processes, and half these tests are about t3 doing nothing, which no event marks.
        yield* TestClock.withLive(Effect.sleep("5 millis"));
      }
    });
    const settle = settleWith(worker.drain());
    /** The same while a test holds the thread's lock, which some of the worker's jobs wait for. */
    const settleLocked = settleWith(Effect.succeed(0));
    const claude = (...frames: ReadonlyArray<SDKMessage>) =>
      Effect.andThen(Queue.offerAll(sdkMessages, frames), settle);
    /** Claude takes the newest prompt up. */
    const answers = (text: string) => says(text, { user_message_uuid: prompts.at(-1) });
    /** What the fault did to a run: its row written back as it was while it ran. */
    const setBack = Effect.fnUntraced(function* (
      id: string,
      also: Partial<OrchestrationV2Run> = {},
    ) {
      const run = (yield* projection).runs.find((candidate) => candidate.userMessageId === id);
      assert.ok(run !== undefined);
      assert.equal(run.status, "completed");
      yield* eventSink.writeWithEffects({
        effects: [],
        events: [
          {
            id: `event:set-back:${id}` as EventId,
            type: "run.updated",
            threadId,
            runId: run.id,
            nodeId: run.rootNodeId!,
            providerInstanceId: run.providerInstanceId,
            occurredAt: yield* DateTime.now,
            payload: { ...run, status: "running", completedAt: null, ...also },
          },
        ],
      });
    });
    return {
      projection,
      read: orchestrator.getThreadProjection,
      createThread,
      dispatch,
      send,
      withdraw,
      statusOf,
      settle,
      settleLocked,
      claude,
      answers,
      setBack,
      write: (event: Omit<OrchestrationV2DomainEvent, "id">) =>
        eventSink.write({
          events: [
            { ...event, id: `event:test:${++written}` as EventId } as OrchestrationV2DomainEvent,
          ],
        }),
      endedTurns: endedTurns!,
      prompts,
      duringCapture: (effect: Effect.Effect<void>) => {
        duringCapture = effect;
      },
      duringWithdrawal: (effect: Effect.Effect<void>) => {
        duringWithdrawal = effect;
      },
    };
  });
  return { world, registry, wrapProjectionStore };
});

type World = Effect.Success<Effect.Success<ReturnType<typeof makeWorld>>["world"]>;
const inWorld = <E>(test: (world: World) => Effect.Effect<void, E>) =>
  Effect.gen(function* () {
    const { world, registry, wrapProjectionStore } = yield* makeWorld();
    yield* Effect.flatMap(world, test).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry({ name: "missed-turn-end" }, registry, {
          runEffectWorker: false,
          runContinuationWorker: true,
          wrapProjectionStore,
        }),
      ),
    );
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        IdAllocator.layer,
        McpProviderSessions.layer,
        NodeServices.layer,
        NodeCrypto.layer,
      ),
    ),
  );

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
