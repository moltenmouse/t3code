// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
/** t3's own orchestrator and Claude adapter; only Claude's frames are made up, as its CLI 2.1.322 sends them. */
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import type { SDKMessage } from "@anthropic-ai/claude-agent-sdk";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterAll, assert, beforeAll } from "@effect/vitest";
import {
  ClaudeSettings,
  CommandId,
  type EventId,
  MessageId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  ProjectId,
  ProviderInstanceId,
  type RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import type * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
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
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as MissedTurnEnd from "./missedTurnEnd.ts";

/** Points t3 at an aiva.json for a file's tests. */
export const useAivaJson = () => {
  const aivaJson = NodePath.join(
    NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "claude-world-")),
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
};

const settings = Schema.decodeSync(ClaudeSettings)({});
const sessionId = "claude-world";
export const threadId = ThreadId.make("thread:claude-world");
const modelSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-sonnet-4-6",
};
let nextFrame = 0;
export const frame = (value: Record<string, unknown>): SDKMessage =>
  ({ uuid: `frame-${++nextFrame}`, session_id: sessionId, ...value }) as unknown as SDKMessage;

export const state = (value: "idle" | "running" | "requires_action") =>
  frame({ type: "system", subtype: "session_state_changed", state: value });
export const says = (text: string, extra: Record<string, unknown> = {}) =>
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
export const result = (extra: Record<string, unknown> = {}) =>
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
export const background = (
  subtype: "task_started" | "task_notification",
  taskType = "local_bash",
) =>
  frame({
    type: "system",
    subtype,
    task_id: "build",
    tool_use_id: "tool-build",
    ...(subtype === "task_started"
      ? { description: "Background build", is_backgrounded: true, task_type: taskType }
      : { status: "completed", output_file: "/tmp/build.output", summary: "Build completed" }),
  });

const makeWorld = Effect.fn("claudeWorld.makeWorld")(function* (restarted: boolean) {
  const cwd = yield* checkpointWorkspace("claude-world");
  /** One for each Claude process opened; the newest is the one that runs. */
  const processes: Array<Queue.Queue<SDKMessage, Cause.Done>> = [];
  const interrupted = new Set<Queue.Queue<SDKMessage, Cause.Done>>();
  const closed = new Set<Queue.Queue<SDKMessage, Cause.Done>>();
  /** What a stopped Claude still says before it's gone; undefined leaves it running until t3 closes. */
  let closing: ReadonlyArray<SDKMessage> | undefined;
  /** Whether a closed Claude takes no more input but doesn't go away. */
  let lingers = false;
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
  let duringWrite:
    | { readonly type: OrchestrationV2DomainEvent["type"]; readonly effect: Effect.Effect<void> }
    | undefined;
  /** Holds up the next write of the session or its thread, which t3 stores as it passes Claude's events on. */
  const wrapEventSink = (sink: EventSink.EventSinkV2Shape): EventSink.EventSinkV2Shape => {
    const first = (events: ReadonlyArray<{ readonly type: string }>) =>
      Effect.suspend(() => {
        const held = duringWrite;
        if (held === undefined || !events.some((event) => event.type === held.type))
          return Effect.void;
        duringWrite = undefined;
        return held.effect;
      });
    return {
      ...sink,
      write: (input) => Effect.andThen(first(input.events), sink.write(input)),
      writeIfRunCurrent: (input) =>
        Effect.andThen(first(input.events), sink.writeIfRunCurrent(input)),
    };
  };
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
            Effect.map(
              Effect.tap(Queue.unbounded<SDKMessage, Cause.Done>(), (sdkMessages) =>
                Effect.sync(() => void processes.push(sdkMessages)),
              ),
              (sdkMessages) => ({
                messages: Stream.fromQueue(sdkMessages),
                // What is sent to a closed one is lost, as the SDK's closed input loses it.
                offer: (message) =>
                  Effect.sync(() => {
                    if (!closed.has(sdkMessages)) prompts.push(message.uuid ?? "");
                  }),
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
                interrupt: Effect.suspend(() => {
                  interrupted.add(sdkMessages);
                  return Queue.offerAll(sdkMessages, closing ?? []);
                }).pipe(Effect.asVoid),
                close: Effect.gen(function* () {
                  if (closing === undefined || closed.has(sdkMessages)) return;
                  closed.add(sdkMessages);
                  if (!interrupted.has(sdkMessages)) yield* Queue.offerAll(sdkMessages, closing);
                  if (!lingers) yield* Queue.end(sdkMessages);
                }),
              }),
            ),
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
        projectId: ProjectId.make("project:claude-world"),
        title: "Claude world",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: cwd,
        createdBy: "user",
        creationSource: "web",
      });
    if (restarted) yield* orchestrator.resumeQueuedRuns;
    else yield* createThread(threadId);
    let written = 0;
    const projection = orchestrator.getThreadProjection(threadId);
    /** A person's message, sent the way the app does when the session is busy. */
    const dispatch = (id: string, model?: string) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(id),
        threadId,
        messageId: MessageId.make(id),
        text: `Message ${id}`,
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        ...(model === undefined ? {} : { modelSelection: { ...modelSelection, model } }),
        createdBy: "user",
        creationSource: "web",
      });
    /** A Stop of a Claude that lingers: t3 gives up waiting for it. */
    const stopLingering = Effect.fnUntraced(function* (...frames: ReadonlyArray<SDKMessage>) {
      closing = frames;
      lingers = true;
      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make(`stop:${++written}`),
        threadId,
      });
      const waiting = yield* Effect.forkChild(worker.drain());
      yield* settleLocked;
      yield* TestClock.adjust("10 seconds");
      yield* Fiber.join(waiting);
      lingers = false;
      yield* settle;
    });
    /** What the Claude before this one still says, and that it's gone at last. */
    const goesAtLast = (...frames: ReadonlyArray<SDKMessage>) =>
      Queue.offerAll(processes.at(-2)!, frames).pipe(
        Effect.andThen(Queue.end(processes.at(-2)!)),
        Effect.andThen(settle),
      );
    /** A person's Stop, and what Claude still says as it closes; `before` is what it says until t3 gets to it. */
    const stop = Effect.fnUntraced(function* (
      frames: ReadonlyArray<SDKMessage>,
      before: ReadonlyArray<SDKMessage> = [],
      then: Effect.Effect<unknown, Orchestrator.OrchestratorV2Error> = Effect.void,
    ) {
      closing = frames;
      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make(`stop:${++written}`),
        threadId,
      });
      if (before.length > 0) {
        yield* Queue.offerAll(processes.at(-1)!, before);
        yield* settleLocked;
      }
      yield* then;
      yield* settle;
    });
    const send = (id: string, model?: string) =>
      Effect.andThen(dispatch(id, model), worker.drain());
    /** Written into the turn that runs. */
    const steer = Effect.fnUntraced(function* (
      id: string,
      type: "steer_active" | "restart_active" = "steer_active",
    ) {
      const run = (yield* projection).runs.find((candidate) => candidate.status === "running");
      assert.ok(run !== undefined);
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(id),
        threadId,
        messageId: MessageId.make(id),
        text: `Message ${id}`,
        attachments: [],
        dispatchMode: { type, targetRunId: run.id },
        createdBy: "user",
        creationSource: "web",
      });
      yield* worker.drain();
    });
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
        // Real time: its Git runs in child processes, and half these tests are about t3 doing nothing, which no event marks.
        yield* TestClock.withLive(Effect.sleep("5 millis"));
      }
    });
    const settle = settleWith(worker.drain());
    /** The same while a test holds the thread's lock, which some of the worker's jobs wait for. */
    const settleLocked = settleWith(Effect.succeed(0));
    const claude = (...frames: ReadonlyArray<SDKMessage>) =>
      Effect.andThen(Queue.offerAll(processes.at(-1)!, frames), settle);
    /** Claude's program ends by itself, after these. */
    const dies = (...frames: ReadonlyArray<SDKMessage>) =>
      Queue.offerAll(processes.at(-1)!, frames).pipe(
        Effect.andThen(Queue.end(processes.at(-1)!)),
        Effect.andThen(settle),
      );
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
      steer,
      stop,
      stopLingering,
      goesAtLast,
      opened: () => processes.length,
      /** What Claude says from now on when t3 closes it, if that isn't by `stop`. */
      closesWith: (...frames: ReadonlyArray<SDKMessage>) => {
        closing = frames;
      },
      withdraw,
      statusOf,
      settle,
      settleLocked,
      claude,
      dies,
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
      duringWrite: (
        type: "provider-session.updated" | "provider-thread.updated",
        effect: Effect.Effect<void>,
      ) => {
        duringWrite = { type, effect };
      },
    };
  });
  return { world, registry, wrapProjectionStore, wrapEventSink };
});

export type World = Effect.Success<Effect.Success<ReturnType<typeof makeWorld>>["world"]>;
/** Runs a test, and another on the same database after a restart of t3. */
export const inWorld = <E, E2 = never>(
  test: (world: World) => Effect.Effect<void, E>,
  afterRestart?: (world: World) => Effect.Effect<void, E2>,
) =>
  Effect.gen(function* () {
    const layerDatabase = Layer.succeedContext(yield* Layer.build(SqlitePersistence.layerMemory));
    const run = Effect.fnUntraced(function* <E3>(
      play: (world: World) => Effect.Effect<void, E3>,
      restarted: boolean,
    ) {
      const { world, registry, wrapProjectionStore, wrapEventSink } = yield* makeWorld(restarted);
      yield* Effect.flatMap(world, play).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry({ name: "claude-world" }, registry, {
            databaseLayer: layerDatabase,
            runEffectWorker: false,
            runContinuationWorker: true,
            recoverOnStartup: restarted,
            wrapProjectionStore,
            wrapEventSink,
          }),
        ),
      );
    });
    yield* run(test, false);
    if (afterRestart !== undefined) yield* run(afterRestart, true);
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
