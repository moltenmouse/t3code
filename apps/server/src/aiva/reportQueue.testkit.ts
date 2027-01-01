// Test kit for P51: a parent with delegated children on t3's real orchestrator and store, no provider.
// Turns are played by writing what a provider run would.
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  ContextTransferId,
  EventId,
  MessageId,
  type ModelSelection,
  NodeId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import type * as SqlClient from "effect/sql/SqlClient";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../config.ts";
import * as McpSessionRegistryTestkit from "../mcp/McpSessionRegistry.testkit.ts";
import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderContinuationService from "../orchestration-v2/ProviderContinuationService.ts";
import * as ProviderRuntimeRecoveryService from "../orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as ProviderTurnStartServiceTestkit from "../orchestration-v2/ProviderTurnStartService.testkit.ts";
import * as RuntimeLayer from "../orchestration-v2/runtimeLayer.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ProjectEnrichmentService from "../project/ProjectEnrichmentService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import * as ModelManifest from "../provider/ModelManifest.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SourceControlProviderRegistry from "../sourceControl/SourceControlProviderRegistry.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";

const layerPlatformTest = Layer.merge(
  Layer.mergeAll(NodeServices.layer, NodeCrypto.layer),
  Layer.mock(SourceControlProviderRegistry.SourceControlProviderRegistry)({
    resolveLink: () => Effect.die("unused title link"),
  }),
);

const layerServerConfig = ServerConfig.layerTest(process.cwd(), {
  prefix: "t3-aiva-report-queue-",
});

const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
} satisfies ModelSelection;

const layerVcsDriverRegistryTest = VcsDriverRegistry.layer.pipe(
  Layer.provide(VcsProcess.layer),
  Layer.provide(layerServerConfig),
  Layer.provide(layerPlatformTest),
);

const layerCheckpointStoreTest = CheckpointStore.layer.pipe(
  Layer.provide(layerVcsDriverRegistryTest),
);

/** An account with another provider than the sessions here use. */
export const otherAccount = {
  instanceId: ProviderInstanceId.make("cursor"),
  model: "auto",
} satisfies ModelSelection;

/** A model a running turn can't change to: it refuses a message that asks for it. */
export const refusedModel = "refused";

/** What the agent can do; an agent may take a message only by stopping its turn and starting again (`onlyRestarts`). */
let capabilities: OrchestrationV2ProviderCapabilities = CodexProviderCapabilitiesV2;
/** Whether the provider has ended its turn (`closed`): it takes no message into it. */
let over = false;

const driver = ProviderDriverKind.make("codex");
const orchestrationAdapter = {
  instanceId: modelSelection.instanceId,
  driver,
  getCapabilities: () => Effect.sync(() => capabilities),
  planSelectionTransition: ({ target }: { readonly target: ModelSelection }) =>
    Effect.succeed(
      target.model === refusedModel
        ? { type: "reject", reason: "Not in a running session." }
        : { type: "apply_on_next_turn" },
    ),
  // Enough of a session for t3 to take a steer; nothing runs in it.
  openSession: (input: { readonly providerSessionId: ProviderSessionId }) =>
    DateTime.now.pipe(
      Effect.map((now) => ({
        instanceId: modelSelection.instanceId,
        driver,
        providerSessionId: input.providerSessionId,
        providerSession: {
          id: input.providerSessionId,
          driver,
          providerInstanceId: modelSelection.instanceId,
          status: "ready",
          cwd: process.cwd(),
          model: modelSelection.model,
          capabilities,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
        events: Stream.never,
        steerTurn: () => (over ? Effect.fail("The turn is over.") : Effect.void),
      })),
    ),
} as unknown as ProviderAdapter.ProviderAdapterV2["Service"];
const providerInstance = {
  instanceId: modelSelection.instanceId,
  driverKind: driver,
  continuationIdentity: {
    driverKind: driver,
    continuationKey: "codex:test",
  },
  displayName: "Codex test",
  enabled: true,
  snapshot: { getSnapshot: Effect.succeed({}) } as unknown as ProviderInstance["snapshot"],
  orchestrationAdapter,
  textGeneration: {} as ProviderInstance["textGeneration"],
} satisfies ProviderInstance;

const otherDriver = ProviderDriverKind.make("cursor");
const otherInstance = {
  ...providerInstance,
  instanceId: otherAccount.instanceId,
  driverKind: otherDriver,
  continuationIdentity: { driverKind: otherDriver, continuationKey: "cursor:test" },
  orchestrationAdapter: {
    ...orchestrationAdapter,
    instanceId: otherAccount.instanceId,
    driver: otherDriver,
  } as typeof orchestrationAdapter,
} satisfies ProviderInstance;
const instances = [providerInstance, otherInstance];

/** Something that happens while t3 dispatches: as it next looks at the provider. */
let meanwhile: Effect.Effect<unknown> | undefined;
const look = Effect.suspend(() => {
  const event = meanwhile ?? Effect.void;
  meanwhile = undefined;
  return event;
});

const layerTestProviderInstanceRegistry = Layer.merge(
  ModelManifest.layerTest,
  Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
    getInstance: (instanceId) =>
      Effect.as(
        look,
        instances.find((instance) => instance.instanceId === instanceId),
      ),
    listInstances: Effect.succeed(instances),
    listUnavailable: Effect.succeed([]),
    streamChanges: Stream.empty,
    subscribeChanges: Effect.never,
  }),
);

const makeLayer = <E, R>(layerDatabase: Layer.Layer<SqlClient.SqlClient, E, R>) =>
  Layer.mergeAll(
    RuntimeLayer.layer,
    RuntimeLayer.layerEventSink,
    ThreadCommandExecutor.layer,
    EffectOutbox.layer,
  ).pipe(
    Layer.provideMerge(Layer.merge(RuntimeLayer.layerProjectService, WorktreeSetupTracker.layer)),
    Layer.provide(
      Layer.mock(WorkspacePaths.WorkspacePaths)({
        normalizeWorkspaceRoot: (workspaceRoot) => Effect.succeed(workspaceRoot),
      }),
    ),
    Layer.provide(ProviderTurnStartServiceTestkit.layer),
    Layer.provide(
      Layer.succeed(ProjectEnrichmentService.ProjectEnrichmentService, {
        peek: () =>
          Effect.succeed({
            repositoryIdentity: null,
            faviconPath: null,
            repositoryIdentityResolved: false,
          }),
        request: () => Effect.void,
        readRepositoryIdentity: () => Effect.succeed(null),
        getAvailable: () =>
          Effect.succeed({
            repositoryIdentity: null,
            faviconPath: null,
            repositoryIdentityResolved: false,
          }),
        invalidate: () => Effect.void,
        refreshRepositoryIdentity: () => Effect.void,
        subscribeChanges: Effect.never,
      }),
    ),
    Layer.provide(McpSessionRegistryTestkit.layer),
    Layer.provide(McpProviderSessions.layer),
    Layer.provide(layerDatabase),
    Layer.provide(layerCheckpointStoreTest),
    Layer.provide(layerServerConfig),
    Layer.provideMerge(ServerSettings.layerTest({ continueThreadsAfterServerUpdate: true })),
    Layer.provide(layerTestProviderInstanceRegistry),
    Layer.provide(layerPlatformTest),
  );

/** What the worker that sends a parent its reports waits for before it takes the next one on. */
let heldUp: Effect.Effect<unknown> = Effect.void;
const layerContinuationRequests = Layer.effect(
  ProviderContinuationRequests.ProviderContinuationRequests,
  Effect.map(ProviderContinuationRequests.ProviderContinuationRequests, (requests) => ({
    ...requests,
    take: requests.take.pipe(Effect.tap(() => Effect.suspend(() => heldUp))),
  })),
).pipe(Layer.provide(ProviderContinuationRequests.layer));

/** The orchestrator, with t3's own worker that sends a parent its reports. */
export const layerReportQueue = <E, R>(database: Layer.Layer<SqlClient.SqlClient, E, R>) =>
  ProviderContinuationService.layer.pipe(
    Layer.provide(Layer.merge(layerContinuationRequests, IdAllocator.layer)),
    Layer.provideMerge(makeLayer(database)),
  );

type Sent = "quiet" | "mail" | "agent" | "person" | "parent";

/** A parent whose first turn has ended, and what can happen to it and its children. */
export const makeWorld = Effect.fn("reportQueue.makeWorld")(function* (name: string) {
  capabilities = CodexProviderCapabilitiesV2;
  over = false;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const sink = yield* EventSink.EventSinkV2;
  const projects = yield* ProjectService.ProjectService;
  const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const outbox = yield* EffectOutbox.EffectOutboxV2;
  const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
  const recovery = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
  const settings = yield* ServerSettings.ServerSettingsService;
  const threadIds: Array<ThreadId> = [];
  const parent = ThreadId.make(`thread:${name}`);
  const projectId = ProjectId.make(`project:${name}`);
  let count = 0;
  const next = (what: string) => `${what}:${name}:${++count}`;
  const commandId = () => CommandId.make(next("command"));
  const write = (events: ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">>) =>
    sink.write({
      events: events.map(
        (event) => ({ ...event, id: EventId.make(next("event")) }) as OrchestrationV2DomainEvent,
      ),
    });
  const read = (threadId: ThreadId) => orchestrator.getThreadProjection(threadId);
  const scope = { driver, providerInstanceId: modelSelection.instanceId };

  const thread = (threadId: ThreadId, title: string) => ({
    type: "thread.create" as const,
    createdBy: "user" as const,
    creationSource: "web" as const,
    commandId: CommandId.make(next("create")),
    threadId,
    projectId,
    title,
    modelSelection,
    runtimeMode: "full-access" as const,
    interactionMode: "default" as const,
    branch: null,
    worktreePath: null,
  });
  yield* projects.create({
    commandId: CommandId.make(next("project")),
    projectId,
    title: name,
    workspaceRoot: `/workspace/${name}`,
  });
  yield* orchestrator.dispatch(thread(parent, name));

  /** What a provider run writes as it starts or ends, with its answer. */
  const play = Effect.fn("reportQueue.play")(function* (
    run: OrchestrationV2Run,
    status: OrchestrationV2Run["status"],
    text?: string,
    failure?: "provider" | "limit",
  ) {
    const now = yield* DateTime.now;
    const current = (yield* read(run.threadId)).runs.find((row) => row.id === run.id) ?? run;
    const at = { ...scope, threadId: run.threadId, runId: run.id, occurredAt: now };
    const messageId = MessageId.make(next("answer"));
    // A provider run writes the run as it had it, without its cohort (RunExecutionService).
    const { delegatedCompletion: _cohort, ...started } = run;
    const { providerTurns } = yield* read(run.threadId);
    yield* write([
      ...(status === "running"
        ? []
        : providerTurns
            .filter(
              (turn) => turn.runAttemptId === run.activeAttemptId && turn.status === "running",
            )
            .map((turn) => ({
              ...at,
              type: "provider-turn.updated" as const,
              payload: { ...turn, status: "completed" as const, completedAt: now },
            }))),
      ...(text === undefined
        ? []
        : [
            {
              ...at,
              type: "message.updated" as const,
              payload: {
                createdBy: "agent" as const,
                creationSource: "provider" as const,
                id: messageId,
                threadId: run.threadId,
                runId: run.id,
                nodeId: run.rootNodeId,
                role: "assistant" as const,
                text,
                attachments: [],
                streaming: false,
                createdAt: now,
                updatedAt: now,
              },
            },
            {
              ...at,
              type: "turn-item.updated" as const,
              payload: {
                id: TurnItemId.make(next("item")),
                threadId: run.threadId,
                runId: run.id,
                nodeId: run.rootNodeId,
                providerThreadId: run.providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: run.ordinal * 100 + 50,
                status: "completed" as const,
                title: null,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                type: "assistant_message" as const,
                messageId,
                text,
                streaming: false,
              },
            },
          ]),
      ...(failure === undefined
        ? []
        : [
            {
              ...at,
              type: "turn-item.updated" as const,
              payload: {
                id: TurnItemId.make(next("item")),
                threadId: run.threadId,
                runId: run.id,
                nodeId: run.rootNodeId,
                providerThreadId: run.providerThreadId,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: run.ordinal * 100 + 60,
                status: "failed" as const,
                title: null,
                startedAt: now,
                completedAt: now,
                updatedAt: now,
                type: "error" as const,
                failure: {
                  class:
                    failure === "limit" ? ("usage_limit" as const) : ("provider_error" as const),
                  message: failure === "limit" ? "Out of usage." : "The connection was lost.",
                  code: null,
                  retryable: null,
                  ...(failure === "limit"
                    ? { resetAt: DateTime.formatIso(DateTime.add(now, { hours: 5 })) }
                    : {}),
                },
              },
            },
          ]),
      {
        ...at,
        type: "run.updated" as const,
        payload: {
          ...started,
          status,
          startedAt: current.startedAt ?? (status === "cancelled" ? null : now),
          completedAt: status === "running" ? null : now,
        },
      },
    ]);
  });

  /** A run of a thread nobody dispatched: a turn from before the test. */
  const seedRun = Effect.fn("reportQueue.seedRun")(function* (
    threadId: ThreadId,
    ordinal: number,
    status: "running" | "completed",
    selection: ModelSelection = modelSelection,
  ) {
    const now = yield* DateTime.now;
    const runId = RunId.make(next("run"));
    const rootNodeId = NodeId.make(next("root"));
    const providerThreadId = ProviderThreadId.make(`provider-thread:${threadId}`);
    const at = { ...scope, threadId, runId, nodeId: rootNodeId, occurredAt: now };
    const run: OrchestrationV2Run = {
      id: runId,
      threadId,
      ordinal,
      providerInstanceId: selection.instanceId,
      modelSelection: selection,
      providerThreadId,
      userMessageId: MessageId.make(next("prompt")),
      rootNodeId,
      activeAttemptId: null,
      status,
      requestedAt: now,
      startedAt: now,
      completedAt: status === "running" ? null : now,
      checkpointId: null,
      contextHandoffId: null,
    };
    yield* write([
      {
        ...at,
        type: "provider-thread.updated" as const,
        payload: {
          id: providerThreadId,
          ...scope,
          providerSessionId: null,
          appThreadId: threadId,
          ownerNodeId: null,
          nativeThreadRef: { driver, nativeId: `native:${threadId}`, strength: "strong" as const },
          nativeConversationHeadRef: null,
          status: status === "running" ? ("active" as const) : ("idle" as const),
          firstRunOrdinal: 1,
          lastRunOrdinal: ordinal,
          handoffIds: [],
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
        },
      },
      { ...at, type: "run.updated" as const, payload: run },
      {
        ...at,
        type: "node.updated" as const,
        payload: {
          id: rootNodeId,
          threadId,
          runId,
          parentNodeId: null,
          rootNodeId,
          kind: "root_turn" as const,
          status,
          countsForRun: true,
          providerThreadId,
          providerTurnId: null,
          nativeItemRef: null,
          runtimeRequestId: null,
          checkpointScopeId: null,
          startedAt: now,
          completedAt: status === "running" ? null : now,
        },
      },
    ]);
    return run;
  });

  /** What t3 writes of a person's Stop. */
  const stopped = Effect.fn("reportQueue.stopped")(function* (run: OrchestrationV2Run) {
    const now = yield* DateTime.now;
    yield* write([
      {
        ...scope,
        threadId: run.threadId,
        runId: run.id,
        occurredAt: now,
        type: "turn-item.updated" as const,
        payload: {
          id: TurnItemId.make(next("item")),
          threadId: run.threadId,
          runId: run.id,
          nodeId: run.rootNodeId,
          providerThreadId: run.providerThreadId,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: run.ordinal * 100 + 70,
          status: "completed" as const,
          title: null,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
          type: "run_interrupt_request" as const,
          message: "Stop",
        },
      },
    ]);
  });

  /** The work a turn leaves going in the background, or that all of it has ended. */
  const background = Effect.fn("reportQueue.background")(function* (
    run: OrchestrationV2Run,
    going: boolean,
  ) {
    const now = yield* DateTime.now;
    const providerThread = (yield* read(run.threadId)).providerThreads.find(
      (row) => row.id === run.providerThreadId,
    )!;
    yield* write([
      {
        ...scope,
        threadId: run.threadId,
        occurredAt: now,
        type: "provider-thread.updated" as const,
        payload: {
          ...providerThread,
          pendingBackgroundTasks: going
            ? [{ taskId: "tests", kind: "background_task" as const, runId: run.id }]
            : [],
          updatedAt: now,
        },
      },
    ]);
  });

  /**
   * A sub-session (of the parent, or of one of its children) whose task ended and was reported before the test, or
   * that is still at its first one.
   */
  const child = Effect.fn("reportQueue.child")(function* (
    title: string,
    owner: OrchestrationV2Run,
    status: "running" | "completed" = "completed",
  ) {
    const above = owner.threadId;
    const now = yield* DateTime.now;
    const threadId = ThreadId.make(`thread:${name}:${title}`);
    const taskId = NodeId.make(`node:${name}:${title}`);
    yield* orchestrator.dispatch(thread(threadId, title));
    threadIds.push(threadId);
    const created = (yield* read(threadId)).thread;
    yield* write([
      {
        type: "thread.metadata-updated" as const,
        threadId,
        occurredAt: now,
        payload: {
          ...created,
          lineage: {
            parentThreadId: above,
            relationshipToParent: "subagent" as const,
            rootThreadId: parent,
          },
          forkedFrom: { type: "node" as const, nodeId: taskId },
        },
      },
    ]);
    const run = yield* seedRun(threadId, 1, status);
    const task: OrchestrationV2Subagent = {
      id: taskId,
      threadId: above,
      runId: owner.id,
      parentNodeId: owner.rootNodeId!,
      origin: "app_owned",
      createdBy: "agent",
      ...scope,
      providerThreadId: null,
      childThreadId: threadId,
      nativeTaskRef: null,
      prompt: `Be ${title}.`,
      title,
      model: null,
      completionWake: "always",
      completionDelivery: { state: "delivered", observedByRunId: null },
      status: "completed",
      result: `${title} is ready.`,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
    };
    if (status === "running") {
      const { completionDelivery: _none, ...open } = task;
      yield* write([
        {
          ...scope,
          type: "subagent.updated" as const,
          threadId: above,
          occurredAt: now,
          payload: { ...open, status, result: null, completedAt: null },
        },
      ]);
      return { threadId, taskId, title };
    }
    yield* write([
      {
        ...scope,
        type: "subagent.updated" as const,
        threadId: above,
        occurredAt: now,
        payload: task,
      },
      {
        ...scope,
        type: "context-transfer.created" as const,
        threadId: above,
        occurredAt: now,
        payload: {
          id: ContextTransferId.make(next("transfer")),
          type: "subagent_result" as const,
          sourceThreadId: threadId,
          targetThreadId: above,
          sourcePoint: { threadId, runId: run.id },
          basePoint: null,
          sourceProviderInstanceId: modelSelection.instanceId,
          targetProviderInstanceId: modelSelection.instanceId,
          targetRunId: owner.id,
          status: "consumed" as const,
          resolution: null,
          createdBy: "system" as const,
          error: null,
          createdAt: now,
          updatedAt: now,
          consumedAt: now,
        },
      },
    ]);
    return { threadId, taskId, title };
  });

  /** A follow-up of a finished child that runs on in the parent, though no run of the child has it. */
  const lostTask = Effect.fn("reportQueue.lostTask")(function* (of: {
    readonly threadId: ThreadId;
    readonly taskId: NodeId;
  }) {
    const now = yield* DateTime.now;
    const above = yield* read(parent);
    const { completionDelivery: _none, ...task } = above.subagents.find(
      (row) => row.id === of.taskId,
    )!;
    const id = NodeId.make(next("lost"));
    yield* write([
      {
        ...scope,
        type: "subagent.updated" as const,
        threadId: parent,
        occurredAt: now,
        payload: { ...task, id, status: "running", result: null, completedAt: null },
      },
    ]);
    return id;
  });

  /** Sends as Aiva's sidecar, an agent's tools or a person's app does; the run it started or queued. */
  const send = Effect.fn("reportQueue.send")(function* (
    threadId: ThreadId,
    from: Sent,
    text: string,
    mode:
      | "start_immediately"
      | "queue_after_active"
      | { readonly steer: RunId } = "start_immediately",
    model?: string | ModelSelection,
  ) {
    const key = next(from).replaceAll(":", "-");
    const request =
      from === "quiet" ? `aiva-quiet-${key}` : from === "mail" ? `aiva-wake-${key}` : key;
    const messageId = MessageId.make(
      from === "person" ? `message:${key}` : `message:mcp:test:thread-send:${request}`,
    );
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      createdBy: from === "person" ? "user" : "agent",
      creationSource: from === "person" ? "web" : "mcp",
      commandId: CommandId.make(`command:mcp:test:thread-send:${request}`),
      threadId,
      ...(from === "parent" ? { senderThreadId: parent } : {}),
      ...(model === undefined
        ? {}
        : {
            modelSelection: typeof model === "string" ? { ...modelSelection, model } : model,
          }),
      messageId,
      text,
      attachments: [],
      dispatchMode:
        typeof mode === "string"
          ? { type: mode }
          : { type: "steer_active", targetRunId: mode.steer },
    });
    const projection = yield* read(threadId);
    const message = projection.messages.find((row) => row.id === messageId);
    return projection.runs.find((run) => run.id === message?.runId)!;
  });

  /** Claude says its background work has ended: a turn of its own, behind the one that runs. */
  const wake = Effect.fn("reportQueue.wake")(function* (threadId: ThreadId) {
    const messageId = MessageId.make(next("wake"));
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      createdBy: "agent",
      creationSource: "provider",
      commandId: CommandId.make(`provider-continuation:${messageId}`),
      threadId,
      messageId,
      text: "Background task completed.",
      notification: {
        source: { kind: "background_task" },
        outcome: "completed",
        summary: "The tests ended.",
      },
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
    });
    return (yield* read(threadId)).runs.find((run) => run.userMessageId === messageId)!;
  });

  /** Waits for t3's reactions, which run beside the test. */
  const until = <E, R>(what: string, done: Effect.Effect<boolean, E, R>) =>
    Effect.gen(function* () {
      for (let tries = 0; tries < 400; tries += 1) {
        if (yield* done) return;
        yield* Effect.sleep("25 millis");
      }
      return yield* Effect.die(new Error(`didn't happen: ${what}`));
    });

  /** A session's reports waiting in its queue, oldest first. */
  const reportsWaitingIn = (threadId: ThreadId) =>
    read(threadId).pipe(
      Effect.map((projection) =>
        projection.runs
          .filter((run) => run.status === "queued")
          .flatMap((run) => {
            const message = projection.messages.find((row) => row.id === run.userMessageId);
            return message?.delegatedCompletion === undefined ? [] : [{ run, message }];
          }),
      ),
    );
  const waitingReports = reportsWaitingIn(parent);

  /** t3's worker sends what was written into turns; no turn is started, as no provider runs. */
  const deliver = Effect.gen(function* () {
    const startNone = Effect.forEach([parent, ...threadIds], (threadId) =>
      outbox.cancelUnsettled({
        threadId,
        effectTypes: ["provider-turn.start", "provider-turn.restart"],
        reason: "no provider",
      }),
    );
    yield* startNone;
    while (yield* worker.runOnce()) yield* startNone;
  });

  /** t3's worker does the next thing it has to. A turn it starts fails: the project's folder isn't there. */
  const work = worker.runOnce();

  /** A live provider turn for a run that runs. */
  const open = Effect.fn("reportQueue.open")(function* (run: OrchestrationV2Run) {
    const { threadId } = run;
    const now = yield* DateTime.now;
    const providerSessionId = ProviderSessionId.make(`provider-session:${threadId}`);
    const { providerThreads, providerTurns } = yield* read(threadId);
    const providerThread = providerThreads.find((row) => row.id === run.providerThreadId)!;
    yield* sessions.open({
      threadId,
      providerSessionId,
      modelSelection,
      runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: process.cwd() },
    } as unknown as Parameters<typeof sessions.open>[0]);
    const at = { ...scope, threadId, runId: run.id, occurredAt: now };
    yield* write([
      {
        ...at,
        type: "provider-thread.updated" as const,
        payload: { ...providerThread, providerSessionId, status: "active" as const },
      },
      {
        ...at,
        type: "provider-turn.updated" as const,
        payload: {
          id: ProviderTurnId.make(next("provider-turn")),
          providerThreadId: providerThread.id,
          nodeId: run.rootNodeId!,
          runAttemptId: run.activeAttemptId,
          nativeTurnRef: null,
          ordinal: providerTurns.length + 1,
          status: "running" as const,
          startedAt: now,
          completedAt: null,
        },
      },
    ]);
  });

  /** Writes into a child's running turn, which takes it. */
  const steer = Effect.fn("reportQueue.steer")(function* (
    into: OrchestrationV2Run,
    from: Sent,
    text: string,
    parked = false,
  ) {
    const { threadId } = into;
    // Parked: sent before the provider's turn was open, and taken up by it.
    if (parked) yield* send(threadId, from, text, { steer: into.id });
    yield* open(into);
    if (!parked) yield* send(threadId, from, text, { steer: into.id });
    yield* until(
      "the turn has the message",
      read(threadId).pipe(
        Effect.map((after) =>
          after.messages.some((row) => row.text === text && row.runId === into.id),
        ),
      ),
    );
    yield* deliver;
  });
  /** The provider has ended the turn of `run`, which t3 hasn't yet. */
  const closed = Effect.fn("reportQueue.closed")(function* (run: OrchestrationV2Run) {
    over = true;
    const now = yield* DateTime.now;
    const { providerTurns } = yield* read(run.threadId);
    yield* write(
      providerTurns
        .filter((turn) => turn.runAttemptId === run.activeAttemptId && turn.status === "running")
        .map((turn) => ({
          ...scope,
          threadId: run.threadId,
          runId: run.id,
          occurredAt: now,
          type: "provider-turn.updated" as const,
          payload: { ...turn, status: "completed" as const, completedAt: now },
        })),
    );
  });
  /** The provider holds a message written into a running turn, and hasn't said it read it. */
  const unread = Effect.fn("reportQueue.unread")(function* (
    into: OrchestrationV2Run,
    text: string,
  ) {
    const item = (yield* read(into.threadId)).turnItems.find(
      (row) => row.type === "user_message" && row.runId === into.id && row.text === text,
    )!;
    yield* write([
      {
        ...scope,
        threadId: into.threadId,
        runId: into.id,
        occurredAt: yield* DateTime.now,
        type: "turn-item.updated" as const,
        payload: { ...item, status: "pending" as const, completedAt: null },
      },
    ]);
  });
  /** Has `event` happen while t3 dispatches the next command, once it has read what it needs. */
  const during = <E>(event: Effect.Effect<unknown, E>) =>
    Effect.sync(() => {
      meanwhile = Effect.orDie(event);
    });
  /** Reports noted on a turn don't go into the parent's queue until `event` has happened. */
  const holdReportsFor = <E>(event: Effect.Effect<unknown, E>) =>
    Effect.sync(() => {
      heldUp = Effect.orDie(event).pipe(Effect.andThen(Effect.sync(() => (heldUp = Effect.void))));
    });
  /** The agent here takes a message into a running turn only by stopping it and starting again. */
  const onlyRestarts = Effect.sync(() => {
    const { turns } = CodexProviderCapabilitiesV2;
    capabilities = {
      ...CodexProviderCapabilitiesV2,
      turns: { ...turns, supportsActiveSteering: false },
    };
  });
  /** Whether what `during` was given has happened. */
  const happened = Effect.sync(() => meanwhile === undefined);
  /** A person switches an agent on or off for this project. */
  const switchAgent = ({ instanceId }: ModelSelection, enabled: boolean) =>
    settings.updateSettings({
      projectSettingsOverrides: {
        [projectId]: { providerInstances: { [instanceId]: { enabled } } },
      },
    });
  /** t3 starts again: turns that ran are cut off, and the queue goes on. */
  const restart = Effect.gen(function* () {
    yield* recovery.recover;
    yield* orchestrator.resumeQueuedRuns;
  });
  /** The provider declines a message written into a turn, and the worker sends it again (EffectWorker). */
  const resend = Effect.fn("reportQueue.resend")(function* (
    into: OrchestrationV2Run,
    text: string,
  ) {
    const { threadId } = into;
    const message = (yield* read(threadId)).messages.find(
      (row) => row.text === text && row.runId === into.id,
    )!;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: commandId(),
      threadId,
      messageId: message.id,
      steerFollowUpOfRunId: into.id,
      text,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: message.createdBy,
      creationSource: message.creationSource,
      ...(message.senderThreadId === undefined ? {} : { senderThreadId: message.senderThreadId }),
    });
    yield* drop(threadId, "provider-turn.steer");
  });
  /** The worker gives up on what it still had to do of these kinds. */
  const drop = (
    threadId: ThreadId,
    ...effectTypes: Parameters<typeof outbox.cancelUnsettled>[0]["effectTypes"]
  ) =>
    outbox
      .cancelUnsettled({ threadId, effectTypes, reason: "dropped" })
      .pipe(Effect.flatMap(outbox.signalCancellations));
  /** What t3 does once it has saved the checkpoint of a turn that ended, beside its reaction to the end. */
  const captured = (run: OrchestrationV2Run) =>
    orchestrator.recoverDelegatedTask(run.threadId, { completedRunId: run.id });
  const cancel = (run: OrchestrationV2Run) =>
    orchestrator.dispatch({
      type: "queued-run.cancel",
      commandId: commandId(),
      threadId: run.threadId,
      runId: run.id,
    });

  /** The turn that t3 starts from the queue once `after` has ended. */
  const nextStarted = Effect.fn("reportQueue.nextStarted")(function* (after: OrchestrationV2Run) {
    const live = read(after.threadId).pipe(
      Effect.map((projection) =>
        projection.runs.find((run) => run.id !== after.id && run.status === "starting"),
      ),
    );
    yield* until("the next turn starts", live.pipe(Effect.map((run) => run !== undefined)));
    return (yield* live)!;
  });

  return {
    background,
    cancel,
    captured,
    child,
    closed,
    commandId,
    deliver,
    drop,
    during,
    happened,
    holdReportsFor,
    lostTask,
    nextStarted,
    onlyRestarts,
    open,
    orchestrator,
    parent,
    play,
    read,
    reportsWaitingIn,
    resend,
    recover: recovery.recover,
    restart,
    seedRun,
    send,
    steer,
    stopped,
    switchAgent,
    unread,
    until,
    waitingReports,
    wake,
    work,
    write,
  };
});
