// @effect-diagnostics nodeBuiltinImport:off -- tests write a real aiva.json.
/** AIV-993: a parent's turn ends without its thread's lock, so a command that read it before must not write it back. */
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  CheckpointId,
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  type RunId,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { afterEach, beforeEach } from "vite-plus/test";

import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";

const previousSettings = process.env.T3CODE_AIVA_SETTINGS;
let dir: string;
beforeEach(() => {
  dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-parent-run-end-"));
  NodeFS.writeFileSync(NodePath.join(dir, "aiva.json"), "{}");
  process.env.T3CODE_AIVA_SETTINGS = NodePath.join(dir, "aiva.json");
});
afterEach(() => {
  if (previousSettings === undefined) delete process.env.T3CODE_AIVA_SETTINGS;
  else process.env.T3CODE_AIVA_SETTINGS = previousSettings;
  NodeFS.rmSync(dir, { recursive: true, force: true });
});

const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "gpt-5.4" };
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed for these commands"),
} as ProviderAdapter.ProviderAdapterV2["Service"];
const parentId = ThreadId.make("thread:parent");
const modes = { runtimeMode: "full-access", interactionMode: "default" } as const;
const user = { createdBy: "user", creationSource: "web" } as const;

/** What a turn that runs at its provider has stored. */
const providerRecords = (
  run: OrchestrationV2Run,
  now: DateTime.Utc,
): ReadonlyArray<OrchestrationV2DomainEvent> => {
  const providerThreadId = ProviderThreadId.make("provider-thread:parent");
  const providerTurnId = ProviderTurnId.make("provider-turn:parent");
  const base = { threadId: run.threadId, runId: run.id, driver: adapter.driver, occurredAt: now };
  return [
    {
      ...base,
      id: EventId.make("event:provider-thread"),
      type: "provider-thread.updated",
      payload: {
        id: providerThreadId,
        driver: adapter.driver,
        providerInstanceId: instanceId,
        providerSessionId: null,
        appThreadId: run.threadId,
        ownerNodeId: run.rootNodeId,
        nativeThreadRef: { driver: adapter.driver, nativeId: "native", strength: "strong" },
        nativeConversationHeadRef: null,
        status: "active",
        firstRunOrdinal: 1,
        lastRunOrdinal: 1,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      },
    },
    {
      ...base,
      id: EventId.make("event:provider-turn"),
      type: "provider-turn.updated",
      payload: {
        id: providerTurnId,
        providerThreadId,
        nodeId: run.rootNodeId!,
        runAttemptId: run.activeAttemptId,
        nativeTurnRef: { driver: adapter.driver, nativeId: "turn", strength: "strong" },
        ordinal: 1,
        status: "running",
        startedAt: now,
        completedAt: null,
      },
    },
    {
      ...base,
      id: EventId.make("event:run-with-provider"),
      type: "run.updated",
      payload: { ...run, providerThreadId },
    },
  ];
};

type Filter = Parameters<ProjectionStore.ProjectionStoreV2Shape["getThreadRecords"]>[2];

/** A parent whose turn runs. `endsAfter` ends that turn right after the first read of the parent that matches. */
const inWorld = <E>(
  test: (world: {
    readonly orchestrator: Orchestrator.OrchestratorV2Shape;
    readonly sink: EventSink.EventSinkV2Shape;
    readonly parent: OrchestrationV2Run;
    readonly run: (threadId: ThreadId, id: RunId) => Effect.Effect<OrchestrationV2Run>;
    readonly write: (run: OrchestrationV2Run) => Effect.Effect<void>;
    readonly endsAfter: (matches: (filter: Filter) => boolean) => void;
  }) => Effect.Effect<void, E>,
) => {
  const layerDatabase = SqlitePersistence.layerMemory;
  let afterRead: ((filter: Filter) => Effect.Effect<void>) | undefined;
  return Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    let events = 0;
    const run = (threadId: ThreadId, id: RunId) =>
      orchestrator.getThreadProjection(threadId).pipe(
        Effect.map(({ runs }) => runs.find((candidate) => candidate.id === id)!),
        Effect.orDie,
      );
    const write = Effect.fnUntraced(function* (payload: OrchestrationV2Run) {
      yield* sink.write({
        events: [
          {
            id: EventId.make(`event:test:${++events}`),
            type: "run.updated",
            threadId: payload.threadId,
            runId: payload.id,
            occurredAt: yield* DateTime.now,
            payload,
          },
        ],
      });
    }, Effect.orDie);
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId: parentId,
      projectId: ProjectId.make("project:parent-run-end"),
      title: "Parent",
      modelSelection,
      branch: null,
      worktreePath: null,
      ...modes,
      ...user,
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send"),
      threadId: parentId,
      messageId: MessageId.make("message:parent"),
      text: "Delegate this",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      ...user,
    });
    const [created] = (yield* orchestrator.getThreadProjection(parentId)).runs;
    const parent = { ...created!, status: "running" as const, startedAt: yield* DateTime.now };
    yield* write(parent);
    yield* test({
      orchestrator,
      sink,
      parent,
      run,
      write,
      endsAfter: (matches) => {
        afterRead = Effect.fnUntraced(function* (filter) {
          if (!matches(filter)) return;
          afterRead = undefined;
          const { delegatedCompletion: _, ...stored } = yield* run(parentId, parent.id);
          assert.equal(stored.status, "running");
          yield* write({ ...stored, status: "completed", completedAt: yield* DateTime.now });
        });
      },
    });
    assert.isUndefined(afterRead, "the parent's turn never ended");
  }).pipe(
    Effect.provide(
      ProviderReplayHarness.layerWithRegistry(
        { name: "parent-run-end" },
        ProviderAdapterRegistry.layerFromAdapters([adapter]),
        {
          databaseLayer: layerDatabase,
          runEffectWorker: false,
          wrapProjectionStore: (store) => ({
            ...store,
            getThreadRecords: (id, fields, filter) =>
              store
                .getThreadRecords(id, fields, filter)
                .pipe(
                  Effect.tap(() =>
                    id === parentId && afterRead !== undefined ? afterRead(filter) : Effect.void,
                  ),
                ),
          }),
        },
      ).pipe(Layer.provideMerge(NodeCrypto.layerDigest)),
    ),
  );
};

it.effect("a result from a linked machine leaves the parent's turn ended", () =>
  inWorld(({ orchestrator, parent, run, endsAfter }) =>
    Effect.gen(function* () {
      yield* orchestrator.dispatch({
        type: "delegated_task.remote.request",
        commandId: CommandId.make("delegate"),
        parentThreadId: parentId,
        parentRunId: parent.id,
        parentNodeId: parent.rootNodeId!,
        task: "Run the suite there.",
        driver: ProviderDriverKind.make("remote"),
        modelSelection,
        remoteChild: {
          environmentId: EnvironmentId.make("environment:box"),
          threadId: ThreadId.make("thread:on-the-box"),
          label: "Box",
        },
        completionWake: "always",
      });
      const [task] = (yield* orchestrator.getThreadProjection(parentId)).subagents;
      endsAfter((filter) => filter?.nodeIds?.includes(task!.id) === true);
      yield* orchestrator.dispatch({
        type: "delegated_task.remote.complete",
        commandId: CommandId.make("complete"),
        parentThreadId: parentId,
        taskId: task!.id,
        status: "completed",
        result: "All pass.",
        stoppedThere: "ran-out",
      });
      const after = yield* run(parentId, parent.id);
      assert.equal(after.status, "completed");
      assert.isNotNull(after.completedAt);
      assert.deepEqual(after.delegatedCompletion?.delivery?.taskIds, [task!.id]);
    }),
  ),
);

it.effect("a message to a sub-session leaves its stopped parent's turn ended", () =>
  inWorld(({ orchestrator, sink, parent, run, write, endsAfter }) =>
    Effect.gen(function* () {
      yield* orchestrator.dispatch({
        type: "delegated_task.request",
        commandId: CommandId.make("delegate"),
        parentThreadId: parentId,
        parentRunId: parent.id,
        parentNodeId: parent.rootNodeId!,
        task: "Check it.",
        modelSelection,
        createdBy: "agent",
        creationSource: "mcp",
        ...modes,
      });
      const [task] = (yield* orchestrator.getThreadProjection(parentId)).subagents;
      const childId = task!.childThreadId!;
      const [childRun] = (yield* orchestrator.getThreadProjection(childId)).runs;
      const now = yield* DateTime.now;
      yield* write({ ...childRun!, status: "completed", startedAt: now, completedAt: now });
      yield* sink.write({
        events: [
          {
            id: EventId.make("event:test:task"),
            type: "subagent.updated",
            threadId: parentId,
            runId: parent.id,
            nodeId: task!.id,
            occurredAt: now,
            payload: { ...task!, status: "completed", result: "Checked.", completedAt: now },
          },
        ],
      });
      // The parent is being stopped: what it was owed is dropped, and its turn hasn't ended yet.
      yield* write({
        ...(yield* run(parentId, parent.id)),
        status: "running",
        delegatedCompletion: { disposition: "stopped", nextGeneration: 2, delivery: null },
      });
      endsAfter((filter) => filter?.runIds?.length === 1 && filter.runIds[0] === parent.id);
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("follow-up"),
        threadId: childId,
        messageId: MessageId.make("message:follow-up"),
        text: "And this.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        ...user,
      });
      const after = yield* run(parentId, parent.id);
      assert.equal(after.status, "completed");
      assert.isNotNull(after.completedAt);
      assert.equal(after.delegatedCompletion?.disposition, "open");
      assert.isTrue(after.delegatedCompletion?.reopenedAfterStop);
    }),
  ),
);

it.effect.each(["thread.archive", "run.interrupt"] as const)(
  "%s leaves a turn ended that ends meanwhile",
  (type) =>
    inWorld(({ orchestrator, sink, parent, run, write, endsAfter }) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        // The turn has begun at its provider, so a Stop asks for its end and doesn't write it.
        yield* sink.write({ events: providerRecords(parent, now) });
        yield* write({
          ...(yield* run(parentId, parent.id)),
          delegatedCompletion: { disposition: "open", nextGeneration: 1, delivery: null },
        });
        // Both read the open link requests last.
        endsAfter((filter) => filter?.turnItemTypes?.includes("link_request") === true);
        yield* orchestrator.dispatch({
          commandId: CommandId.make("command"),
          threadId: parentId,
          ...(type === "thread.archive" ? { type } : { type, runId: parent.id, holdQueue: true }),
        });
        const after = yield* run(parentId, parent.id);
        assert.notInclude(["starting", "running"], after.status);
        assert.isNotNull(after.completedAt);
        assert.notEqual(after.delegatedCompletion?.disposition, "open");
      }),
    ),
);

it.effect(
  "with aiva.json a command reopens an ended turn only with a new attempt, or to set it up again",
  () =>
    inWorld(({ sink, parent, run, write }) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const checkpointId = CheckpointId.make("checkpoint:parent");
        const delegatedTaskId = NodeId.make("node:task");
        const commit = Effect.fnUntraced(function* (name: string, payload: OrchestrationV2Run) {
          yield* write({
            ...parent,
            status: "completed",
            completedAt: now,
            checkpointId,
            delegatedTaskId,
          });
          yield* sink.commitCommand({
            commandId: CommandId.make(name),
            threadId: parentId,
            commandType: "test",
            acceptedAt: now,
            effects: [],
            events: [
              {
                id: EventId.make(`event:${name}`),
                type: "run.updated",
                threadId: parentId,
                runId: parent.id,
                occurredAt: now,
                payload,
              },
            ],
          });
          return yield* run(parentId, parent.id);
        });
        const stopped = { disposition: "stopped", nextGeneration: 2, delivery: null } as const;
        const stale = yield* commit("stale", { ...parent, delegatedCompletion: stopped });
        assert.equal(stale.status, "completed");
        assert.equal(stale.checkpointId, checkpointId);
        assert.equal(stale.delegatedTaskId, delegatedTaskId);
        assert.deepEqual(stale.delegatedCompletion, stopped);

        NodeFS.rmSync(NodePath.join(dir, "aiva.json"));
        assert.equal((yield* commit("without aiva.json", parent)).status, "running");
        NodeFS.writeFileSync(NodePath.join(dir, "aiva.json"), "{}");

        const activeAttemptId = RunAttemptId.make("attempt:next");
        assert.equal((yield* commit("restart", { ...parent, activeAttemptId })).status, "running");
        assert.equal(
          (yield* commit("setup", { ...parent, status: "preparing" })).status,
          "preparing",
        );
      }),
    ),
);
