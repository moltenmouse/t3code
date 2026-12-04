import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Layer from "effect/Layer";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { leftTask, parentSetLineage } from "./parentSet.ts";

const project = ProjectId.make("project:parent-set");

describe("parentSetLineage", () => {
  const thread = { id: ThreadId.make("thread:moved"), projectId: project };
  const parent = {
    id: ThreadId.make("thread:new-parent"),
    projectId: project,
    lineage: {
      parentThreadId: ThreadId.make("thread:top"),
      relationshipToParent: "subagent" as const,
      rootThreadId: ThreadId.make("thread:top"),
    },
    deletedAt: null,
  };

  it("under a parent: its sub-session, in the parent's family", () => {
    assert.deepStrictEqual(parentSetLineage(thread, parent.id, parent), {
      lineage: {
        parentThreadId: parent.id,
        relationshipToParent: "subagent",
        rootThreadId: ThreadId.make("thread:top"),
      },
    });
  });

  it("at the top level: its own root, no relationship", () => {
    assert.deepStrictEqual(parentSetLineage(thread, null, null), {
      lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: thread.id },
    });
  });

  it("refuses a missing parent or one in another project, as P37 does", () => {
    assert.isTrue("refused" in parentSetLineage(thread, parent.id, null));
    assert.isTrue(
      "refused" in
        parentSetLineage(thread, parent.id, {
          ...parent,
          projectId: ProjectId.make("project:other"),
        }),
    );
  });
});

describe("leftTask", () => {
  const child = ThreadId.make("thread:moved");
  const task = {
    origin: "app_owned" as const,
    childThreadId: child,
    status: "running" as const,
    completionDelivery: { state: "pending" as const, observedByRunId: null },
  };

  it("a running task the old parent waits on: its delivery disposed and the task cancelled", () => {
    assert.deepStrictEqual(leftTask(task, child), { dispose: true, cancel: true });
  });

  it("a finished task whose result is still owed: only its delivery disposed", () => {
    assert.deepStrictEqual(leftTask({ ...task, status: "completed" }, child), {
      dispose: true,
      cancel: false,
    });
  });

  it("nothing for a task already delivered or disposed and ended, another child's, or a native one", () => {
    for (const state of ["acknowledged", "delivered", "disposed"] as const) {
      assert.isNull(
        leftTask(
          { ...task, status: "completed", completionDelivery: { state, observedByRunId: null } },
          child,
        ),
      );
    }
    assert.isNull(leftTask({ ...task, childThreadId: ThreadId.make("thread:other") }, child));
    assert.isNull(leftTask({ ...task, origin: "provider_native" }, child));
  });
});

const instanceId = ProviderInstanceId.make("codex");
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed for thread.create"),
} as ProviderAdapter.ProviderAdapterV2["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.mergeAll(
  layerDatabase,
  ProjectionStore.layer.pipe(Layer.provide(layerDatabase), Layer.provide(NodeCrypto.layerDigest)),
  ProviderReplayHarness.layerWithRegistry(
    { name: "parent-set" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { databaseLayer: layerDatabase, runEffectWorker: false },
  ),
);

const create = (
  threadId: ThreadId,
  extra: { parentThreadId?: ThreadId; projectId?: ProjectId } = {},
) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    return yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${threadId}`),
      threadId,
      projectId: extra.projectId ?? project,
      title: `Thread ${threadId}`,
      modelSelection: { instanceId, model: "gpt-5" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
      ...(extra.parentThreadId === undefined ? {} : { parentThreadId: extra.parentThreadId }),
    });
  });

let commands = 0;
const setParent = (threadId: ThreadId, parentThreadId: ThreadId | null) =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    commands += 1;
    return yield* orchestrator.dispatch({
      type: "thread.parent.set",
      commandId: CommandId.make(`parent:${threadId}:${commands}`),
      threadId,
      parentThreadId,
    });
  });

const lineageOf = (threadId: ThreadId) =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    return (yield* projections.getThread(threadId)).lineage;
  });

it.layer(layerTest)("thread.parent.set (Aiva P44)", (it) => {
  it.effect("Set, Move Up and Clear: the thread moves, its sub-sessions with it", () =>
    Effect.gen(function* () {
      const a = ThreadId.make("thread:p44-a");
      const b = ThreadId.make("thread:p44-b");
      const child = ThreadId.make("thread:p44-child");
      const grandchild = ThreadId.make("thread:p44-grandchild");
      yield* create(a);
      yield* create(b);
      yield* create(child, { parentThreadId: a });
      yield* create(grandchild, { parentThreadId: child });

      // Set Parent: the child goes under b; its own sub-session stays under it, in b's family.
      yield* setParent(child, b);
      assert.deepStrictEqual(yield* lineageOf(child), {
        parentThreadId: b,
        relationshipToParent: "subagent",
        rootThreadId: b,
      });
      assert.deepStrictEqual(yield* lineageOf(grandchild), {
        parentThreadId: child,
        relationshipToParent: "subagent",
        rootThreadId: b,
      });

      // Move Up: the grandchild becomes the child's sibling, under b.
      yield* setParent(grandchild, b);
      assert.deepStrictEqual(yield* lineageOf(grandchild), {
        parentThreadId: b,
        relationshipToParent: "subagent",
        rootThreadId: b,
      });

      // Set Parent under a sibling, then Clear Parent: top level, its own root; its sub-session follows.
      yield* setParent(grandchild, a);
      yield* setParent(child, grandchild);
      assert.deepStrictEqual(yield* lineageOf(child), {
        parentThreadId: grandchild,
        relationshipToParent: "subagent",
        rootThreadId: a,
      });
      yield* setParent(grandchild, null);
      assert.deepStrictEqual(yield* lineageOf(grandchild), {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: grandchild,
      });
      assert.deepStrictEqual(yield* lineageOf(child), {
        parentThreadId: grandchild,
        relationshipToParent: "subagent",
        rootThreadId: grandchild,
      });
      // The old parents are as they were.
      assert.deepStrictEqual(yield* lineageOf(a), {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: a,
      });
    }),
  );

  it.effect(
    "refuses a loop: the thread itself or anything under it, an archived one included",
    () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const top = ThreadId.make("thread:p44-loop-top");
        const middle = ThreadId.make("thread:p44-loop-middle");
        const bottom = ThreadId.make("thread:p44-loop-bottom");
        yield* create(top);
        yield* create(middle, { parentThreadId: top });
        yield* create(bottom, { parentThreadId: middle });
        // Archived, the middle one leaves the lists, but the bottom one is still under the top one.
        yield* orchestrator.dispatch({
          type: "thread.archive",
          commandId: CommandId.make("archive:p44-loop-middle"),
          threadId: middle,
        });
        for (const parent of [top, middle, bottom]) {
          const refused = yield* setParent(top, parent).pipe(Effect.flip);
          assert.strictEqual(refused._tag, "OrchestratorDispatchError");
        }
        const refused = yield* setParent(middle, bottom).pipe(Effect.flip);
        assert.strictEqual(refused._tag, "OrchestratorDispatchError");
        assert.deepStrictEqual(yield* lineageOf(top), {
          parentThreadId: null,
          relationshipToParent: null,
          rootThreadId: top,
        });
        assert.strictEqual((yield* lineageOf(middle)).parentThreadId, top);
        // A sibling's family is fine.
        const other = ThreadId.make("thread:p44-loop-other");
        yield* create(other);
        yield* setParent(other, bottom);
        assert.strictEqual((yield* lineageOf(other)).parentThreadId, bottom);
      }),
  );

  it.effect(
    "refuses a missing parent, one in another project or a deleted thread, changing nothing",
    () =>
      Effect.gen(function* () {
        const thread = ThreadId.make("thread:p44-stays");
        const elsewhere = ThreadId.make("thread:p44-elsewhere");
        yield* create(thread);
        yield* create(elsewhere, { projectId: ProjectId.make("project:other") });
        for (const parent of [ThreadId.make("thread:p44-missing"), elsewhere]) {
          const refused = yield* setParent(thread, parent).pipe(Effect.flip);
          assert.strictEqual(refused._tag, "OrchestratorDispatchError");
        }
        assert.deepStrictEqual(yield* lineageOf(thread), {
          parentThreadId: null,
          relationshipToParent: null,
          rootThreadId: thread,
        });
      }),
  );
});
