// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P54 (AIV-997) on t3's orchestrator and store: which sub-sessions' tasks opening their parent sends.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterEach, assert, beforeEach, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
  type OrchestrationV2TurnItem,
  type ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerReportQueue, makeWorld } from "./reportQueue.testkit.ts";

const layer = layerReportQueue(SqlitePersistence.layerMemory);

const before = process.env.T3CODE_AIVA_SETTINGS;
let settings: string;
beforeEach(() => {
  settings = NodePath.join(
    NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-subagent-records-")),
    "aiva.json",
  );
  NodeFS.writeFileSync(settings, "{}");
  process.env.T3CODE_AIVA_SETTINGS = settings;
});
afterEach(() => {
  if (before === undefined) delete process.env.T3CODE_AIVA_SETTINGS;
  else process.env.T3CODE_AIVA_SETTINGS = before;
  NodeFS.rmSync(NodePath.dirname(settings), { recursive: true, force: true });
});

const withoutAiva = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.acquireUseRelease(
    Effect.sync(() => NodeFS.rmSync(settings)),
    () => effect,
    () => Effect.sync(() => NodeFS.writeFileSync(settings, "{}")),
  );

it.layer(layer, { excludeTestServices: true })("a task nobody waits for any more", (it) => {
  it.effect("still ends with the work its turn left running, and isn't reported", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("stopped");
      const turn = yield* world.seedRun(world.parent, 1, "running");
      const ann = yield* world.child("ann", turn);
      const run = yield* world.send(ann.threadId, "parent", "Run the tests.");
      yield* world.play(run, "running");
      yield* world.background(run, true);
      yield* world.play(run, "completed", "The tests are running.");
      yield* world.play(turn, "completed", "Asked Ann.");
      yield* world.orchestrator.dispatch({
        type: "thread.stop",
        commandId: world.commandId(),
        threadId: world.parent,
      });
      const task = world
        .read(world.parent)
        .pipe(Effect.map(({ subagents }) => subagents.find((row) => row.id !== ann.taskId)!));
      assert.equal((yield* task).completionDelivery?.state, "disposed");
      yield* world.orchestrator.recoverDelegatedTasks;
      assert.equal((yield* task).status, "running");
      yield* world.background(run, false);
      yield* world.until(
        "the task ends",
        task.pipe(Effect.map(({ status }) => status === "completed")),
      );
      assert.lengthOf(yield* world.waitingReports, 0);
    }),
  );
});

/** `count` finished tasks of a turn, and the row of the last one. */
const manyTasks = Effect.fn("manyTasks")(function* (
  world: Effect.Success<ReturnType<typeof makeWorld>>,
  run: OrchestrationV2Run,
  child: ThreadId,
  count: number,
) {
  const now = yield* DateTime.now;
  const [like] = (yield* world.read(world.parent)).subagents;
  const task = (index: number): OrchestrationV2Subagent => ({
    ...like!,
    id: NodeId.make(`task:${run.ordinal}:${index}`),
    runId: run.id,
    parentNodeId: run.rootNodeId!,
    childThreadId: child,
    title: `Task ${index}`,
  });
  const at = { threadId: world.parent, runId: run.id, occurredAt: now } as const;
  yield* world.write(
    Array.from({ length: count }, (_, index) => ({
      ...at,
      type: "subagent.updated" as const,
      payload: task(index),
    })),
  );
  const last = task(count - 1);
  const row = (item: Partial<OrchestrationV2TurnItem>) =>
    world.write([
      {
        ...at,
        type: "turn-item.updated" as const,
        payload: {
          threadId: world.parent,
          runId: run.id,
          nodeId: run.rootNodeId,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          title: null,
          status: "completed",
          startedAt: now,
          completedAt: now,
          updatedAt: now,
          ...item,
        } as OrchestrationV2TurnItem,
      },
    ]);
  yield* row({
    type: "subagent",
    id: TurnItemId.make(`item:${last.id}`),
    ordinal: run.ordinal * 100 + 1,
    subagentId: last.id,
    origin: "app_owned",
    driver: last.driver,
    providerInstanceId: last.providerInstanceId,
    childThreadId: child,
    prompt: last.prompt,
    result: last.result,
  });
  return { task, row, last };
});

it.layer(layer, { excludeTestServices: true })("opening a session", (it) => {
  it.effect(
    "sends the tasks its rows name and those at work, not every other one of the turn",
    () =>
      Effect.gen(function* () {
        const world = yield* makeWorld("many");
        const first = yield* world.seedRun(world.parent, 1, "completed");
        const ann = yield* world.child("ann", first);
        const { task, row, last } = yield* manyTasks(world, first, ann.threadId, 300);
        yield* world.write([
          {
            type: "subagent.updated" as const,
            threadId: world.parent,
            occurredAt: yield* DateTime.now,
            payload: { ...task(7), status: "running", result: null, completedAt: null },
          },
        ]);
        const told = Array.from({ length: 200 }, (_, index) => task(20 + index).id);
        yield* row({
          type: "notification",
          id: TurnItemId.make("item:report"),
          ordinal: 102,
          source: { kind: "delegated_task", taskIds: told },
          outcome: "completed",
          summary: "200 are done.",
        } as Partial<OrchestrationV2TurnItem>);
        // An older report has only its message.
        const messageId = MessageId.make("message:report");
        const now = yield* DateTime.now;
        yield* world.write([
          {
            type: "message.updated" as const,
            threadId: world.parent,
            occurredAt: now,
            payload: {
              id: messageId,
              threadId: world.parent,
              runId: first.id,
              nodeId: first.rootNodeId,
              role: "user",
              createdBy: "agent",
              creationSource: "mcp",
              text: "Task 250 is done.",
              attachments: [],
              streaming: false,
              createdAt: now,
              updatedAt: now,
              delegatedCompletion: {
                parentRunId: first.id,
                generation: 1,
                taskIds: [task(250).id],
              },
            },
          },
        ]);
        yield* row({
          type: "user_message",
          createdBy: "agent",
          creationSource: "mcp",
          id: TurnItemId.make("item:message"),
          ordinal: 103,
          messageId,
          text: "Task 250 is done.",
          attachments: [],
          inputIntent: "turn_start",
        } as Partial<OrchestrationV2TurnItem>);
        const opened = world.orchestrator
          .getThreadSnapshotWindow(world.parent, { rowLimit: 50 })
          .pipe(
            Effect.map(({ projection }) => ({
              tasks: projection.subagents.map(({ id }) => id).toSorted(),
              handedOver: projection.contextTransfers.length,
            })),
          );
        assert.deepEqual(yield* opened, {
          tasks: [last.id, task(7).id, task(250).id, ...told].toSorted(),
          handedOver: 0,
        });
        const upstream = yield* withoutAiva(opened);
        assert.lengthOf(upstream.tasks, 301);
        assert.equal(upstream.handedOver, 1);
      }),
  );
});
