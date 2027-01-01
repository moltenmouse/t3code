// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P58 (AIV-1007): a Stop reads no more for a session with many turns that have open sub-session work, and stopping its
// sub-sessions passes over those that are deleted or at rest.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  NodeId,
  type OrchestrationV2Subagent,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerReportQueue, makeWorld } from "./reportQueue.testkit.ts";

const settings = NodePath.join(
  NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-big-stop-")),
  "aiva.json",
);
const before = process.env.T3CODE_AIVA_SETTINGS;
beforeAll(() => {
  NodeFS.writeFileSync(settings, "{}");
  process.env.T3CODE_AIVA_SETTINGS = settings;
});
afterAll(() => {
  if (before === undefined) delete process.env.T3CODE_AIVA_SETTINGS;
  else process.env.T3CODE_AIVA_SETTINGS = before;
  NodeFS.rmSync(NodePath.dirname(settings), { recursive: true, force: true });
});

const database = SqlitePersistence.layerMemory;
const layer = layerReportQueue(database).pipe(Layer.provideMerge(database));

/** A parent at work with `turns` earlier turns, each with a task that is still open and one whose result waits. */
const withOpenTurns = Effect.fn("withOpenTurns")(function* (name: string, turns: number) {
  const world = yield* makeWorld(name);
  const first = yield* world.seedRun(world.parent, 1, "completed");
  const ann = yield* world.child("ann", first);
  const like = (yield* world.read(world.parent)).subagents[0]!;
  const now = yield* DateTime.now;
  for (let turn = 0; turn < turns; turn++) {
    const run = yield* world.seedRun(world.parent, turn + 2, "completed");
    const at = { threadId: world.parent, runId: run.id, occurredAt: now };
    const task = (id: string, over: Partial<OrchestrationV2Subagent>) => ({
      ...at,
      type: "subagent.updated" as const,
      driver: like.driver,
      providerInstanceId: like.providerInstanceId,
      payload: {
        ...like,
        id: `node:${name}:${turn}:${id}` as OrchestrationV2Subagent["id"],
        runId: run.id,
        parentNodeId: run.rootNodeId!,
        ...over,
      },
    });
    const { completionDelivery: _none, ...open } = like;
    yield* world.write([
      {
        ...at,
        type: "run.updated",
        payload: {
          ...run,
          delegatedCompletion: { disposition: "open", nextGeneration: 2, delivery: null },
        },
      },
      task("waits", { completionDelivery: { state: "pending", observedByRunId: null } }),
      {
        ...task("open", {}),
        payload: {
          ...open,
          id: `node:${name}:${turn}:open` as OrchestrationV2Subagent["id"],
          runId: run.id,
          parentNodeId: run.rootNodeId!,
          status: "running",
          result: null,
          completedAt: null,
        },
      },
    ]);
  }
  const running = yield* world.send(world.parent, "person", "Go on.");
  yield* world.play(running, "running");
  return { ...world, ann, first, running };
});

const stop = (threadId: ThreadId) => ({
  type: "thread.stop" as const,
  commandId: CommandId.make(`stop:${threadId}`),
  threadId,
});

it.layer(layer, { excludeTestServices: true })("a Stop", (it) => {
  it.effect("reads as often for many turns with open work as for a few, and closes them all", () =>
    Effect.gen(function* () {
      const reads: Array<number> = [];
      for (const turns of [3, 40]) {
        const world = yield* withOpenTurns(`turns-${turns}`, turns);
        let count = 0;
        const counting: Statement.Transformer = (statement) => {
          // Every read of a session's records takes its thread's row first.
          if (
            /payload_json[^]*FROM orchestration_v2_projection_threads\b/.test(
              statement.compile()[0],
            )
          )
            count++;
          return Effect.succeed(statement);
        };
        yield* world.orchestrator
          .dispatch(stop(world.parent))
          .pipe(Effect.provideService(Statement.CurrentTransformer, counting));
        reads.push(count);
        const { runs, subagents } = yield* world.read(world.parent);
        assert.lengthOf(
          runs.filter((run) => run.delegatedCompletion?.disposition === "stopped"),
          turns,
        );
        assert.deepEqual(
          subagents.filter((task) => task.completionDelivery?.state === "disposed").length,
          turns * 2,
        );
        assert.equal(runs.find((run) => run.id === world.running.id)?.status, "interrupted");
      }
      assert.isAbove(reads[0]!, 0);
      assert.equal(reads[0], reads[1]);
    }),
  );

  it.effect("stops the sub-sessions at work though another was deleted for good", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("deleted");
      const first = yield* world.seedRun(world.parent, 1, "completed");
      const [gone, bob] = [yield* world.child("gone", first), yield* world.child("bob", first)];
      const work = yield* world.send(bob.threadId, "parent", "Go on.");
      yield* world.play(work, "running");
      const sql = yield* SqlClient.SqlClient;
      yield* sql`DELETE FROM orchestration_v2_projection_threads WHERE thread_id = ${gone.threadId}`;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const { commandId } = stop(world.parent);
      yield* threads.stopDelegatedTasks({ threadId: world.parent, commandId });
      const { turnItems } = yield* world.read(bob.threadId);
      assert.isTrue(turnItems.some((item) => item.type === "run_interrupt_request"));
    }),
  );

  // P77: what it looks at is read another way now; whom it stops was recorded before the change.
  it.effect("stops every sub-session at work, whatever became of its task", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("whom");
      const sql = yield* SqlClient.SqlClient;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const first = yield* world.seedRun(world.parent, 1, "completed");
      const kid = (title: string) => world.child(title, first);
      const atWork = (threadId: ThreadId) => world.seedRun(threadId, 2, "running");
      const rests = yield* kid("rests");
      // Its task is over and reported, as all of these are, but it works on.
      const over = yield* kid("over");
      yield* atWork(over.threadId);
      // The same, and it has had a hundred tasks.
      const often = yield* kid("often");
      yield* atWork(often.threadId);
      const archived = yield* kid("archived");
      yield* atWork(archived.threadId);
      yield* sql`UPDATE orchestration_v2_projection_threads SET archived_at = '2027-01-01T00:00:00.000Z',
        payload_json = json_set(payload_json, '$.archivedAt', '2027-01-01T00:00:00.000Z')
        WHERE thread_id = ${archived.threadId}`;
      const binned = yield* kid("binned");
      yield* atWork(binned.threadId);
      yield* sql`UPDATE orchestration_v2_projection_threads SET deleted_at = '2027-01-01T00:00:00.000Z',
        payload_json = json_set(payload_json, '$.deletedAt', '2027-01-01T00:00:00.000Z')
        WHERE thread_id = ${binned.threadId}`;
      const gone = yield* kid("gone");
      yield* sql`DELETE FROM orchestration_v2_projection_threads WHERE thread_id = ${gone.threadId}`;
      // At rest itself, with one of its own at work.
      const leads = yield* kid("leads");
      const asked = yield* world.seedRun(leads.threadId, 2, "completed");
      const grandchild = yield* world.child("grandchild", asked);
      yield* atWork(grandchild.threadId);

      const like = (yield* world.read(world.parent)).subagents.find(
        (task) => task.childThreadId === often.threadId,
      )!;
      const task = (id: string, over: Partial<OrchestrationV2Subagent>) => ({
        type: "subagent.updated" as const,
        threadId: world.parent,
        occurredAt: like.updatedAt,
        payload: { ...like, id: NodeId.make(id), ...over },
      });
      const there = {
        childThreadId: null,
        remoteChild: {
          environmentId: EnvironmentId.make("elsewhere"),
          threadId: ThreadId.make("thread:there"),
          label: "There",
        },
      };
      yield* world.write([
        ...Array.from({ length: 100 }, (_, index) => task(`often:${index}`, {})),
        task("there:over", there),
        task("there:open", { ...there, status: "running", result: null, completedAt: null }),
        task("its-own", { origin: "provider_native", childThreadId: null }),
      ]);

      const elsewhere: Array<string> = [];
      yield* threads
        .stopDelegatedTasks({
          threadId: world.parent,
          commandId: CommandId.make("stop:whom"),
          remoteDispatch: (command) =>
            Effect.suspend(() => {
              elsewhere.push(`${command.type} ${"taskId" in command ? command.taskId : ""}`);
              return Effect.fail(
                new Orchestrator.OrchestratorDispatchError({
                  commandId: command.commandId,
                  commandType: command.type,
                  cause: "no linked environment here",
                }),
              );
            }),
        })
        .pipe(Effect.exit);
      assert.sameMembers(elsewhere, [
        "delegated_task.remote.stop there:over",
        "delegated_task.remote.complete there:open",
      ]);
      const stopped = (yield* sql<{ readonly thread_id: string }>`SELECT DISTINCT thread_id
        FROM orchestration_v2_projection_turn_items
        WHERE type = 'run_interrupt_request'`).map((row) => row.thread_id);
      const names = Object.entries({
        rests,
        over,
        often,
        archived,
        binned,
        gone,
        leads,
        grandchild,
      });
      assert.sameMembers(
        names.filter(([, { threadId }]) => stopped.includes(threadId)).map(([name]) => name),
        ["over", "often", "archived", "grandchild"],
      );
    }),
  );

  it.effect("passes over a sub-session only if nothing in it is left to stop", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("at-rest");
      const first = yield* world.seedRun(world.parent, 1, "completed");
      const kids = yield* Effect.forEach(
        ["rests", "works", "waits", "failed", "background", "delegates"],
        (title) => world.child(title, first),
      );
      const [, works, waits, failed, background, delegates] = kids;
      yield* world.play(yield* world.send(works!.threadId, "parent", "Go on."), "running");
      yield* world.send(waits!.threadId, "parent", "Go on.");
      const broken = yield* world.send(failed!.threadId, "parent", "Go on.");
      yield* world.play(broken, "running");
      yield* world.play(broken, "failed", undefined, "provider");
      const building = yield* world.send(background!.threadId, "parent", "Go on.");
      yield* world.play(building, "running");
      yield* world.play(building, "completed", "Building.");
      yield* world.background(building, true);
      const asked = yield* world.seedRun(delegates!.threadId, 2, "completed");
      yield* world.child("grandchild", asked);
      assert.deepEqual(
        [...(yield* world.orchestrator.listIdleAppOwnedChildThreadIds(world.parent))],
        [kids[0]!.threadId],
      );
    }),
  );
});
