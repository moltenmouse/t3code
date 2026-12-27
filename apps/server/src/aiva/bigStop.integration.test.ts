// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P58 (AIV-1007): a Stop reads no more for a session with many turns that have open sub-session work, and stopping its
// sub-sessions passes over those that are deleted or at rest.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import { CommandId, type OrchestrationV2Subagent, type ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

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
        const inState = (state: string) =>
          subagents.filter((task) => task.completionDelivery?.state === state).map(({ id }) => id);
        assert.lengthOf(inState("disposed"), turns);
        // What was finished waits for one report, however many turns had asked for it (AIV-1004).
        const reports = runs.flatMap((run) => run.delegatedCompletion?.delivery ?? []);
        assert.lengthOf(reports, 1);
        assert.lengthOf(inState("claimed"), turns);
        assert.sameMembers([...reports[0]!.taskIds], inState("claimed"));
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
