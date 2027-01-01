// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P61 (AIV-1009): no read goes through all the tasks a session ever had because of Aiva's own index, or an OR.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  NodeId,
  type OrchestrationV2Subagent,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ensureReadIndexes } from "./readIndexes.ts";
import { layerReportQueue, makeWorld } from "./reportQueue.testkit.ts";

const settings = NodePath.join(
  NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-task-reads-")),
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
const layerProjections = ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest));
const layer = Layer.merge(layerReportQueue(database), layerProjections).pipe(
  Layer.provideMerge(database),
);

/** The plans of the reads of tasks and provider threads that `effect` makes. */
const plansOf = Effect.fnUntraced(function* <A, E, R>(effect: Effect.Effect<A, E, R>) {
  const sql = yield* SqlClient.SqlClient;
  const queries: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
  const watching: Statement.Transformer = (statement) => {
    const compiled = statement.compile();
    if (/^\s*(SELECT|WITH)\b[^]*orchestration_v2_projection_subagents/.test(compiled[0]))
      queries.push(compiled);
    return Effect.succeed(statement);
  };
  const result = yield* effect.pipe(Effect.provideService(Statement.CurrentTransformer, watching));
  const plans = yield* Effect.forEach(queries, ([query, params]) =>
    Effect.map(
      sql.unsafe<{ readonly detail: string }>(`EXPLAIN QUERY PLAN ${query}`, params),
      (rows) => rows.map((row) => row.detail),
    ),
  );
  return { result, plans: plans.flat() };
});
/** Task rows found by the session alone: every task it ever had. An index that covers the read is no such row. */
const wholeSession = (plans: ReadonlyArray<string>) =>
  plans.filter((detail) =>
    /^SEARCH (owner|subagent|orchestration_v2_projection_subagents)\b.* USING INDEX \S+ \(thread_id=\?\)/.test(
      detail,
    ),
  );

it.layer(layer, { excludeTestServices: true })("the tasks of a session", (it) => {
  it.effect("are not all read for a message to it, or for a change of one of them", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("task-reads");
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const first = yield* world.seedRun(world.parent, 1, "completed");
      yield* world.child("ann", first);
      const run = yield* world.send(world.parent, "person", "Go on.");
      yield* world.play(run, "running");
      yield* world.open(run);
      const { projectId } = (yield* world.read(world.parent)).thread;
      const sent = yield* plansOf(
        threads.sendToThread({
          projectId,
          threadId: world.parent,
          commandId: CommandId.make("command:mcp:test:task-reads"),
          messageId: MessageId.make("message:mcp:test:task-reads"),
          text: "Hello.",
          attachments: [],
          mode: "queue",
          createdBy: "agent",
          creationSource: "mcp",
        }),
      );
      assert.deepEqual(wholeSession(sent.plans), []);
      assert.isTrue(
        sent.plans.some((detail) =>
          /^SEARCH owner EXISTS .*aiva_subagents_provider_idx \(thread_id=\? AND provider_thread_id=\?\)/.test(
            detail,
          ),
        ),
        sent.plans.join("\n"),
      );
      const changed = yield* plansOf(
        threads.getThreadRecords(world.parent, ["subagents"], {
          omitSettledSubagents: { except: [NodeId.make("any")] },
        }),
      );
      assert.deepEqual(wholeSession(changed.plans), []);
      // What T3 may have left open, looked up twice for each message.
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const open = yield* plansOf(projections.getRuntimeRecoveryProjection(world.parent));
      assert.deepEqual(wholeSession(open.plans), []);
      assert.include(
        open.plans.join("\n"),
        "COVERING INDEX aiva_subagents_native_thread_idx (thread_id=? AND provider_thread_id>?)",
      );
      // The session list finds background work through T3's index of it, not through every provider thread.
      const list = yield* plansOf(projections.listActiveShellIndex());
      assert.include(
        list.plans.join("\n"),
        "provider_thread USING INDEX orchestration_v2_projection_provider_threads_pending_tasks_idx",
      );
      // P51's own read still finds a run's tasks by the run.
      const settling = yield* plansOf(
        threads.getThreadRecords(world.parent, ["subagents"], { subagentRunIds: [first.id] }),
      );
      assert.lengthOf(settling.result.subagents, 1);
      assert.include(
        settling.plans.join("\n"),
        "aiva_subagents_run_idx (thread_id=? AND run_id=?)",
      );
    }),
  );

  it.effect("that are settled stay out, except the ones named", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("task-rows");
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const first = yield* world.seedRun(world.parent, 1, "completed");
      const ann = yield* world.child("ann", first);
      const other = yield* makeWorld("task-rows-other");
      const theirs = yield* other.child("bob", yield* other.seedRun(other.parent, 1, "completed"));
      const taskOf = (threadId: ThreadId, childThreadId: ThreadId) =>
        Effect.map(threads.getThreadRecords(threadId, ["subagents"]), ({ subagents }) =>
          subagents.find((task) => task.childThreadId === childThreadId)!,
        );
      const like = yield* taskOf(world.parent, ann.threadId);
      const task = (name: string, over: Partial<OrchestrationV2Subagent>) => ({
        type: "subagent.updated" as const,
        threadId: world.parent,
        runId: first.id,
        driver: like.driver,
        occurredAt: like.updatedAt,
        payload: { ...like, id: NodeId.make(name), title: name, ...over },
      });
      const settled = {
        status: "completed" as const,
        completionDelivery: { state: "delivered" as const, observedByRunId: null },
      };
      yield* world.write([
        task(like.id, settled),
        task("settled:1", settled),
        task("settled:2", settled),
        task("open", { status: "running", completedAt: null }),
      ]);
      const foreign = yield* taskOf(other.parent, theirs.threadId);
      const kept = (except: ReadonlyArray<string>) =>
        Effect.map(
          threads.getThreadRecords(world.parent, ["subagents"], {
            omitSettledSubagents: { except: except.map((id) => NodeId.make(id)) },
          }),
          ({ subagents }) => subagents.map((row) => String(row.id)).toSorted(),
        );
      assert.deepEqual(yield* kept([]), ["open"]);
      assert.deepEqual(yield* kept(["settled:1"]), ["open", "settled:1"]);
      assert.deepEqual(yield* kept(["open"]), ["open"]);
      assert.deepEqual(yield* kept([foreign.id, "missing"]), ["open"]);
    }),
  );

  it.effect("tell a Stop whether any was delegated, here or to a linked environment", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const world = yield* makeWorld("delegated");
      const first = yield* world.seedRun(world.parent, 1, "completed");
      const delegated = projections.hasDelegatedTask(world.parent);
      assert.isFalse(yield* delegated);
      yield* world.child("ann", first);
      assert.isTrue(yield* delegated);
      const become = (origin: string, child: string | null, payload: string) =>
        sql`UPDATE orchestration_v2_projection_subagents
          SET origin = ${origin}, child_thread_id = ${child}, payload_json = ${payload}
          WHERE thread_id = ${world.parent}`;
      yield* become("provider_native", "thread:its-own", "{}");
      assert.isFalse(yield* delegated);
      yield* become("app_owned", null, "{}");
      assert.isFalse(yield* delegated);
      yield* become("app_owned", null, '{"remoteChild":{}}');
      assert.isTrue(yield* delegated);
    }),
  );

  it.effect("lose the index of older releases at each start", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const own = Effect.map(
        sql<{ readonly name: string }>`SELECT name FROM sqlite_schema
          WHERE type = 'index' AND name LIKE 'aiva_subagents_%run_idx'`,
        (rows) => rows.map((row) => row.name),
      );
      assert.deepEqual(yield* own, ["aiva_subagents_run_idx"]);
      yield* sql`CREATE INDEX aiva_subagents_thread_run_idx
        ON orchestration_v2_projection_subagents(thread_id, run_id)`;
      yield* ensureReadIndexes(sql);
      assert.deepEqual(yield* own, ["aiva_subagents_run_idx"]);
    }),
  );
});
