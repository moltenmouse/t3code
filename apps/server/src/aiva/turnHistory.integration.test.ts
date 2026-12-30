// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P72 (AIV-1011): what some turns hold, and a waiting message's cancellation, don't read a session's whole history.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import {
  MessageId,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  type RunId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerReportQueue, makeWorld } from "./reportQueue.testkit.ts";

const settings = NodePath.join(
  NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-turn-history-")),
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

/** What `effect` gives, and its reads that find a session's rows by the session alone, so read them all. */
const wholeReads = Effect.fnUntraced(function* <A, E, R>(effect: Effect.Effect<A, E, R>) {
  const sql = yield* SqlClient.SqlClient;
  const queries: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
  const result = yield* effect.pipe(
    Effect.provideService(Statement.CurrentTransformer, (statement) => {
      const compiled = statement.compile();
      if (/^\s*SELECT payload_json\b/.test(compiled[0])) queries.push(compiled);
      return Effect.succeed(statement);
    }),
  );
  const whole = yield* Effect.filter(queries, ([query, params]) =>
    Effect.map(
      sql.unsafe<{ readonly detail: string }>(`EXPLAIN QUERY PLAN ${query}`, params),
      (plan) =>
        plan.some(({ detail }) =>
          /^(SCAN|SEARCH) \S*(runs|run_attempts|nodes|node|subagents|subagent|messages|turn_items) USING INDEX \S+ \(thread_id=\?\)/.test(
            detail,
          ),
        ),
    ),
  );
  assert.isNotEmpty(queries);
  return { result, whole: whole.map(([query]) => query.replace(/\s+/g, " ").trim()) };
});

it.layer(layer, { excludeTestServices: true })("a session with a long history", (it) => {
  it.effect("gives what some of its turns hold without reading the others", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("history");
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const runs: Array<OrchestrationV2Run> = [];
      for (const ordinal of [1, 2, 3, 4])
        runs.push(yield* world.seedRun(world.parent, ordinal, "completed"));
      const now = yield* DateTime.now;
      const item = (run: OrchestrationV2Run, name: string, ordinal: number, type: string) => ({
        type: "turn-item.updated" as const,
        threadId: world.parent,
        runId: run.id,
        occurredAt: now,
        payload: {
          id: TurnItemId.make(`${name}:${run.ordinal}`),
          threadId: world.parent,
          runId: run.id,
          nodeId: run.rootNodeId,
          providerThreadId: run.providerThreadId,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal,
          status: "completed",
          title: null,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
          type,
          text: name,
          streaming: false,
          createdBy: "agent",
          creationSource: "provider",
          messageId: MessageId.make(`message:${name}:${run.ordinal}`),
          attachments: [],
        } as OrchestrationV2TurnItem,
      });
      yield* world.write(
        runs.flatMap((run) => [
          item(run, "remark", run.ordinal * 100, "assistant_message"),
          item(run, "thought", run.ordinal * 100 + 1, "reasoning"),
          item(run, "answer", run.ordinal * 100 + 2, "assistant_message"),
        ]),
      );
      const held = (runIds?: ReadonlyArray<RunId>) =>
        wholeReads(
          Effect.map(store.getTurnStartHistory(world.parent, runIds), (items) =>
            items.map(({ id }) => String(id)),
          ),
        );
      const some = yield* held([runs[2]!.id, runs[0]!.id]);
      assert.deepEqual(some.result, ["remark:1", "answer:1", "remark:3", "answer:3"]);
      assert.deepEqual(some.whole, []);
      const all = yield* held();
      assert.lengthOf(all.result, 8);
      assert.lengthOf(all.whole, 1);
    }),
  );

  it.effect(
    "cancels one of its waiting messages without reading it, and the others keep their place",
    () =>
      Effect.gen(function* () {
        const world = yield* makeWorld("cancel");
        const first = yield* world.seedRun(world.parent, 1, "completed");
        const ann = yield* world.child("ann", first);
        const run = yield* world.send(world.parent, "person", "Go on.");
        yield* world.play(run, "running");
        const asked = yield* world.send(ann.threadId, "parent", "Measure it.");
        yield* world.play(asked, "running");
        yield* world.play(asked, "completed", "It is 42.");
        yield* world.until(
          "the report waits",
          Effect.map(world.waitingReports, (all) => all.length === 1),
        );
        yield* world.open(run);
        const [report] = yield* world.waitingReports;
        const waiting: Array<OrchestrationV2Run> = [];
        for (const text of ["One.", "Two.", "Three."])
          waiting.push(yield* world.send(world.parent, "person", text, "queue_after_active"));
        const queue = Effect.map(world.read(world.parent), ({ runs }) =>
          runs
            .filter(({ status }) => status === "queued")
            .toSorted((a, b) => a.queuePosition! - b.queuePosition!)
            .map(({ id }) => id),
        );
        const cancel = (runId: RunId) =>
          wholeReads(
            world.orchestrator.dispatch({
              type: "queued-run.cancel",
              commandId: world.commandId(),
              threadId: world.parent,
              runId,
            }),
          );
        const [one, two, three] = waiting.map(({ id }) => id);
        const all = yield* queue;
        assert.sameMembers([...all], [one!, two!, three!, report!.run.id]);

        assert.deepEqual((yield* cancel(two!)).whole, []);
        assert.deepEqual(
          yield* queue,
          all.filter((id) => id !== two),
        );
        assert.deepEqual((yield* cancel(report!.run.id)).whole, []);
        assert.deepEqual(yield* queue, [one!, three!]);
        const after = yield* world.read(world.parent);
        assert.deepEqual(
          [two!, report!.run.id, run.id].map(
            (id) => after.runs.find((candidate) => candidate.id === id)?.status,
          ),
          ["cancelled", "cancelled", "running"],
        );
      }),
  );
});
