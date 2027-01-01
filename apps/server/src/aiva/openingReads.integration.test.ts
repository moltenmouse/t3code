// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P76 (AIV-1018): opening a session reads what it shows and what's at work, not every turn the session ever had.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import {
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  ProviderDriverKind,
  ProviderTurnId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerReportQueue, makeWorld } from "./reportQueue.testkit.ts";

const settings = NodePath.join(
  NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-opening-reads-")),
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
type World = Effect.Success<ReturnType<typeof makeWorld>>;

/** What a turn leaves as it ends: an answer, a checkpoint, and its node, attempt and provider turn, ended. */
const answered = Effect.fn("answered")(function* (world: World, run: OrchestrationV2Run) {
  const sql = yield* SqlClient.SqlClient;
  const now = yield* DateTime.now;
  const at = DateTime.formatIso(now);
  const { attempts, nodes } = yield* world.read(run.threadId);
  const attempt = attempts.find(({ id }) => id === run.activeAttemptId)!;
  const root = nodes.find(({ id }) => id === run.rootNodeId)!;
  yield* world.write([
    {
      type: "turn-item.updated" as const,
      threadId: run.threadId,
      runId: run.id,
      occurredAt: now,
      payload: {
        id: TurnItemId.make(`answer:${run.id}`),
        threadId: run.threadId,
        runId: run.id,
        nodeId: run.rootNodeId,
        providerThreadId: run.providerThreadId,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: run.ordinal * 100,
        status: "completed",
        title: null,
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        type: "assistant_message",
        text: `Did ${run.ordinal}.`,
        streaming: false,
        createdBy: "agent",
        creationSource: "provider",
        messageId: `message:answer:${run.id}`,
        attachments: [],
      } as unknown as OrchestrationV2TurnItem,
    },
    {
      type: "node.updated" as const,
      threadId: run.threadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...root, status: "completed" as const, completedAt: now },
    },
    {
      type: "run-attempt.updated" as const,
      threadId: run.threadId,
      runId: run.id,
      occurredAt: now,
      payload: { ...attempt, status: "completed" as const, completedAt: now },
    },
    {
      type: "provider-turn.updated" as const,
      threadId: run.threadId,
      runId: run.id,
      driver: ProviderDriverKind.make("codex"),
      occurredAt: now,
      payload: {
        id: ProviderTurnId.make(`provider-turn:${run.id}`),
        providerThreadId: run.providerThreadId!,
        nodeId: run.rootNodeId!,
        runAttemptId: run.activeAttemptId,
        nativeTurnRef: null,
        ordinal: run.ordinal,
        status: "completed",
        startedAt: now,
        completedAt: now,
      },
    },
  ]);
  const payload = {
    id: `checkpoint:${run.id}`,
    threadId: run.threadId,
    scopeId: `scope:${run.threadId}`,
    runId: run.id,
    nodeId: run.rootNodeId,
    parentCheckpointId: null,
    ordinalWithinScope: run.ordinal,
    appRunOrdinal: run.ordinal,
    ref: "ref",
    status: "ready",
    files: [],
    capturedAt: at,
  };
  yield* sql`INSERT INTO orchestration_v2_projection_checkpoints
    (checkpoint_id, thread_id, scope_id, run_id, node_id, ordinal_within_scope, app_run_ordinal,
      status, captured_at, payload_json)
    VALUES (${payload.id}, ${run.threadId}, ${payload.scopeId}, ${run.id}, ${run.rootNodeId},
      ${run.ordinal}, ${run.ordinal}, 'ready', ${at}, ${JSON.stringify(payload)})`;
});

it.layer(layer, { excludeTestServices: true })("opening a long session", (it) => {
  it.effect("reads the turns it shows and those at work, and no others", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const world = yield* makeWorld("opening");
      const ended: Array<OrchestrationV2Run> = [];
      for (let turn = 1; turn <= 8; turn++) {
        const run = yield* world.send(world.parent, "person", `Do ${turn}.`);
        yield* world.play(run, "running");
        yield* world.play(run, "completed");
        yield* answered(world, run);
        ended.push(run);
      }
      const atWork = yield* world.send(world.parent, "person", "Go on.");
      yield* world.play(atWork, "running");
      yield* world.open(atWork);
      const waiting = yield* world.send(world.parent, "person", "Then this.", "queue_after_active");

      const queries: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
      const { projection } = yield* world.orchestrator
        .getThreadSnapshotWindow(world.parent, { rowLimit: 2 })
        .pipe(
          Effect.provideService(Statement.CurrentTransformer, (statement) => {
            queries.push(statement.compile());
            return Effect.succeed(statement);
          }),
        );
      const shown = new Set(projection.turnItems.map(({ runId }) => runId));
      assert.isBelow(shown.size, 4);

      // What the opening gives is what its rule takes from the whole session.
      const all = yield* world.read(world.parent);
      const nodes = new Set(projection.nodes.map(({ id }) => id));
      const ids = (rows: ReadonlyArray<{ readonly id: string }>) =>
        rows.map(({ id }) => String(id)).toSorted();
      const inView = (runId: string | null) => runId !== null && shown.has(runId as never);
      assert.deepEqual(
        ids(projection.runs),
        ids(all.runs.filter(({ id }) => inView(id) || id === atWork.id || id === waiting.id)),
      );
      assert.deepEqual(
        ids(projection.attempts),
        ids(
          all.attempts.filter(
            ({ runId, status }) => inView(runId) || status === "running" || status === "pending",
          ),
        ),
      );
      assert.deepEqual(
        ids(projection.providerTurns),
        ids(
          all.providerTurns.filter(
            ({ nodeId, status }) => status === "running" || (nodeId !== null && nodes.has(nodeId)),
          ),
        ),
      );
      assert.isBelow(projection.providerTurns.length, all.providerTurns.length);
      assert.deepEqual(
        ids(projection.checkpoints),
        ids(
          all.checkpoints.filter(
            ({ runId, nodeId }) =>
              inView(runId) || (nodeId !== null && nodes.has(nodeId)) || runId === ended.at(-1)!.id,
          ),
        ),
      );
      assert.isBelow(projection.checkpoints.length, all.checkpoints.length);

      // Found by the session alone, all of a table's rows would be read.
      const whole: Array<string> = [];
      for (const [query, params] of queries) {
        if (!/^\s*(WITH RECURSIVE retained\(node_id\)|SELECT payload_json)/.test(query)) continue;
        const plan = yield* sql.unsafe<{ readonly detail: string }>(
          `EXPLAIN QUERY PLAN ${query}`,
          params,
        );
        for (const { detail } of plan)
          if (
            /^(SCAN|SEARCH) orchestration_v2_projection_(runs|run_attempts|provider_turns|checkpoints) USING (COVERING )?INDEX \S+ \(thread_id=\?\)$/.test(
              detail,
            ) &&
            // The latest finished one: a walk from the end that stops at the first.
            !detail.includes("checkpoints_latest_ready_idx")
          )
            whole.push(detail);
      }
      assert.deepEqual(whole, []);
    }),
  );
});
