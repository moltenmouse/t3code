// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P76 (AIV-1018): opening a session reads what it shows and what's at work, not every turn the session ever had.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import {
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  PlanId,
  ProviderDriverKind,
  ProviderTurnId,
  type RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ensureReadIndexes } from "./readIndexes.ts";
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

/** Eight ended turns. */
const longSession = Effect.fn("longSession")(function* (name: string) {
  const world = yield* makeWorld(name);
  const ended: Array<OrchestrationV2Run> = [];
  for (let turn = 1; turn <= 8; turn++) {
    const run = yield* world.send(world.parent, "person", `Do ${turn}.`);
    yield* world.play(run, "running");
    yield* world.play(run, "completed");
    yield* answered(world, run);
    ended.push(run);
  }
  return { world, ended };
});
const ids = (rows: ReadonlyArray<{ readonly id: string }>) =>
  rows.map(({ id }) => String(id)).toSorted();
const open = (world: World, threadId = world.parent) =>
  Effect.map(
    world.orchestrator.getThreadSnapshotWindow(threadId, { rowLimit: 2 }),
    ({ projection }) => projection,
  );

it.layer(layer, { excludeTestServices: true })("opening a long session", (it) => {
  it.effect("reads the turns it shows and those at work, and no others", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const { world, ended } = yield* longSession("opening");
      const atWork = yield* world.send(world.parent, "person", "Go on.");
      yield* world.play(atWork, "running");
      yield* world.open(atWork);
      const waiting = yield* world.send(world.parent, "person", "Then this.", "queue_after_active");

      const queries: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
      const projection = yield* open(world).pipe(
        Effect.provideService(Statement.CurrentTransformer, (statement) => {
          queries.push(statement.compile());
          return Effect.succeed(statement);
        }),
      );

      // What the opening gives is what its rule takes from the whole session.
      const all = yield* world.read(world.parent);
      const kept = new Set<string>([atWork.id, waiting.id]);
      for (const { runId } of projection.turnItems) if (runId !== null) kept.add(runId);
      assert.isBelow(kept.size, 5);
      const ofKept = ({ runId }: { readonly runId: RunId | null }) =>
        runId !== null && kept.has(runId);
      const nodes = new Set(all.nodes.filter(ofKept).map(({ id }) => id));
      assert.deepEqual(ids(projection.runs), ids(all.runs.filter(({ id }) => kept.has(id))));
      assert.deepEqual(ids(projection.nodes), [...nodes].map(String).toSorted());
      assert.deepEqual(ids(projection.attempts), ids(all.attempts.filter(ofKept)));
      const turns = all.providerTurns.filter(({ nodeId }) => nodeId !== null && nodes.has(nodeId));
      assert.deepEqual(ids(projection.providerTurns), ids(turns));
      assert.isBelow(turns.length, all.providerTurns.length);
      // The last finished turn's diff stays in reach.
      const checkpoints = all.checkpoints.filter(
        (row) => ofKept(row) || row.runId === ended.at(-1)!.id,
      );
      assert.isNotEmpty(checkpoints);
      assert.deepEqual(ids(projection.checkpoints), ids(checkpoints));
      assert.isBelow(checkpoints.length, all.checkpoints.length);

      // Found by the session alone, all of a table's rows would be read.
      const whole: Array<string> = [];
      for (const [query, params] of queries) {
        if (!/^\s*(WITH RECURSIVE retained\(node_id\)|SELECT payload_json)/.test(query)) continue;
        const plan = yield* sql.unsafe<{ readonly detail: string }>(
          `EXPLAIN QUERY PLAN ${query}`,
          params,
        );
        // By status only the unfinished ones: a second such look-up would read every finished one.
        const byStatus = plan.filter(({ detail }) =>
          /_checkpoints USING .* \(thread_id=\? AND status=\?\)$/.test(detail),
        );
        whole.push(...byStatus.slice(1).map(({ detail }) => detail));
        for (const { detail } of plan)
          if (
            /^(SCAN|SEARCH) orchestration_v2_projection_(runs|run_attempts|provider_turns|checkpoints)\b/.test(
              detail,
            ) &&
            !/\((thread_id=\? AND (status|run_id|node_id)=\?|(rowid|run_id|provider_turn_id|checkpoint_id)=\?)\)$/.test(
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

  it.effect("has what an entry it shows names, and what no turn does", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const { world, ended } = yield* longSession("named");
      const now = yield* DateTime.now;
      const last = ended.at(-1)!;
      yield* world.write([
        {
          type: "turn-item.updated" as const,
          threadId: last.threadId,
          runId: last.id,
          occurredAt: now,
          payload: {
            id: TurnItemId.make("item:names"),
            threadId: last.threadId,
            runId: last.id,
            nodeId: last.rootNodeId,
            providerThreadId: last.providerThreadId,
            providerTurnId: ProviderTurnId.make(`provider-turn:${ended[2]!.id}`),
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 9_000,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "checkpoint",
            checkpointId: `checkpoint:${ended[1]!.id}`,
            scopeId: `scope:${last.threadId}`,
            files: [],
          } as unknown as OrchestrationV2TurnItem,
        },
      ]);
      // The state before the first turn, two that aren't finished, one of a node in view, and the latest finished one.
      const elsewhere = "node:elsewhere";
      for (const [name, ordinal, run, node, status, appOrdinal] of [
        ["first", 0, null, elsewhere, "ready", null],
        ["pending", 50, ended[3]!.id, elsewhere, "pending", null],
        ["capturing", 51, ended[4]!.id, elsewhere, "capturing", null],
        ["of its node", 52, ended[5]!.id, last.rootNodeId, "ready", null],
        ["latest", 53, ended[5]!.id, elsewhere, "ready", 99],
      ] as const)
        yield* sql`INSERT INTO orchestration_v2_projection_checkpoints
          (checkpoint_id, thread_id, scope_id, run_id, node_id, ordinal_within_scope,
            app_run_ordinal, status, captured_at, payload_json)
          SELECT ${`checkpoint:${name}`}, thread_id, scope_id, ${run}, ${node}, ${ordinal},
            ${appOrdinal}, ${status}, captured_at,
            json_set(payload_json, '$.id', ${`checkpoint:${name}`}, '$.runId', ${run},
              '$.nodeId', ${node}, '$.ordinalWithinScope', ${ordinal}, '$.appRunOrdinal', ${appOrdinal})
          FROM orchestration_v2_projection_checkpoints
          WHERE checkpoint_id = ${`checkpoint:${last.id}`}`;
      const projection = yield* open(world);
      const shown = new Set(projection.turnItems.flatMap(({ runId }) => runId ?? []));
      assert.include(ids(projection.turnItems), "item:names");
      assert.isFalse(shown.has(ended[1]!.id) || shown.has(ended[2]!.id));
      assert.deepEqual(
        ids(projection.checkpoints),
        [
          "checkpoint:first",
          "checkpoint:pending",
          "checkpoint:capturing",
          "checkpoint:of its node",
          "checkpoint:latest",
          `checkpoint:${ended[1]!.id}`,
          ...[...shown].map((id) => `checkpoint:${id}`),
        ].toSorted(),
      );
      assert.deepEqual(
        ids(projection.providerTurns),
        [ended[2]!.id, ...shown].map((id) => `provider-turn:${id}`).toSorted(),
      );
    }),
  );

  it.effect("has what the agent is at, though its turn here has ended", () =>
    Effect.gen(function* () {
      const { world, ended } = yield* longSession("still-at-work");
      const before = yield* open(world);
      const old = ended[2]!;
      assert.notInclude(ids(before.nodes), String(old.rootNodeId));
      const now = yield* DateTime.now;
      yield* world.write([
        {
          type: "provider-turn.updated" as const,
          threadId: old.threadId,
          driver: ProviderDriverKind.make("codex"),
          occurredAt: now,
          payload: {
            id: ProviderTurnId.make("at-work"),
            providerThreadId: old.providerThreadId!,
            nodeId: old.rootNodeId!,
            runAttemptId: null,
            nativeTurnRef: null,
            ordinal: 90,
            status: "running",
            startedAt: now,
            completedAt: null,
          },
        },
      ]);
      const projection = yield* open(world);
      // Its node comes with it, and so does what that node had before.
      assert.deepEqual(
        ids(projection.nodes),
        [...ids(before.nodes), String(old.rootNodeId)].toSorted(),
      );
      assert.deepEqual(
        ids(projection.providerTurns),
        [...ids(before.providerTurns), "at-work", `provider-turn:${old.id}`].toSorted(),
      );
    }),
  );

  it.effect("has the turn of the latest to-do list, and the last one that started", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const { world, ended } = yield* longSession("to-do");
      const started = yield* world.send(world.parent, "person", "No entry of this is shown.");
      yield* world.play(started, "running");
      yield* world.play(started, "completed");
      yield* answered(world, started);
      const atWork = yield* world.send(world.parent, "person", "Nor of this.");
      const waiting = yield* world.send(world.parent, "person", "Then this.", "queue_after_active");
      // As if it had been withdrawn before it began, which leaves the one before as the last that started.
      yield* sql`UPDATE orchestration_v2_projection_runs SET status = 'cancelled',
        payload_json = json_set(payload_json, '$.status', 'cancelled', '$.startedAt', NULL)
        WHERE run_id = ${atWork.id}`;
      yield* sql`DELETE FROM orchestration_v2_projection_turn_items
        WHERE run_id IN (${started.id}, ${atWork.id}, ${waiting.id})`;
      const without = yield* open(world);
      assert.notInclude(ids(without.runs), String(started.id));
      assert.notInclude(ids(without.runs), String(ended[3]!.id));
      yield* world.write([
        {
          type: "plan.updated" as const,
          threadId: world.parent,
          runId: ended[3]!.id,
          occurredAt: yield* DateTime.now,
          payload: {
            id: PlanId.make("plan:to-do"),
            threadId: world.parent,
            runId: ended[3]!.id,
            nodeId: ended[3]!.rootNodeId!,
            status: "active" as const,
            kind: "todo_list" as const,
            steps: [],
          },
        },
      ]);
      const runs = ids((yield* open(world)).runs);
      assert.deepEqual(
        runs,
        [...ids(without.runs), String(started.id), String(ended[3]!.id)].toSorted(),
      );
    }),
  );

  it.effect("shows a fork what it took over, and no later turn", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const { world, ended } = yield* longSession("source");
      const fork = ThreadId.make("thread:fork");
      yield* world.orchestrator.dispatch({
        type: "thread.fork",
        commandId: world.commandId(),
        sourceThreadId: world.parent,
        targetThreadId: fork,
        sourcePoint: { type: "run", runId: ended[2]!.id },
        createdBy: "user",
        creationSource: "web",
      });
      const shown = Effect.map(open(world, fork), ({ visibleTurnItems }) =>
        visibleTurnItems.map(({ sourceItemId }) => String(sourceItemId)),
      );
      assert.include(yield* shown, `answer:${ended[2]!.id}`);
      assert.notInclude(yield* shown, `answer:${ended[3]!.id}`);
      // The turn it starts from counts even if it has no entry to show.
      yield* sql`DELETE FROM orchestration_v2_projection_turn_items WHERE run_id = ${ended[2]!.id}`;
      assert.include(yield* shown, `answer:${ended[1]!.id}`);
      assert.notInclude(yield* shown, `answer:${ended[3]!.id}`);
    }),
  );

  it.effect("works without the indexes a start couldn't make, and so does a message", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const { world } = yield* longSession("no-indexes");
      const before = yield* open(world);
      const ours = yield* sql<{ readonly name: string }>`SELECT name FROM sqlite_schema
        WHERE type = 'index' AND (name LIKE 'aiva_%'
          OR name = 'orchestration_v2_projection_checkpoints_latest_ready_idx')`;
      assert.isAbove(ours.length, 10);
      for (const { name } of ours) yield* sql`DROP INDEX ${sql(name)}`;
      assert.deepEqual(yield* open(world), before);

      const turn = yield* world.send(world.parent, "person", "Go on.");
      yield* world.play(turn, "running");
      yield* world.open(turn);
      const waiting = yield* world.send(world.parent, "person", "Then this.", "queue_after_active");
      yield* world.orchestrator.dispatch({
        type: "queued-message.promote-to-steer",
        commandId: world.commandId(),
        threadId: world.parent,
        queuedRunId: waiting.id,
        targetRunId: turn.id,
      });
      const after = yield* open(world);
      assert.include(
        after.messages.filter(({ runId }) => runId === turn.id).map(({ text }) => text),
        "Then this.",
      );
      yield* ensureReadIndexes(sql);
      assert.lengthOf(
        yield* sql`SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name LIKE 'aiva_%'`,
        ours.length - 1,
      );
    }),
  );
});
