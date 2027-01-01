// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P75 (AIV-1018): what a person does to a waiting message, or to a session at work, doesn't read its whole history.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import {
  NodeId,
  type OrchestrationV2Command,
  type OrchestrationV2Run,
  ProviderInstanceId,
  type RunId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerReportQueue, makeWorld, otherAccount } from "./reportQueue.testkit.ts";

const settings = NodePath.join(
  NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-command-reads-")),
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

// By the session alone, or by the one index that has the kept nodes of all its turns.
const HISTORY =
  /^(?:SCAN|SEARCH) (\S+) USING INDEX (?:(\S+) \(thread_id=\?\)|(\S+settled_leaf_idx) \(thread_id=\? AND <expr>=\?\))/;
const ALIASES: Record<string, string> = {
  node: "nodes",
  candidate: "nodes",
  subagent: "subagents",
  run: "runs",
  attempt: "run_attempts",
  message: "messages",
  item: "turn_items",
};
/**
 * The reads of `effect`, of any column, that go through all a session ever had: those that find the rows of its turns,
 * tasks, messages or entries by the session alone. One that stops at the first row it wants does so too, by its plan,
 * and is left out if 300 more turns and tasks don't make it dearer.
 */
const wholeReads = Effect.fnUntraced(function* <A, E, R>(
  world: World,
  effect: Effect.Effect<A, E, R>,
) {
  const sql = yield* SqlClient.SqlClient;
  const path = `file:/command-reads-${world.parent}?vfs=memdb`;
  using copy = new NodeSqlite.DatabaseSync(path);
  yield* sql`VACUUM INTO ${path}`;
  const queries: Array<readonly [string, ReadonlyArray<NodeSqlite.SQLInputValue>]> = [];
  yield* effect.pipe(
    Effect.provideService(Statement.CurrentTransformer, (statement) => {
      const [query, params] = statement.compile();
      if (/^\s*(SELECT|WITH)\b/.test(query))
        queries.push([query, params as ReadonlyArray<NodeSqlite.SQLInputValue>]);
      return Effect.succeed(statement);
    }),
  );
  assert.isNotEmpty(queries);
  const suspects = queries.flatMap(([query, params]) => {
    const tables = copy
      .prepare(`EXPLAIN QUERY PLAN ${query}`)
      .all(...params)
      .flatMap(({ detail }) => {
        const [, name = "", index = ""] = HISTORY.exec(String(detail)) ?? [];
        const table = ALIASES[name] ?? name.replace("orchestration_v2_projection_", "");
        // T3's indexes of the failed errors, the turns that bring a result and the entries at work hold no others.
        return Object.values(ALIASES).includes(table) &&
          !/failed_error|delegated_delivery|active_ordinal/.test(index)
          ? [table]
          : [];
      });
    return tables.length === 0 ? [] : [{ query, params, tables }];
  });
  const steps = () =>
    suspects.map(({ query, params }) => {
      const statement = copy.prepare(query);
      statement.all(...params);
      return statement.stat("vmStep");
    });
  const few = steps();
  for (const [table, key] of [
    ["runs", "run_id"],
    ["subagents", "subagent_id"],
  ] as const)
    copy.exec(`
      CREATE TEMP TABLE old AS SELECT * FROM orchestration_v2_projection_${table}
        WHERE thread_id = '${world.parent}' AND status = 'completed' LIMIT 1;
      WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300)
      INSERT INTO orchestration_v2_projection_${table}
      SELECT ${copy
        .prepare(`PRAGMA table_info(orchestration_v2_projection_${table})`)
        .all()
        .map(({ name }) =>
          name === key ? `'old:' || i` : name === "ordinal" ? "-i" : `old.${String(name)}`,
        )
        .join(", ")} FROM old, n;
      DROP TABLE old;`);
  const many = steps();
  return suspects.flatMap(({ query, tables }, index) =>
    tables.every((table) => table === "runs" || table === "subagents") &&
    many[index]! < few[index]! + 300
      ? []
      : [query.replace(/\s+/g, " ").trim()],
  );
});

/** A session with ended turns, a finished task, a turn at work, and three waiting messages. */
const atWork = Effect.fn("atWork")(function* (world: World) {
  const first = yield* world.seedRun(world.parent, 1, "completed");
  yield* world.seedRun(world.parent, 2, "completed");
  yield* world.child("ann", first);
  const turn = yield* world.send(world.parent, "person", "Go on.");
  yield* world.play(turn, "running");
  yield* world.open(turn);
  const waiting: Array<OrchestrationV2Run> = [];
  for (const text of ["One.", "Two.", "Three."])
    waiting.push(yield* world.send(world.parent, "person", text, "queue_after_active"));
  return { turn, one: waiting[0]!, two: waiting[1]!, three: waiting[2]! };
});
const promote = (world: World, queued: OrchestrationV2Run, turn: OrchestrationV2Run) =>
  world.orchestrator.dispatch({
    type: "queued-message.promote-to-steer",
    commandId: world.commandId(),
    threadId: world.parent,
    queuedRunId: queued.id,
    targetRunId: turn.id,
  });
const queue = (world: World) =>
  Effect.map(world.read(world.parent), ({ runs }) =>
    runs
      .filter(({ status }) => status === "queued")
      .toSorted((a, b) => a.queuePosition! - b.queuePosition!)
      .map(({ id }): RunId => id),
  );
/** Where the person's message `text` is: the turns that hold it, and how it's shown. */
const placeOf = (world: World, text: string) =>
  Effect.map(world.read(world.parent), ({ messages, turnItems }) => ({
    messages: messages.filter((message) => message.text === text).map(({ runId }) => runId),
    items: turnItems.flatMap((item) =>
      item.type === "user_message" && item.text === text ? [[item.runId, item.inputIntent]] : [],
    ),
  }));

it.layer(layer, { excludeTestServices: true })("a session at work", (it) => {
  it.effect("takes a waiting message into its turn once, and the others keep their place", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("promote");
      const { turn, one, two, three } = yield* atWork(world);
      assert.deepEqual(yield* wholeReads(world, promote(world, two, turn)), []);
      const there: Effect.Success<ReturnType<typeof placeOf>> = {
        messages: [turn.id],
        items: [[turn.id, "promoted_queued_to_steer"]],
      };
      assert.deepEqual(yield* placeOf(world, "Two."), there);
      assert.deepEqual(yield* queue(world), [one.id, three.id]);
      const { runs } = yield* world.read(world.parent);
      assert.equal(runs.find(({ id }) => id === two.id)?.status, "cancelled");
      assert.equal(runs.find(({ id }) => id === turn.id)?.status, "running");
      // Once the agent has it, it isn't sent again.
      yield* world.deliver;
      yield* world.play(turn, "completed", "Did it.");
      const next = yield* world.nextStarted(turn);
      assert.equal(next.id, one.id);
      assert.deepEqual(yield* placeOf(world, "Two."), there);
    }),
  );

  it.effect("loses no message sent into a turn that ends at that moment", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("promote-late");
      const { turn, one, two, three } = yield* atWork(world);
      yield* promote(world, two, turn);
      yield* world.unread(turn, "Two.");
      yield* world.closed(turn);
      yield* world.deliver;
      yield* world.play(turn, "completed", "Did it.");
      const next = yield* world.nextStarted(turn);
      const { messages } = yield* placeOf(world, "Two.");
      assert.lengthOf(messages, 1);
      const waiting = yield* queue(world);
      assert.include([next.id, ...waiting], messages[0]);
      assert.sameMembers(
        [next.id, ...waiting].filter((id) => id !== messages[0]),
        [one.id, three.id],
      );
    }),
  );

  it.effect("puts a message that came back twice where it was the first time", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("promote-twice");
      const { turn, one, two, three } = yield* atWork(world);
      const comesBack = Effect.fnUntraced(function* (into: OrchestrationV2Run) {
        yield* world.unread(into, "Two.");
        yield* world.closed(into);
        yield* world.deliver;
        const { runs } = yield* world.read(world.parent);
        return runs.find(
          (run) => run.userMessageId === two.userMessageId && run.status === "queued",
        )!;
      });
      yield* promote(world, two, turn);
      const again = yield* comesBack(turn);
      assert.deepEqual(yield* queue(world), [one.id, again.id, three.id]);
      yield* world.play(turn, "completed", "Did it.");
      const next = yield* world.nextStarted(turn);
      assert.equal(next.id, one.id);

      yield* world.play(next, "running");
      yield* world.open(next);
      assert.deepEqual(yield* wholeReads(world, promote(world, again, next)), []);
      const last = yield* comesBack(next);
      assert.notEqual(last.id, again.id);
      assert.deepEqual(yield* queue(world), [last.id, three.id]);
    }),
  );

  it.effect("refuses a message that isn't waiting any more, and a turn that has ended", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("promote-refused");
      const { turn, one, two } = yield* atWork(world);
      yield* world.cancel(two);
      const gone = yield* Effect.flip(promote(world, two, turn));
      assert.include(String(gone.cause), "is not queued");
      const { runs } = yield* world.read(world.parent);
      const ended = runs.find(({ ordinal }) => ordinal === 1)!;
      const late = yield* Effect.flip(promote(world, one, ended));
      assert.include(String(late.cause), "completed and cannot be steered");
      assert.include(yield* queue(world), one.id);
    }),
  );

  it.effect(
    "still restarts an agent that can't take a message at work, and shows the new model",
    () =>
      Effect.gen(function* () {
        const world = yield* makeWorld("promote-restart");
        yield* world.onlyRestarts;
        const { turn } = yield* atWork(world);
        const four = yield* world.send(
          world.parent,
          "person",
          "Four.",
          "queue_after_active",
          "gpt-5.5",
        );
        yield* promote(world, four, turn);
        const { attempts, turnItems } = yield* world.read(world.parent);
        assert.lengthOf(
          attempts.filter(({ runId }) => runId === turn.id),
          2,
        );
        const shown = turnItems.flatMap((item) =>
          item.type === "user_message" && item.text === "Four." ? [item] : [],
        );
        assert.deepEqual(
          shown.map(({ runId, modelSwitch }) => [
            runId,
            modelSwitch?.from.model,
            modelSwitch?.to.model,
          ]),
          [[turn.id, "gpt-5.4", "gpt-5.5"]],
        );
      }),
  );

  const model = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.5" };
  const commands: Record<
    string,
    (
      world: World,
      runs: Effect.Success<ReturnType<typeof atWork>>,
    ) => Omit<OrchestrationV2Command, "commandId">
  > = {
    "an edit of a waiting message": (world, { one }) =>
      ({
        type: "queued-run.edit",
        threadId: world.parent,
        runId: one.id,
        text: "One, please.",
      }) as never,
    "a new place for one": (world, { one, three }) =>
      ({
        type: "queued-run.reorder",
        threadId: world.parent,
        runId: three.id,
        beforeRunId: one.id,
      }) as never,
    "another model": (world) =>
      ({
        type: "thread.model-selection.set",
        threadId: world.parent,
        modelSelection: model,
      }) as never,
    "an interruption": (world, { turn }) =>
      ({ type: "run.interrupt", threadId: world.parent, runId: turn.id }) as never,
    "a Stop": (world) => ({ type: "thread.stop", threadId: world.parent }) as never,
  };
  it.effect.each(Object.keys(commands))("reads no whole history for %s", (name) =>
    Effect.gen(function* () {
      const world = yield* makeWorld(name.replaceAll(/\W+/g, "-"));
      const runs = yield* atWork(world);
      const command = {
        ...commands[name]!(world, runs),
        commandId: world.commandId(),
      } as OrchestrationV2Command;
      assert.deepEqual(yield* wholeReads(world, world.orchestrator.dispatch(command)), []);
    }),
  );

  it.effect("changes to another account without reading its history, and not while it works", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("account");
      const change = world.orchestrator.dispatch({
        type: "provider.switch",
        commandId: world.commandId(),
        threadId: world.parent,
        modelSelection: otherAccount,
      });
      const { turn, one, two, three } = yield* atWork(world);
      let refused: unknown;
      assert.deepEqual(
        yield* wholeReads(
          world,
          Effect.flip(change).pipe(Effect.tap((error) => Effect.sync(() => (refused = error)))),
        ),
        [],
      );
      assert.include(String(refused), "has an active turn");

      for (const run of [one, two, three]) yield* world.cancel(run);
      yield* world.closed(turn);
      yield* world.play(turn, "completed", "Did it.");
      const changed = world.orchestrator.dispatch({
        type: "provider.switch",
        commandId: world.commandId(),
        threadId: world.parent,
        modelSelection: otherAccount,
      });
      assert.deepEqual(yield* wholeReads(world, changed), []);
      const { thread } = yield* world.read(world.parent);
      assert.equal(thread.providerInstanceId, otherAccount.instanceId);
    }),
  );

  it.effect("stops without reading its history when it never delegated a task", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("stop-alone");
      const first = yield* world.seedRun(world.parent, 1, "completed");
      // A task its agent started by itself.
      yield* world.child("ann", first);
      const [task] = (yield* world.read(world.parent)).subagents;
      yield* world.write([
        {
          type: "subagent.updated" as const,
          threadId: world.parent,
          occurredAt: task!.updatedAt,
          payload: { ...task!, origin: "provider_native" as const, childThreadId: null },
        },
      ]);
      const turn = yield* world.send(world.parent, "person", "Go on.");
      yield* world.play(turn, "running");
      yield* world.open(turn);
      const stop = world.orchestrator.dispatch({
        type: "thread.stop",
        commandId: world.commandId(),
        threadId: world.parent,
      });
      assert.deepEqual(yield* wholeReads(world, stop), []);
    }),
  );

  it.effect("ends a task whose sub-session is idle at a Stop, and reads only that one's node", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("stop-orphan");
      yield* atWork(world);
      const { nodes, subagents } = yield* world.read(world.parent);
      const [done] = subagents;
      const open = { status: "running" as const, completedAt: null };
      const ids = [NodeId.make("task:orphan:1"), NodeId.make("task:orphan:2")];
      // Follow-ups to a sub-session that has nothing to do: no turn of it is theirs.
      for (const id of ids)
        yield* world.write([
          {
            type: "subagent.updated" as const,
            threadId: world.parent,
            occurredAt: done!.updatedAt,
            payload: { ...done!, ...open, id, result: null },
          },
          {
            type: "node.updated" as const,
            threadId: world.parent,
            nodeId: id,
            occurredAt: done!.updatedAt,
            payload: { ...nodes[0]!, ...open, id, kind: "subagent" as const, runId: null },
          },
        ]);
      const stop = world.orchestrator.dispatch({
        type: "thread.stop",
        commandId: world.commandId(),
        threadId: world.parent,
      });
      assert.deepEqual(yield* wholeReads(world, stop), []);
      const after = yield* world.read(world.parent);
      for (const rows of [after.subagents, after.nodes])
        assert.deepEqual(
          rows.filter(({ id }) => ids.includes(id)).map(({ status }) => status),
          ["cancelled", "cancelled"],
        );
    }),
  );

  it.effect("settles what a Stop left open without reading its history", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("settle");
      const { turn } = yield* atWork(world);
      const { attempts, providerTurns, subagents } = yield* world.read(world.parent);
      const attempt = attempts.find(({ id }) => id === turn.activeAttemptId)!;
      const [done] = subagents;
      const id = NodeId.make("task:its-own");
      // One the agent started by itself in this turn.
      yield* world.write([
        {
          type: "run-attempt.updated" as const,
          threadId: world.parent,
          runId: turn.id,
          occurredAt: done!.updatedAt,
          payload: { ...attempt, status: "running" as const, startedAt: done!.updatedAt },
        },
        {
          type: "subagent.updated" as const,
          threadId: world.parent,
          runId: turn.id,
          occurredAt: done!.updatedAt,
          payload: {
            ...done!,
            id,
            runId: turn.id,
            parentNodeId: turn.rootNodeId!,
            origin: "provider_native" as const,
            childThreadId: null,
            status: "running" as const,
            result: null,
            completedAt: null,
          },
        },
      ]);
      yield* world.orchestrator.dispatch({
        type: "thread.stop",
        commandId: world.commandId(),
        threadId: world.parent,
      });
      const settle = world.orchestrator.dispatch({
        type: "thread.background-work.settle",
        commandId: world.commandId(),
        threadId: world.parent,
        providerThreadId: turn.providerThreadId!,
        providerTurnId: providerTurns.find(({ status }) => status === "running")!.id,
      });
      assert.deepEqual(yield* wholeReads(world, settle), []);
      const after = yield* world.read(world.parent);
      assert.equal(after.runs.find((run) => run.id === turn.id)?.status, "interrupted");
      assert.equal(after.nodes.find((node) => node.id === turn.rootNodeId)?.status, "interrupted");
      assert.equal(after.subagents.find((task) => task.id === id)?.status, "interrupted");
      assert.equal(after.subagents.find((task) => task.id === done!.id)?.status, "completed");
    }),
  );

  it.effect("stops its sub-sessions without reading every task it ever gave them", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("stop-tasks");
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const first = yield* world.seedRun(world.parent, 1, "completed");
      const ann = yield* world.child("ann", first);
      yield* world.seedRun(ann.threadId, 2, "running");
      const [task] = (yield* world.read(world.parent)).subagents;
      yield* world.write(
        [1, 2, 3].map((n) => ({
          type: "subagent.updated" as const,
          threadId: world.parent,
          occurredAt: task!.updatedAt,
          payload: { ...task!, id: NodeId.make(`again:${n}`) },
        })),
      );
      const job = threads.stopDelegatedTasks({
        threadId: world.parent,
        commandId: world.commandId(),
      });
      assert.deepEqual(yield* wholeReads(world, job), []);
      const { turnItems } = yield* world.read(ann.threadId);
      assert.isTrue(turnItems.some((item) => item.type === "run_interrupt_request"));
      const looked = yield* threads.getThreadRecords(world.parent, ["subagents"], {
        omitSettledSubagents: true,
        subagentPerChild: true,
      });
      assert.lengthOf(looked.subagents, 1);
    }),
  );

  it.effect("looks up no node of a task for a message, but those of the turns it reads", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("message-nodes");
      const sql = yield* SqlClient.SqlClient;
      yield* atWork(world);
      const queries: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
      yield* world.send(world.parent, "person", "Four.", "queue_after_active").pipe(
        Effect.provideService(Statement.CurrentTransformer, (statement) => {
          const compiled = statement.compile();
          if (
            /^\s*SELECT payload_json\s+FROM orchestration_v2_projection_nodes AS node/.test(
              compiled[0],
            )
          )
            queries.push(compiled);
          return Effect.succeed(statement);
        }),
      );
      const settled = yield* Effect.forEach(
        queries.filter(([query]) => query.includes("AS settled")),
        ([query, params]) =>
          Effect.map(
            sql.unsafe<{ readonly detail: string }>(`EXPLAIN QUERY PLAN ${query}`, params),
            (plan) => plan.map(({ detail }) => detail).filter((detail) => / settled /.test(detail)),
          ),
      );
      assert.isNotEmpty(settled);
      for (const detail of settled.flat()) assert.include(detail, "(subagent_id=?)");
    }),
  );

  it.effect("keeps an edited message's place, and its entry if it was in a turn before", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("edit");
      const { turn, one, two, three } = yield* atWork(world);
      const edit = (run: RunId, text: string) =>
        world.orchestrator.dispatch({
          type: "queued-run.edit",
          commandId: world.commandId(),
          threadId: world.parent,
          runId: run,
          text,
        });
      yield* edit(two.id, "Two, please.");
      assert.deepEqual((yield* placeOf(world, "Two, please.")).messages, [two.id]);
      assert.deepEqual(yield* queue(world), [one.id, two.id, three.id]);

      // Sent into a turn that ended without reading it, it waits again, and keeps the entry it got there.
      yield* promote(world, two, turn);
      yield* world.unread(turn, "Two, please.");
      yield* world.closed(turn);
      yield* world.deliver;
      const waits = (yield* placeOf(world, "Two, please.")).messages[0]!;
      assert.include(yield* queue(world), waits);
      assert.lengthOf((yield* placeOf(world, "Two, please.")).items, 1);
      yield* edit(waits, "Two, now.");
      const now = yield* placeOf(world, "Two, now.");
      assert.deepEqual(now.messages, [waits]);
      assert.lengthOf(now.items, 1);
      assert.deepEqual(yield* placeOf(world, "Two, please."), { messages: [], items: [] });
    }),
  );
});
