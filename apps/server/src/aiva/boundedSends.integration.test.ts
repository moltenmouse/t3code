// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P60 (AIV-1008): an agent's send and a report's delivery read only the turns they look at, and land where they did.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  type OrchestrationV2Run,
  ProjectId,
  type ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerReportQueue, makeWorld } from "./reportQueue.testkit.ts";

const settings = NodePath.join(
  NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-bounded-sends-")),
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
type Mode = "auto" | "queue" | "steer" | "restart";

const sendTo = (world: World, threadId: ThreadId, mode: Mode, key: string) =>
  Effect.gen(function* () {
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const { projectId } = (yield* world.read(threadId)).thread;
    return yield* threads.sendToThread({
      projectId: ProjectId.make(projectId),
      threadId,
      commandId: CommandId.make(`command:mcp:test:thread-send:${key}`),
      messageId: MessageId.make(`message:mcp:test:thread-send:${key}`),
      text: `Sent ${key}.`,
      attachments: [],
      mode,
      createdBy: "agent",
      creationSource: "mcp",
    });
  });

/** A turn at work in the parent, after one that has ended. */
const atWork = Effect.fn("atWork")(function* (world: World) {
  yield* world.seedRun(world.parent, 1, "completed");
  const run = yield* world.send(world.parent, "person", "Go on.");
  yield* world.play(run, "running");
  return (yield* world.read(world.parent)).runs.find((row) => row.id === run.id)!;
});
const writeRun = Effect.fn("writeRun")(function* (
  world: World,
  run: OrchestrationV2Run,
  over: Partial<OrchestrationV2Run>,
) {
  yield* world.write([
    {
      type: "run.updated",
      threadId: run.threadId,
      runId: run.id,
      occurredAt: yield* DateTime.now,
      payload: { ...run, ...over },
    },
  ]);
});
/** The provider's turn of a run has ended. */
const turnEnds = Effect.fn("turnEnds")(function* (world: World, run: OrchestrationV2Run) {
  const now = yield* DateTime.now;
  const turn = (yield* world.read(run.threadId)).providerTurns.find(
    (row) => row.runAttemptId === run.activeAttemptId,
  )!;
  yield* world.write([
    {
      type: "provider-turn.updated",
      threadId: run.threadId,
      runId: run.id,
      driver: "codex" as never,
      occurredAt: now,
      payload: { ...turn, status: "completed", completedAt: now },
    },
  ]);
});

/** The states a session can be in as something is sent to it. */
const states = {
  idle: (world: World) => world.seedRun(world.parent, 1, "completed"),
  "at work": (world: World) => Effect.tap(atWork(world), world.open),
  "at work, the provider's turn not open yet": atWork,
  "a turn starts": (world: World) => world.send(world.parent, "person", "Go on."),
  "at work for others' mail": (world: World) =>
    Effect.gen(function* () {
      yield* world.seedRun(world.parent, 1, "completed");
      const run = yield* world.send(world.parent, "quiet", "You have mail.");
      yield* world.play(run, "running");
      yield* world.open(run);
    }),
  "a report waits behind a turn": (world: World) =>
    Effect.gen(function* () {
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
    }),
  "ended, but its end isn't stored": (world: World) =>
    Effect.gen(function* () {
      const run = yield* atWork(world);
      yield* world.open(run);
      yield* turnEnds(world, run);
    }),
  "at work, but put back to starting": (world: World) =>
    Effect.gen(function* () {
      const run = yield* atWork(world);
      yield* world.open(run);
      yield* writeRun(world, run, { status: "starting", startedAt: null });
    }),
  "out of usage": (world: World) =>
    Effect.gen(function* () {
      const run = yield* atWork(world);
      yield* world.play(run, "failed", undefined, "limit");
    }),
  "being stopped": (world: World) =>
    Effect.gen(function* () {
      const run = yield* atWork(world);
      yield* world.open(run);
      yield* world.stopped(run);
    }),
  "stopped, with a message held": (world: World) =>
    Effect.gen(function* () {
      const run = yield* atWork(world);
      yield* world.send(world.parent, "person", "Then this.", "queue_after_active");
      yield* world.orchestrator.dispatch({
        type: "thread.stop",
        commandId: world.commandId(),
        threadId: world.parent,
      });
      yield* world.until(
        "the turn has ended",
        Effect.map(
          world.read(world.parent),
          ({ runs }) => runs.find((row) => row.id === run.id)?.status === "interrupted",
        ),
      );
    }),
};

it.layer(layer, { excludeTestServices: true })("a send", (it) => {
  it.effect.each(Object.keys(states) as ReadonlyArray<keyof typeof states>)(
    "lands where it did: %s",
    (state) =>
      Effect.gen(function* () {
        const landed: Record<string, string> = {};
        for (const mode of ["auto", "queue", "steer", "restart"] as const) {
          const world = yield* makeWorld(`${state.replaceAll(/\W+/g, "-")}-${mode}`);
          yield* states[state](world);
          const there = new Set((yield* world.read(world.parent)).runs.map((run) => run.id));
          const key = `${state.replaceAll(/\W+/g, "-")}-${mode}`;
          const describe = Effect.gen(function* () {
            const { delivery, run, turnItem, message } = yield* sendTo(
              world,
              world.parent,
              mode,
              key,
            );
            const stored = (yield* world.read(world.parent)).runs.find((row) => row.id === run.id);
            assert.equal(stored?.status, run.status);
            assert.equal(message.runId, run.id);
            return [
              delivery,
              there.has(run.id) ? "into the turn" : "its own turn",
              run.status,
              ...(run.queueHeld === true ? ["held"] : []),
              ...(turnItem === null ? [] : [turnItem.inputIntent]),
            ].join(", ");
          }).pipe(Effect.catch((error) => Effect.succeed(error._tag)));
          landed[mode] = yield* describe;
          // Sent again with the same key, as a client that lost the answer does.
          const again = yield* describe;
          if (again !== landed[mode]) landed[mode] += `; again: ${again}`;
        }
        assert.deepEqual(landed, expected[state]);
      }),
  );

  it.effect.each(["starts at once", "waits behind another"] as const)(
    "says the same of a message that was sent again as a turn of its own: it %s",
    (what) =>
      Effect.gen(function* () {
        const world = yield* makeWorld(`sent-again-${what.length}`);
        const run = yield* atWork(world);
        yield* world.open(run);
        const key = `again-${what.length}`;
        assert.equal((yield* sendTo(world, world.parent, "auto", key)).delivery, "steered");
        yield* turnEnds(world, run);
        if (what === "waits behind another")
          yield* world.send(world.parent, "person", "Meanwhile.", "queue_after_active");
        yield* world.play(run, "completed", "Done.");
        if (what === "waits behind another") yield* world.nextStarted(run);
        yield* world.resend(run, `Sent ${key}.`);
        const { delivery, run: own, turnItem } = yield* sendTo(world, world.parent, "auto", key);
        assert.notEqual(own.id, run.id);
        const got: ReadonlyArray<unknown> = [
          delivery,
          own.status,
          turnItem?.inputIntent,
          turnItem?.runId === run.id,
        ];
        assert.deepEqual(got, sentAgain[what]);
      }),
  );

  it.effect("and a report read no turn they don't look at", () =>
    Effect.gen(function* () {
      const world = yield* makeWorld("reads");
      const sql = yield* SqlClient.SqlClient;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const old = yield* Effect.forEach([1, 2, 3, 4, 5], (ordinal) =>
        world.seedRun(world.parent, ordinal, "completed"),
      );
      const ann = yield* world.child("ann", old[4]!);
      const run = yield* world.send(world.parent, "person", "Go on.");
      yield* world.play(run, "running");
      const selects: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
      const watching: Statement.Transformer = (statement) => {
        const compiled = statement.compile();
        if (/^\s*SELECT payload_json\s+FROM orchestration_v2_projection_runs\b/.test(compiled[0]))
          selects.push(compiled);
        return Effect.succeed(statement);
      };
      const readRuns = Effect.fnUntraced(function* (what: string) {
        const ids = new Set<string>();
        for (const [query, params] of selects.splice(0))
          for (const row of yield* sql.unsafe<{ payload_json: string }>(query, params))
            ids.add(JSON.parse(row.payload_json).id);
        assert.isAbove(ids.size, 0, what);
        assert.deepEqual(
          old.map((row) => row.id).filter((id) => ids.has(id)),
          [],
          what,
        );
      });
      // The two reads around a send; what the send itself reads under the lock is t3's.
      const target = yield* threads
        .getThreadRecords(world.parent, ["runs", "providerTurns"], {
          touched: { runningRuns: true },
        })
        .pipe(Effect.provideService(Statement.CurrentTransformer, watching));
      assert.deepEqual(
        target.runs.map((row) => row.id),
        [run.id],
      );
      yield* readRuns("before a send");
      const sent = yield* sendTo(world, world.parent, "queue", "reads");
      assert.deepEqual(
        sent.projection.runs.map((row) => row.id),
        [sent.run.id],
      );
      // A report's delivery: the run that asked, and none it was written into yet.
      const asked = yield* world.send(ann.threadId, "parent", "Measure it.");
      yield* world.play(asked, "running");
      yield* world.play(asked, "completed", "It is 42.");
      yield* world.until(
        "the report waits",
        Effect.map(world.waitingReports, (all) => all.length === 1),
      );
      const [report] = yield* world.waitingReports;
      const { parentRunId } = report!.message.delegatedCompletion!;
      const delivery = yield* threads
        .getThreadRecords(world.parent, ["messages", "runs", "providerTurns"], {
          messageIds: [report!.message.id],
          touched: { runId: parentRunId, messageId: report!.message.id },
        })
        .pipe(Effect.provideService(Statement.CurrentTransformer, watching));
      assert.deepEqual(
        new Set(delivery.runs.map((row) => row.id)),
        new Set([parentRunId, report!.run.id]),
      );
      yield* readRuns("a report's delivery");
    }),
  );
});

const none = "ThreadManagementNoSteerableRunError";
const started = "started, its own turn, starting, turn_start";
const queued = "queued, its own turn, queued";
const steered = "steered, into the turn, running, steer";
const restarted = "restarted, into the turn, starting, steer";
const refused = "OrchestratorDispatchError; again: OrchestratorCommandPreviouslyRejectedError";
/** Recorded with t3 as it was before P60. */
const expected: Record<keyof typeof states, Record<Mode, string>> = {
  idle: { auto: started, queue: started, steer: none, restart: none },
  "at work": { auto: steered, queue: queued, steer: steered, restart: restarted },
  "at work, the provider's turn not open yet": {
    auto: queued,
    queue: queued,
    steer: none,
    restart: none,
  },
  "a turn starts": { auto: queued, queue: queued, steer: none, restart: none },
  "at work for others' mail": { auto: steered, queue: queued, steer: steered, restart: restarted },
  "a report waits behind a turn": {
    auto: queued,
    queue: queued,
    steer: steered,
    restart: restarted,
  },
  "ended, but its end isn't stored": { auto: queued, queue: queued, steer: none, restart: none },
  "at work, but put back to starting": { auto: queued, queue: queued, steer: none, restart: none },
  "out of usage": { auto: queued, queue: queued, steer: none, restart: none },
  "being stopped": { auto: queued, queue: queued, steer: refused, restart: queued },
  "stopped, with a message held": { auto: started, queue: started, steer: none, restart: none },
};
const sentAgain = {
  "starts at once": ["queued", "starting", "queued_turn", false],
  "waits behind another": ["queued", "queued", "queued_turn", false],
};
