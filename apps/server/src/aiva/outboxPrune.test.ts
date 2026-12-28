// @effect-diagnostics nodeBuiltinImport:off -- one test needs a database file, which has readers beside the writer.
/** P67: T3's hourly clean-up of finished jobs reads only the old ones, and removes few at a time. */
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterAll, assert, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";
import type * as Tracer from "effect/Tracer";

import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";

const folder = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "outbox-prune-"));
afterAll(() => NodeFS.rmSync(folder, { recursive: true, force: true }));

it.effect("reads old finished jobs from the front, and removes 50 at a time", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const now = yield* DateTime.now;
    const insert = (
      prefix: string,
      count: number,
      age: Duration.Duration,
      status = "succeeded",
    ) => {
      const at = DateTime.formatIso(DateTime.subtractDuration(now, age));
      return sql`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ${count})
        INSERT INTO orchestration_v2_effect_outbox (effect_id, command_id, thread_id, effect_type,
          payload_json, status, available_at, created_at, updated_at, completed_at)
        SELECT ${prefix} || i, 'command', 'thread', 'terminal.cleanup', '{"type":"terminal.cleanup"}',
          ${status}, ${at}, ${at}, ${at}, ${at} FROM n`;
    };
    const observed: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
    const observe: Statement.Transformer = (statement) => {
      observed.push(statement.compile());
      return Effect.succeed(statement);
    };
    const prune = outbox.pruneSettled.pipe(
      Effect.provideService(Statement.CurrentTransformer, observe),
    );
    const left = sql<{ readonly effect_id: string }>`
      SELECT effect_id FROM orchestration_v2_effect_outbox ORDER BY rowid`.pipe(
      Effect.map((rows) => rows.map((row) => row.effect_id)),
    );
    yield* insert("failed:", 1, Duration.days(9), "failed");
    yield* insert("old:", 120, Duration.days(8));
    // Nothing younger is there to stop at.
    assert.equal(yield* prune, 120);
    assert.deepEqual(yield* left, ["failed:1"]);

    yield* insert("old:", 120, Duration.days(8));
    yield* insert("recent:", 2, Duration.hours(1));
    // T3's database can have statistics or none, and SQLite chooses differently without them.
    for (const statistics of [false, true]) {
      if (statistics) yield* sql`ANALYZE`;
      observed.length = 0;
      yield* prune;
      for (const [query, params] of observed) {
        const plan = yield* sql.unsafe<{ readonly detail: string }>(
          `EXPLAIN QUERY PLAN ${query}`,
          params,
        );
        assert.notInclude(plan.map((row) => row.detail).join("\n"), "claim_idx");
      }
      // The first young job, then one read for 50 jobs and one removal.
      assert.lengthOf(observed, statistics ? 2 : 7);
      assert.deepEqual(yield* left, ["failed:1", "recent:1", "recent:2"]);
    }
  }).pipe(
    Effect.provide(
      EffectOutbox.layer.pipe(Layer.provideMerge(Layer.fresh(SqlitePersistence.layerMemory))),
    ),
  ),
);

it.effect("one job from a clock that was ahead doesn't stop it, and nothing goes too early", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const now = yield* DateTime.now;
    const insert = (id: string, made: Duration.Duration, finished: Duration.Duration) => {
      const at = (ago: Duration.Duration) =>
        DateTime.formatIso(
          DateTime.makeUnsafe(DateTime.toEpochMillis(now) - Duration.toMillis(ago)),
        );
      return sql`INSERT INTO orchestration_v2_effect_outbox (effect_id, command_id, thread_id,
          effect_type, payload_json, status, available_at, created_at, updated_at, completed_at)
        VALUES (${id}, 'command', 'thread', 'terminal.cleanup', '{"type":"terminal.cleanup"}',
          'succeeded', ${at(made)}, ${at(made)}, ${at(finished)}, ${at(finished)})`;
    };
    yield* insert("ahead", Duration.days(-900), Duration.days(-900));
    yield* insert("old", Duration.days(9), Duration.days(9));
    yield* insert("finished late", Duration.days(9), Duration.hours(1));
    yield* insert("recent", Duration.days(1), Duration.days(1));
    // Made while the clock was behind, so it lies after a younger one: it stays until that one is old.
    yield* insert("behind", Duration.days(8), Duration.days(8));
    assert.equal(yield* outbox.pruneSettled, 1);
    const left = yield* sql<{ readonly effect_id: string }>`
      SELECT effect_id FROM orchestration_v2_effect_outbox ORDER BY rowid`;
    assert.deepEqual(
      left.map((row) => row.effect_id),
      ["ahead", "finished late", "recent", "behind"],
    );
  }).pipe(
    Effect.provide(
      EffectOutbox.layer.pipe(Layer.provideMerge(Layer.fresh(SqlitePersistence.layerMemory))),
    ),
  ),
);

it.effect("failed jobs in front are passed once, and not by the writer", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const at = DateTime.formatIso(DateTime.subtractDuration(yield* DateTime.now, Duration.days(8)));
    yield* sql`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 420)
      INSERT INTO orchestration_v2_effect_outbox (effect_id, command_id, thread_id, effect_type,
        payload_json, status, available_at, created_at, updated_at, completed_at)
      SELECT i, 'command', 'thread', 'terminal.cleanup', '{"type":"terminal.cleanup"}',
        CASE WHEN i <= 300 THEN 'failed' ELSE 'succeeded' END, ${at}, ${at}, ${at}, ${at} FROM n`;
    const asked: Array<{
      readonly query: string;
      readonly params: ReadonlyArray<unknown>;
      readonly span: Tracer.Span;
    }> = [];
    const pruned = yield* outbox.pruneSettled.pipe(
      Effect.provideService(Statement.CurrentTransformer, (statement, _sql, _fiber, span) => {
        const [query, params] = statement.compile();
        asked.push({ query: query.trim(), params, span });
        return Effect.succeed(statement);
      }),
      Effect.provideService(Statement.SpanPropagationEnabled, true),
    );
    assert.equal(pruned, 120);
    const by = (connection: string) =>
      asked.filter(({ span }) => span.attributes.get("db.connection") === connection);
    // The writer is told which rows, and looks at no others.
    assert.lengthOf(by("writer"), 3);
    for (const { query, params } of by("writer")) {
      assert.match(query, /^DELETE/);
      const plan = yield* sql.unsafe<{ readonly detail: string }>(
        `EXPLAIN QUERY PLAN ${query}`,
        params,
      );
      assert.match(
        plan[0]!.detail,
        /^SEARCH orchestration_v2_effect_outbox USING INTEGER PRIMARY KEY \(rowid=\?\)/,
      );
    }
    // The first young job, then three times the next old ones: each time from where the last ended.
    const from = by("reader")
      .slice(1)
      .map(({ params }) => params[0]);
    assert.deepEqual(from, [0, 350, 400]);
  }).pipe(
    Effect.provide(
      EffectOutbox.layer.pipe(
        Layer.provideMerge(SqlitePersistence.layerFromPath(NodePath.join(folder, "state.sqlite"))),
        Layer.provide(NodeServices.layer),
      ),
    ),
  ),
);
