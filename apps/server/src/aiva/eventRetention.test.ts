import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { firstEventAfter } from "./eventRetention.ts";
import { ensureReadIndexes } from "./readIndexes.ts";

const NOW = Date.UTC(2026, 11, 7, 12);
const MINUTE = 60_000;

const insert = Effect.fn(function* (sequence: number, ageMs: number) {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`INSERT INTO orchestration_events (sequence, event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at, actor_kind, payload_json, metadata_json)
    VALUES (${sequence}, ${`e${sequence}`}, 'thread', 't', ${sequence}, 'node.updated',
      ${DateTime.formatIso(DateTime.makeUnsafe(NOW - ageMs))}, 'server', '{}', '{}')`;
});

const cutoff = (retainedMs: number) => DateTime.makeUnsafe(NOW - retainedMs);

describe("event retention (P34)", () => {
  it.effect(
    "never prunes an event younger than the window, whatever comes after it (AIV-793)",
    () =>
      Effect.gen(function* () {
        // Sol's case: one stream aged 180, 119, 122, 122 and 0 minutes, in sequence order.
        for (const [sequence, minutes] of [
          [1, 180],
          [2, 119],
          [3, 122],
          [4, 122],
          [5, 0],
        ] as const) {
          yield* insert(sequence, minutes * MINUTE);
        }
        const sql = yield* SqlClient.SqlClient;
        // Two hours kept: the first event younger than that is the 119-minute one, so only 1 goes.
        expect(yield* firstEventAfter(sql, 0, 5, cutoff(120 * MINUTE))).toBe(2);
        expect(yield* firstEventAfter(sql, 2, 5, cutoff(120 * MINUTE))).toBe(5);
        expect(yield* firstEventAfter(sql, 0, 5, cutoff(200 * MINUTE))).toBe(1);
        expect(yield* firstEventAfter(sql, 0, 5, cutoff(-MINUTE))).toBe(6);
      }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("reads event times from the index, not the events (AIV-793)", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* ensureReadIndexes(sql);
      for (let n = 1; n <= 50; n++) yield* insert(n, (60 - n) * 5 * MINUTE);
      const statements: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
      const observe: Statement.Transformer = (statement) => {
        statements.push(statement.compile());
        return Effect.succeed(statement);
      };
      expect(
        yield* firstEventAfter(sql, 10, 50, cutoff(120 * MINUTE)).pipe(
          Effect.provideService(Statement.CurrentTransformer, observe),
        ),
      ).toBe(37);
      const details: Array<string> = [];
      for (const [query, params] of statements.filter(([q]) => /orchestration_events/.test(q))) {
        for (const { detail } of yield* sql.unsafe<{ detail: string }>(
          `EXPLAIN QUERY PLAN ${query}`,
          params,
        ))
          details.push(detail);
      }
      expect(details).toEqual([
        "SEARCH orchestration_events USING COVERING INDEX aiva_events_sequence_time_idx (sequence>?)",
      ]);
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );
});
