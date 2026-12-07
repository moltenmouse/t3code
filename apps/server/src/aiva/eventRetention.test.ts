import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { firstEventAfter } from "./eventRetention.ts";

const at = (ms: number) => DateTime.makeUnsafe(Date.UTC(2026, 11, 7) + ms);

describe("event retention (P34)", () => {
  it.effect("finds the first event after the cutoff by sequence, as a scan would (AIV-793)", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      // 400 events a second apart, every 7th written up to 1.5 s late, and gaps where some were pruned.
      for (let n = 1; n <= 400; n++) {
        if (n % 13 === 0) continue;
        const ms = n * 1000 - (n % 7 === 0 ? 1500 : 0);
        yield* sql`INSERT INTO orchestration_events (sequence, event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at, actor_kind, payload_json, metadata_json)
          VALUES (${n}, ${`e${n}`}, 'thread', 't', ${n}, 'node.updated', ${DateTime.formatIso(at(ms))}, 'server', '{}', '{}')`;
      }
      let reads = 0;
      const count: Statement.Transformer = (statement) => {
        reads += 1;
        return Effect.succeed(statement);
      };
      for (const after of [0, 37, 200, 399]) {
        for (const cutoffMs of [
          -1, 0, 500, 1000, 6500, 50_000, 199_250, 300_000, 399_999, 500_000,
        ]) {
          const cutoff = at(cutoffMs);
          const [scan] = yield* sql<{ readonly first_kept: number }>`
            SELECT COALESCE(MIN(sequence), 401) AS first_kept FROM orchestration_events
            WHERE sequence > ${after} AND occurred_at > ${DateTime.formatIso(cutoff)}`;
          reads = 0;
          const found = yield* firstEventAfter(sql, after, 400, cutoff).pipe(
            Effect.provideService(Statement.CurrentTransformer, count),
          );
          expect([after, cutoffMs, found]).toEqual([after, cutoffMs, scan?.first_kept]);
          // Halving 400 sequences, then one bounded read (BEGIN/COMMIT aside).
          expect(reads).toBeLessThanOrEqual(Math.ceil(Math.log2(400)) + 4);
        }
      }
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );
});
