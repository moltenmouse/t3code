// P34 (Aiva): every turn-item and node update stores its whole record as an event, so a busy
// machine's event log is a few times the transcript it describes. Reconnect replay stops at 128
// events and command retries come within minutes, so with `aiva.json` the log keeps two hours, not a
// day, and is pruned every half hour. Older cursors resync from a snapshot, as upstream's do.
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";

import { loadAivaSettings } from "./settings.ts";

/** How long events stay before pruning, and how often it runs; null without `aiva.json`. */
export function aivaEventRetention() {
  return loadAivaSettings() === null
    ? null
    : { retained: Duration.hours(2), interval: Duration.minutes(30) };
}

/** Events are stored in time order to within a second or two (concurrent writers); this covers it. */
const OUT_OF_ORDER_MS = 60_000;

/**
 * The first event after `after` that occurred after `cutoff`, or `head + 1` when none did. `occurred_at`
 * has no index, so instead of reading every event since the last pass (AIV-793), halve the sequence range to an
 * event a minute older than the cutoff, then read on from there.
 */
export const firstEventAfter = Effect.fn("aiva.firstEventAfter")(function* (
  sql: SqlClient.SqlClient,
  after: number,
  head: number,
  cutoff: DateTime.DateTime,
) {
  const late = DateTime.formatIso(cutoff);
  const early = DateTime.formatIso(DateTime.subtract(cutoff, { milliseconds: OUT_OF_ORDER_MS }));
  const search = Effect.gen(function* () {
    // Every event in (after, lo] occurred by `early`.
    let lo = after;
    let hi = head + 1;
    while (hi - lo > 1) {
      const mid = Math.floor((lo + hi) / 2);
      const [event] = yield* sql<{ readonly sequence: number; readonly occurred_at: string }>`
        SELECT sequence, occurred_at FROM orchestration_events
        WHERE sequence >= ${mid} ORDER BY sequence ASC LIMIT 1`;
      if (event !== undefined && event.sequence < hi && event.occurred_at <= early) {
        lo = event.sequence;
      } else {
        hi = mid;
      }
    }
    const [kept] = yield* sql<{ readonly first_kept: number }>`
      SELECT COALESCE(MIN(sequence), ${head + 1}) AS first_kept FROM orchestration_events
      WHERE sequence > ${lo} AND occurred_at > ${late}`;
    return kept?.first_kept ?? head + 1;
  });
  return yield* sql.withTransaction(search).pipe(NodeSqliteClient.readOnly);
});
