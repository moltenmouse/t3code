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

/**
 * The first event after `after` that occurred after `cutoff`, or `head + 1` when none did: events
 * aren't stored in time order, so this is the first by sequence, whatever comes later. It walks
 * aiva_events_sequence_time_idx (readIndexes.ts), not the events' ~3 KB rows (AIV-793).
 */
export const firstEventAfter = Effect.fn("aiva.firstEventAfter")(function* (
  sql: SqlClient.SqlClient,
  after: number,
  head: number,
  cutoff: DateTime.DateTime,
) {
  const [kept] = yield* sql<{ readonly first_kept: number }>`
    SELECT COALESCE(MIN(sequence), ${head + 1}) AS first_kept FROM orchestration_events
    WHERE sequence > ${after} AND occurred_at > ${DateTime.formatIso(cutoff)}
  `.pipe(NodeSqliteClient.readOnly);
  return kept?.first_kept ?? head + 1;
});
