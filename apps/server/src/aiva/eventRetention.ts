// P34 (Aiva): every turn-item and node update stores its whole record as an event, so a busy
// machine's event log is a few times the transcript it describes. Reconnect replay stops at 128
// events and command retries come within minutes, so with `aiva.json` the log keeps two hours, not a
// day, and is pruned every half hour. Older cursors resync from a snapshot, as upstream's do.
import * as Duration from "effect/Duration";

import { loadAivaSettings } from "./settings.ts";

/** How long events stay before pruning, and how often it runs; null without `aiva.json`. */
export function aivaEventRetention() {
  return loadAivaSettings() === null
    ? null
    : { retained: Duration.hours(2), interval: Duration.minutes(30) };
}
