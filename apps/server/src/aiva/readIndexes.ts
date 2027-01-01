// P34 (Aiva): indexes that keep a busy thread's reads independent of its history. The bounded window
// and the timeline find a thread's active attempts, provider turns and checkpoints by status, which
// without these walked every such row of the thread (thousands on a lead session). Created here, not
// by a numbered migration, so upstream migrations can't collide with them. AIV-793 adds two more.
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/**
 * Safe to run on every start; a failure leaves reads correct, only slower. So no read may name one of these with
 * INDEXED BY: SQLite refuses a statement whose index is missing.
 */
export const ensureReadIndexes = Effect.fn("aiva.ensureReadIndexes")(
  function* (sql: SqlClient.SqlClient) {
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_run_attempts_thread_status_idx
    ON orchestration_v2_projection_run_attempts(thread_id, status)`;
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_provider_turns_thread_status_idx
    ON orchestration_v2_projection_provider_turns(thread_id, status)`;
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_checkpoints_thread_status_idx
    ON orchestration_v2_projection_checkpoints(thread_id, status)`;
    // AIV-793: P36's usage pages read a page's checkpoints by run; P12's purge finds who else
    // names a native session by its id (json_valid first, so a bad payload can't fail a write);
    // P34's retention reads event times in sequence order from the index, not from ~3 KB rows.
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_checkpoints_thread_run_idx
    ON orchestration_v2_projection_checkpoints(thread_id, run_id)`;
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_run_attempts_native_idx
    ON orchestration_v2_projection_run_attempts(json_extract(payload_json, '$.nativeThreadId'))
    WHERE json_valid(payload_json)`;
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_provider_threads_native_idx
    ON orchestration_v2_projection_provider_threads(
      json_extract(payload_json, '$.nativeThreadRef.nativeId'))
    WHERE json_valid(payload_json)`;
    // P51: a report's settling reads the tasks of one run, without walking every task the thread ever had.
    // P61: partial, so SQLite can use it only for a read that names the run. Over every task it also won
    // reads by (thread, provider thread), which then went through all the thread's tasks.
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_subagents_run_idx
    ON orchestration_v2_projection_subagents(thread_id, run_id) WHERE run_id IS NOT NULL`;
    // A machine that goes back to an older release gets this one again; the next start here drops it.
    yield* sql`DROP INDEX IF EXISTS aiva_subagents_thread_run_idx`;
    // P61: what T3 may have left open is looked up twice for each message, and asks for the provider threads of
    // the tasks a provider started itself: few, but it read every task's row to find them.
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_subagents_native_thread_idx
    ON orchestration_v2_projection_subagents(thread_id, provider_thread_id)
    WHERE origin = 'provider_native' AND provider_thread_id IS NOT NULL`;
    // P75: Stop, interrupt, settle and others read the provider threads of a session's tasks, and read every task's row
    // to find them.
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_subagents_provider_idx
    ON orchestration_v2_projection_subagents(thread_id, provider_thread_id)
    WHERE provider_thread_id IS NOT NULL`;
    // P77: a Stop looks at each sub-session once, and read every task's row to find them.
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_subagents_child_idx
    ON orchestration_v2_projection_subagents(thread_id, child_thread_id) WHERE origin = 'app_owned'`;
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_subagents_unfinished_idx
    ON orchestration_v2_projection_subagents(child_thread_id)
    WHERE json_valid(payload_json) AND json_extract(payload_json, '$.result') IS NULL`;
    // P76: what opening a session looks up. Upstream's are by node alone; with the thread in front, a start that
    // couldn't make them leaves SQLite this thread's rows to read, not every thread's.
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_provider_turns_thread_node_idx
    ON orchestration_v2_projection_provider_turns(thread_id, node_id)`;
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_checkpoints_thread_node_idx
    ON orchestration_v2_projection_checkpoints(thread_id, node_id)`;
    // As upstream's migration 169 has it, which then finds it there.
    yield* sql`CREATE INDEX IF NOT EXISTS orchestration_v2_projection_checkpoints_latest_ready_idx
    ON orchestration_v2_projection_checkpoints(thread_id, app_run_ordinal)
    WHERE status = 'ready' AND app_run_ordinal IS NOT NULL`;
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_events_sequence_time_idx
    ON orchestration_events(sequence, occurred_at)`;
  },
  Effect.catch((cause) => Effect.logWarning("Aiva read indexes not created", { cause })),
);
