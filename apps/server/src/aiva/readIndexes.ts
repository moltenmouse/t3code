// P34 (Aiva): indexes that keep a busy thread's reads independent of its history. The bounded window
// and the timeline find a thread's active attempts, provider turns and checkpoints by status, which
// without these walked every such row of the thread (thousands on a lead session). Created here, not
// by a numbered migration, so upstream migrations can't collide with them.
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/** Safe to run on every start; a failure leaves reads correct, only slower. */
export const ensureReadIndexes = Effect.fn("aiva.ensureReadIndexes")(
  function* (sql: SqlClient.SqlClient) {
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_run_attempts_thread_status_idx
    ON orchestration_v2_projection_run_attempts(thread_id, status)`;
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_provider_turns_thread_status_idx
    ON orchestration_v2_projection_provider_turns(thread_id, status)`;
    yield* sql`CREATE INDEX IF NOT EXISTS aiva_checkpoints_thread_status_idx
    ON orchestration_v2_projection_checkpoints(thread_id, status)`;
  },
  Effect.catch((cause) => Effect.logWarning("Aiva read indexes not created", { cause })),
);
