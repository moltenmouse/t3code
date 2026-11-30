/**
 * P36 (Aiva): `GET /api/aiva/usage-records?threadId=…&afterRun=…&runs=…` pages a thread's runs with only what the
 * sidecar's usage count reads, so no count loads a whole thread (AIV-666). Turn item fields are picked in SQLite, so
 * bodies never reach the heap. AIVA_PATCHES.md (P36) has the answer's shape.
 */
import { AuthOrchestrationReadScope } from "@t3tools/contracts";
import { toolOutputIndicatesFailure } from "@t3tools/shared/toolOutput";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import { requestUrl } from "../requestUrl.ts";

const DEFAULT_RUNS = 100;
const MAX_RUNS = 500;
// As the wire projection: a checkpoint lists this many files and totals the rest.
const MAX_CHECKPOINT_FILES = 200;
// As the wire projection: a command without an exit code fails by this much of its output.
const MAX_FAILURE_OUTPUT = 32_768;

type Json = Record<string, unknown>;

interface ItemRow {
  readonly id: string;
  readonly type: string;
  readonly status: string;
  readonly runId: string | null;
  readonly providerTurnId: string | null;
  readonly messageId: string | null;
  readonly createdBy: string | null;
  readonly exitCode: number | null;
  readonly failed: number | null;
  readonly output: string | null;
  readonly input: string | null;
  readonly changes: string | null;
}

const parse = (text: string): Json => JSON.parse(text) as Json;
const ids = (values: ReadonlyArray<unknown>) =>
  JSON.stringify(values.filter((v): v is string => typeof v === "string"));

/** A turn item with only what a count needs. */
function slimItem(row: ItemRow): Json {
  const out: Json = { id: row.id, type: row.type, status: row.status, runId: row.runId };
  if (row.providerTurnId !== null) out.providerTurnId = row.providerTurnId;
  if (row.messageId !== null) out.messageId = row.messageId;
  if (row.createdBy !== null) out.createdBy = row.createdBy;
  const failed =
    row.type === "command_execution" && row.exitCode !== null
      ? row.exitCode !== 0
      : row.failed === 1 ||
        (row.type === "command_execution" &&
          row.output !== null &&
          toolOutputIndicatesFailure(row.output.slice(0, MAX_FAILURE_OUTPUT)));
  if (failed) out.outputIndicatesFailure = true;
  if (row.input !== null) out.input = row.input;
  if (row.changes !== null) {
    out.changes = JSON.parse(row.changes);
  }
  return out;
}

/** A checkpoint as the wire projection sends it, files capped and totalled. */
function slimCheckpoint(checkpoint: Json): Json {
  const files = (checkpoint.files ?? []) as ReadonlyArray<Json>;
  if (files.length <= MAX_CHECKPOINT_FILES || checkpoint.filesTotal !== undefined) {
    return checkpoint;
  }
  let additions = 0;
  let deletions = 0;
  for (const f of files) {
    additions += Number(f.additions ?? 0);
    deletions += Number(f.deletions ?? 0);
  }
  return {
    ...checkpoint,
    files: files.slice(0, MAX_CHECKPOINT_FILES),
    filesTotal: { count: files.length, additions, deletions },
  };
}

class NoSuchThread extends Schema.TaggedError<NoSuchThread>()("AivaUsageRecordsNoSuchThread", {}) {}

/** One page of a thread's usage records (see the module comment). */
export const usageRecordsPage = Effect.fn("aiva.usageRecordsPage")(function* (
  threadId: string,
  afterRun: number,
  runLimit: number,
) {
  const sql = yield* SqlClient.SqlClient;
  const threadRows = yield* sql<{ readonly payload_json: string }>`
    SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = ${threadId}`;
  if (threadRows[0] === undefined) return yield* new NoSuchThread();
  const runRows = yield* sql<{ readonly payload_json: string; readonly ordinal: number }>`
    SELECT payload_json, ordinal FROM orchestration_v2_projection_runs
    WHERE thread_id = ${threadId} AND ordinal > ${afterRun}
    ORDER BY ordinal ASC LIMIT ${runLimit + 1}`;
  const more = runRows.length > runLimit;
  const pageRuns = runRows.slice(0, runLimit);
  const runs = pageRuns.map((r) => parse(r.payload_json));
  const runIds = ids(runs.map((r) => r.id));
  // A thread that never ran is read whole: its provider turns are its turns.
  const runless = afterRun === 0 && runs.length === 0;

  const attempts = (yield* sql<{ readonly payload_json: string }>`
    SELECT payload_json FROM orchestration_v2_projection_run_attempts
    WHERE thread_id = ${threadId} AND run_id IN (SELECT value FROM json_each(${runIds}))
    ORDER BY run_id, attempt_ordinal`).map((r) => parse(r.payload_json));
  const providerTurns = (yield* runless
    ? sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM orchestration_v2_projection_provider_turns
        WHERE thread_id = ${threadId} ORDER BY provider_thread_id ASC, ordinal ASC`
    : sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM orchestration_v2_projection_provider_turns
        WHERE thread_id = ${threadId}
          AND run_attempt_id IN (SELECT value FROM json_each(${ids(attempts.map((a) => a.id))}))
        ORDER BY provider_thread_id ASC, ordinal ASC`).map((r) => parse(r.payload_json));
  const checkpoints = (yield* sql<{ readonly payload_json: string }>`
    SELECT payload_json FROM orchestration_v2_projection_checkpoints
    WHERE thread_id = ${threadId} AND run_id IN (SELECT value FROM json_each(${runIds}))
    ORDER BY scope_id ASC, ordinal_within_scope ASC`).map((r) =>
    slimCheckpoint(parse(r.payload_json)),
  );

  // The fields of a turn item a count reads, picked in SQLite: bodies never reach the heap.
  const itemColumns = sql`
    turn_item_id AS id, type, status, run_id AS runId, provider_turn_id AS providerTurnId,
    json_extract(payload_json, '$.messageId') AS messageId,
    json_extract(payload_json, '$.createdBy') AS createdBy,
    CASE WHEN type = 'command_execution' THEN json_extract(payload_json, '$.exitCode') END AS exitCode,
    json_extract(payload_json, '$.outputIndicatesFailure') AS failed,
    CASE WHEN type = 'command_execution' AND json_type(payload_json, '$.exitCode') IS NULL
      THEN substr(json_extract(payload_json, '$.output'), 1, ${MAX_FAILURE_OUTPUT}) END AS output,
    CASE WHEN type = 'command_execution'
      AND instr(json_extract(payload_json, '$.input'), 'worktree') > 0
      THEN json_extract(payload_json, '$.input') END AS input,
    CASE WHEN type = 'file_change' THEN (
      SELECT json_group_array(json_object('path', json_extract(c.value, '$.path'),
        'operation', json_extract(c.value, '$.operation')))
      FROM json_each(payload_json, '$.changes') AS c) END AS changes`;
  const itemRows = yield* runless
    ? sql<ItemRow>`SELECT ${itemColumns} FROM orchestration_v2_projection_turn_items
        WHERE thread_id = ${threadId} ORDER BY ordinal ASC, turn_item_id ASC`
    : sql<ItemRow>`SELECT ${itemColumns} FROM orchestration_v2_projection_turn_items
        WHERE run_id IN (SELECT value FROM json_each(${runIds})) AND thread_id = ${threadId}
        ORDER BY ordinal ASC, turn_item_id ASC`;
  const turnItems = itemRows.map(slimItem);
  // A run's own message filed under another run (or none), as the full projection would show it.
  const shown = new Set(turnItems.map((i) => i.messageId).filter((m) => m !== undefined));
  const missing = runs
    .map((r) => r.userMessageId)
    .filter((m) => typeof m === "string" && !shown.has(m));
  if (missing.length > 0) {
    const extra =
      yield* sql<ItemRow>`SELECT ${itemColumns} FROM orchestration_v2_projection_turn_items
      WHERE thread_id = ${threadId} AND type = 'user_message'
        AND json_extract(payload_json, '$.messageId') IN (SELECT value FROM json_each(${ids(missing)}))
      ORDER BY ordinal ASC, turn_item_id ASC`;
    turnItems.push(...extra.map(slimItem));
  }

  const pick = (row: { readonly payload_json: string }) => {
    const p = parse(row.payload_json);
    return {
      id: p.id,
      driver: p.driver,
      providerInstanceId: p.providerInstanceId,
      nativeThreadRef: p.nativeThreadRef ?? null,
    };
  };
  const providerThreads = (yield* sql<{ readonly payload_json: string }>`
    SELECT payload_json FROM orchestration_v2_projection_provider_threads
    WHERE thread_id = ${threadId} OR owner_node_id IN (
      SELECT node_id FROM orchestration_v2_projection_nodes WHERE thread_id = ${threadId})`).map(
    pick,
  );
  const providerSessions = (yield* sql<{ readonly payload_json: string }>`
    SELECT DISTINCT sessions.payload_json
    FROM orchestration_v2_projection_provider_sessions AS sessions
    INNER JOIN orchestration_v2_projection_provider_session_bindings AS bindings
      ON bindings.provider_session_id = sessions.provider_session_id
    WHERE bindings.thread_id = ${threadId}`).map(pick);
  const subagents = yield* sql<{ readonly childThreadId: string }>`
    SELECT child_thread_id AS childThreadId FROM orchestration_v2_projection_subagents
    WHERE thread_id = ${threadId} AND child_thread_id IS NOT NULL`;

  return {
    thread: parse(threadRows[0].payload_json),
    runs,
    attempts,
    providerTurns,
    providerThreads,
    providerSessions,
    checkpoints,
    subagents: subagents.map((s) => ({ childThreadId: s.childThreadId })),
    turnItems,
    nextAfterRun: more ? (pageRuns.at(-1)?.ordinal ?? null) : null,
  };
});

const json = (body: unknown, status = 200) =>
  HttpServerResponse.text(JSON.stringify(body), {
    status,
    contentType: "application/json",
    headers: { "cache-control": "no-store" },
  });

const whole = (value: string | null, fallback: number, max: number) => {
  const n = value === null ? fallback : Number(value);
  return Number.isInteger(n) && n >= 0 ? Math.min(n, max) : null;
};

const handler = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const session = yield* auth.authenticateHttpRequest(request).pipe(Effect.option);
  if (Option.isNone(session))
    return json({ error: "unauthorized", message: "Sign in to t3." }, 401);
  if (!session.value.scopes.includes(AuthOrchestrationReadScope)) {
    return json({ error: "forbidden", message: "This needs read access." }, 403);
  }
  const url = requestUrl(request);
  const query = Option.isSome(url) ? url.value.searchParams : new URLSearchParams();
  const threadId = query.get("threadId");
  const afterRun = whole(query.get("afterRun"), 0, Number.MAX_SAFE_INTEGER);
  const runs = whole(query.get("runs"), DEFAULT_RUNS, MAX_RUNS);
  if (!threadId || afterRun === null || runs === null || runs === 0) {
    return json(
      { error: "invalid", message: "threadId, afterRun ≥ 0 and runs ≥ 1 are needed." },
      400,
    );
  }
  return yield* usageRecordsPage(threadId, afterRun, runs).pipe(
    Effect.map((page) => json(page)),
    Effect.catchTags({
      AivaUsageRecordsNoSuchThread: () =>
        Effect.succeed(json({ error: "not_found", reason: "thread_not_found" }, 404)),
    }),
    Effect.catch((error) =>
      Effect.logWarning("aiva: usage records failed", { threadId, error }).pipe(
        Effect.as(json({ error: "internal", message: "The usage records couldn't be read." }, 500)),
      ),
    ),
  );
});

export const layer = HttpRouter.add("GET", "/api/aiva/usage-records", handler);
