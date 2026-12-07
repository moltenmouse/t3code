/**
 * P36 (Aiva): `GET /api/aiva/usage-records?threadId=…&afterRun=…&runs=…` pages a thread's runs (a run-less thread's
 * provider turns) with only what the sidecar's usage count reads, each read driven by the page's own ids on a
 * reader (AIV-666, AIV-793). Fields and failure flags are worked out in SQLite. Shape: AIVA_PATCHES P36.
 */
import { AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as Statement from "effect/sql/Statement";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import { requestUrl } from "../requestUrl.ts";

const DEFAULT_RUNS = 100;
const MAX_RUNS = 500;
// As the wire projection: a checkpoint lists this many files and totals the rest.
const MAX_CHECKPOINT_FILES = 200;
// As the wire projection: a command without an exit code fails by this much of its output.
export const MAX_FAILURE_OUTPUT = 32_768;

type Json = Record<string, unknown>;

interface ItemRow {
  readonly id: string;
  readonly type: string;
  readonly status: string;
  readonly runId: string | null;
  readonly providerTurnId: string | null;
  readonly messageId: string | null;
  readonly createdBy: string | null;
  readonly failed: number | null;
  readonly input: string | null;
  readonly changes: string | null;
}

const parse = (text: string): Json => JSON.parse(text) as Json;
// Each id once: the reads join on these lists, where a repeat would repeat rows.
const ids = (values: ReadonlyArray<unknown>) =>
  JSON.stringify([...new Set(values.filter((v): v is string => typeof v === "string"))]);

/** A turn item with only what a count needs. */
function slimItem(row: ItemRow): Json {
  const out: Json = { id: row.id, type: row.type, status: row.status, runId: row.runId };
  if (row.providerTurnId !== null) out.providerTurnId = row.providerTurnId;
  if (row.messageId !== null) out.messageId = row.messageId;
  if (row.createdBy !== null) out.createdBy = row.createdBy;
  if (row.failed === 1) out.outputIndicatesFailure = true;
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

/**
 * What a page carries besides its runs: the thread's provider threads and sessions (each page: the sidecar counts a
 * page by them) and, on the last page only, its sub-agents (the sidecar's clean-up keeps the last page's).
 */
const threadRecords = Effect.fn("aiva.usageRecords.threadRecords")(function* (
  sql: SqlClient.SqlClient,
  threadId: string,
  last: boolean,
) {
  const pick = (row: { readonly payload_json: string }) => {
    const p = parse(row.payload_json);
    return {
      id: p.id,
      driver: p.driver,
      providerInstanceId: p.providerInstanceId,
      nativeThreadRef: p.nativeThreadRef ?? null,
    };
  };
  // Owned through one of the thread's nodes: as upstream's projection reads them, from the few owned
  // provider threads to their nodes, never from every node of a long thread.
  const providerThreads = (yield* sql<{ readonly payload_json: string }>`
    SELECT payload_json FROM orchestration_v2_projection_provider_threads
    WHERE thread_id = ${threadId} OR owner_node_id IN (
      SELECT owner.node_id
      FROM orchestration_v2_projection_provider_threads AS owned
        INDEXED BY orchestration_v2_projection_provider_threads_owner_idx
      CROSS JOIN orchestration_v2_projection_nodes AS owner ON owner.node_id = owned.owner_node_id
      WHERE owned.owner_node_id IS NOT NULL AND owner.thread_id = ${threadId})`).map(pick);
  const providerSessions = (yield* sql<{ readonly payload_json: string }>`
    SELECT DISTINCT sessions.payload_json
    FROM orchestration_v2_projection_provider_sessions AS sessions
    INNER JOIN orchestration_v2_projection_provider_session_bindings AS bindings
      ON bindings.provider_session_id = sessions.provider_session_id
    WHERE bindings.thread_id = ${threadId}`).map(pick);
  if (!last) return { providerThreads, providerSessions };
  const subagents = yield* sql<{ readonly childThreadId: string }>`
    SELECT child_thread_id AS childThreadId FROM orchestration_v2_projection_subagents
    WHERE thread_id = ${threadId} AND child_thread_id IS NOT NULL`;

  return {
    providerThreads,
    providerSessions,
    subagents: subagents.map((s) => ({ childThreadId: s.childThreadId })),
  };
});

/**
 * `toolOutputIndicatesFailure` (shared/toolOutput.ts) over the first MAX_FAILURE_OUTPUT characters of a command's
 * output, in SQLite: the output is read there and only the flag comes back. Whitespace in the exit-code patterns
 * is matched as up to two spaces or a colon, which is how commands print it.
 */
export const outputFailedSql = (
  sql: SqlClient.SqlClient,
  output: Statement.Fragment | string,
) => sql`
  (SELECT COALESCE(
    o LIKE '%file not found%' OR o LIKE '%no files found%' OR o LIKE '%enoent%' OR o LIKE '%no such file%'
    OR o LIKE '%commandnotfoundexception%' OR o LIKE '%command not found%'
    OR o LIKE '%is not recognized as the name of a cmdlet%'
    OR o LIKE '%a parameter cannot be found that matches parameter name%'
    OR (o LIKE '%cannot find path%' AND o LIKE '%because it does not exist%')
    OR (o LIKE '%is not recognized%' AND o LIKE '%the term ''%')
    OR o GLOB '*exit code[: ][1-9]*' OR o GLOB '*exit code[: ] [1-9]*' OR o GLOB '*exit code [: ] [1-9]*'
    OR o GLOB '*exit code [:][1-9]*', 0)
  FROM (SELECT value AS o FROM json_each(json_array(replace(replace(replace(
    lower(substr(${output}, 1, ${MAX_FAILURE_OUTPUT})), char(9), ' '), char(10), ' '), char(13), ' ')))))`;

const readPage = Effect.fn("aiva.usageRecords.readPage")(function* (
  sql: SqlClient.SqlClient,
  threadId: string,
  after: number,
  limit: number,
) {
  const threadRows = yield* sql<{ readonly payload_json: string }>`
    SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = ${threadId}`;
  if (threadRows[0] === undefined) return yield* new NoSuchThread();

  // The fields of a turn item `i` a count reads, picked in SQLite: bodies never reach the heap.
  const itemColumns = sql`
    i.turn_item_id AS id, i.type, i.status, i.run_id AS runId, i.provider_turn_id AS providerTurnId,
    json_extract(i.payload_json, '$.messageId') AS messageId,
    json_extract(i.payload_json, '$.createdBy') AS createdBy,
    CASE
      WHEN i.type = 'command_execution' AND json_extract(i.payload_json, '$.exitCode') IS NOT NULL
        THEN json_extract(i.payload_json, '$.exitCode') <> 0
      WHEN json_extract(i.payload_json, '$.outputIndicatesFailure') = 1 THEN 1
      WHEN i.type = 'command_execution'
        THEN ${outputFailedSql(sql, sql.literal("json_extract(i.payload_json, '$.output')"))}
      ELSE 0 END AS failed,
    CASE WHEN i.type = 'command_execution'
      AND instr(json_extract(i.payload_json, '$.input'), 'worktree') > 0
      THEN json_extract(i.payload_json, '$.input') END AS input,
    CASE WHEN i.type = 'file_change' THEN (
      SELECT json_group_array(json_object('path', json_extract(c.value, '$.path'),
        'operation', json_extract(c.value, '$.operation')))
      FROM json_each(i.payload_json, '$.changes') AS c) END AS changes`;

  const hasRuns =
    (yield* sql`SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = ${threadId} LIMIT 1`)
      .length > 0;
  if (!hasRuns) {
    // A thread that never ran (a native sub-agent's): its provider turns are its turns, paged by row.
    const turnRows = yield* sql<{ readonly payload_json: string; readonly cursor: number }>`
      SELECT payload_json, rowid AS cursor FROM orchestration_v2_projection_provider_turns
      WHERE thread_id = ${threadId} AND rowid > ${after} ORDER BY rowid ASC LIMIT ${limit + 1}`;
    const pageTurns = turnRows.slice(0, limit);
    const providerTurns = pageTurns.map((r) => parse(r.payload_json));
    const turnItems = (yield* sql<ItemRow>`SELECT ${itemColumns}
      FROM json_each(${ids(providerTurns.map((t) => t.id))}) AS pturn
      CROSS JOIN orchestration_v2_projection_turn_items AS i ON i.provider_turn_id = pturn.value
      WHERE i.thread_id = ${threadId}
      ORDER BY i.ordinal ASC, i.turn_item_id ASC`).map(slimItem);
    const nextAfterRun = turnRows.length > limit ? (pageTurns.at(-1)?.cursor ?? null) : null;
    return {
      ...(yield* threadRecords(sql, threadId, nextAfterRun === null)),
      thread: parse(threadRows[0].payload_json),
      runs: [],
      attempts: [],
      providerTurns,
      checkpoints: [],
      turnItems,
      nextAfterRun,
    };
  }

  const runRows = yield* sql<{ readonly payload_json: string; readonly ordinal: number }>`
    SELECT payload_json, ordinal FROM orchestration_v2_projection_runs
    WHERE thread_id = ${threadId} AND ordinal > ${after}
    ORDER BY ordinal ASC LIMIT ${limit + 1}`;
  const pageRuns = runRows.slice(0, limit);
  const runs = pageRuns.map((r) => parse(r.payload_json));
  const runIds = ids(runs.map((r) => r.id));
  const attempts = (yield* sql<{ readonly payload_json: string }>`
    SELECT payload_json FROM orchestration_v2_projection_run_attempts
    WHERE thread_id = ${threadId} AND run_id IN (SELECT value FROM json_each(${runIds}))
    ORDER BY run_id, attempt_ordinal`).map((r) => parse(r.payload_json));
  // Driven by the page's ids, so each read costs the page's rows, not every row of the thread.
  const providerTurns = (yield* sql<{ readonly payload_json: string }>`
    SELECT turn.payload_json FROM json_each(${ids(attempts.map((a) => a.id))}) AS attempt
    CROSS JOIN orchestration_v2_projection_provider_turns AS turn ON turn.run_attempt_id = attempt.value
    WHERE turn.thread_id = ${threadId}
    ORDER BY turn.provider_thread_id ASC, turn.ordinal ASC`).map((r) => parse(r.payload_json));
  // By (thread, run) through aiva_checkpoints_thread_run_idx (readIndexes.ts).
  const checkpoints = (yield* sql<{ readonly payload_json: string }>`
    SELECT payload_json FROM orchestration_v2_projection_checkpoints
    WHERE thread_id = ${threadId} AND run_id IN (SELECT value FROM json_each(${runIds}))
    ORDER BY scope_id ASC, ordinal_within_scope ASC`).map((r) =>
    slimCheckpoint(parse(r.payload_json)),
  );
  const turnItems = (yield* sql<ItemRow>`SELECT ${itemColumns}
    FROM json_each(${runIds}) AS run
    CROSS JOIN orchestration_v2_projection_turn_items AS i
      ON i.thread_id = ${threadId} AND i.run_id = run.value
    ORDER BY i.ordinal ASC, i.turn_item_id ASC`).map(slimItem);
  // A run's own message filed under another run (or none), as the full projection would show it.
  const shown = new Set(turnItems.map((i) => i.messageId).filter((m) => m !== undefined));
  const missing = runs
    .map((r) => r.userMessageId)
    .filter((m) => typeof m === "string" && !shown.has(m));
  if (missing.length > 0) {
    // The type and json_valid terms are message_ordinal_idx's own, so the read goes by message id.
    const extra = yield* sql<ItemRow>`SELECT ${itemColumns}
      FROM json_each(${ids(missing)}) AS message
      CROSS JOIN orchestration_v2_projection_turn_items AS i
        ON i.thread_id = ${threadId} AND json_extract(i.payload_json, '$.messageId') = message.value
        AND i.type IN ('user_message', 'assistant_message') AND json_valid(i.payload_json)
      WHERE i.type = 'user_message'
      ORDER BY i.ordinal ASC, i.turn_item_id ASC`;
    turnItems.push(...extra.map(slimItem));
  }
  const nextAfterRun = runRows.length > limit ? (pageRuns.at(-1)?.ordinal ?? null) : null;
  return {
    ...(yield* threadRecords(sql, threadId, nextAfterRun === null)),
    thread: parse(threadRows[0].payload_json),
    runs,
    attempts,
    providerTurns,
    checkpoints,
    turnItems,
    nextAfterRun,
  };
});

/** One page of a thread's usage records (see the module comment): one read transaction on a reader, not the writer. */
export const usageRecordsPage = Effect.fn("aiva.usageRecordsPage")(function* (
  threadId: string,
  after: number,
  limit: number,
) {
  const sql = yield* SqlClient.SqlClient;
  return yield* sql
    .withTransaction(readPage(sql, threadId, after, limit))
    .pipe(NodeSqliteClient.readOnly);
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
