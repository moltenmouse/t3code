import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { toolOutputIndicatesFailure } from "@t3tools/shared/toolOutput";

import { ensureReadIndexes } from "./readIndexes.ts";
import { MAX_FAILURE_OUTPUT, outputFailedSql, usageRecordsPage } from "./usageRecords.ts";

const now = "2026-11-30T09:00:00.000Z";
const BODY = "x".repeat(100_000);

/** A thread `t` with `count` finished runs, each with an attempt, a provider turn, a checkpoint and items. */
const seed = (count: number) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`INSERT INTO orchestration_v2_projection_threads (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
      VALUES ('t', 'p', 't', 'codex', 'full-access', 'default', ${now}, ${now}, ${JSON.stringify({ id: "t", projectId: "p", createdAt: now })})`;
    yield* sql`INSERT INTO orchestration_v2_projection_threads (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
      VALUES ('other', 'p', 'o', 'codex', 'full-access', 'default', ${now}, ${now}, ${JSON.stringify({ id: "other" })})`;
    for (let n = 1; n <= count; n++) {
      const run = `run:${n}`;
      yield* sql`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status, requested_at, completed_at, payload_json)
        VALUES (${run}, 't', ${n}, 'codex', 'completed', ${now}, ${now}, ${JSON.stringify({ id: run, ordinal: n, status: "completed", userMessageId: `m:${n}`, activeAttemptId: `a:${n}` })})`;
      yield* sql`INSERT INTO orchestration_v2_projection_run_attempts (attempt_id, thread_id, run_id, attempt_ordinal, root_node_id, provider, provider_thread_id, status, payload_json)
        VALUES (${`a:${n}`}, 't', ${run}, 1, 'n', 'codex', 'pt', 'completed', ${JSON.stringify({ id: `a:${n}`, runId: run })})`;
      yield* sql`INSERT INTO orchestration_v2_projection_provider_turns (provider_turn_id, thread_id, provider_thread_id, node_id, run_attempt_id, ordinal, status, payload_json)
        VALUES (${`pturn:${n}`}, 't', 'pt', 'n', ${`a:${n}`}, ${n}, 'completed', ${JSON.stringify({ id: `pturn:${n}`, runAttemptId: `a:${n}`, turnTokenUsage: { inputTokens: n } })})`;
      yield* sql`INSERT INTO orchestration_v2_projection_checkpoints (checkpoint_id, thread_id, scope_id, run_id, node_id, ordinal_within_scope, status, captured_at, payload_json)
        VALUES (${`cp:${n}`}, 't', 's', ${run}, 'n', ${n}, 'ready', ${now}, ${JSON.stringify({ id: `cp:${n}`, runId: run, files: Array.from({ length: 250 }, (_, i) => ({ path: `f${i}`, additions: 1, deletions: 2 })) })})`;
      // Run 2's message is filed under run 1 (sent while it ran).
      const items = [
        {
          id: `user:${n}`,
          type: "user_message",
          run: n === 2 ? "run:1" : run,
          payload: { messageId: `m:${n}`, createdBy: "user", text: BODY },
        },
        {
          id: `cmd:${n}`,
          type: "command_execution",
          run,
          payload: { input: "ls", output: BODY, exitCode: 1 },
        },
        {
          id: `cmd-nocode:${n}`,
          type: "command_execution",
          run,
          payload: { input: "cat x", output: "cat: x: No such file or directory\nexit code 1" },
        },
        {
          id: `wt:${n}`,
          type: "command_execution",
          run,
          payload: { input: "git worktree add /w/x", output: BODY, exitCode: 0 },
        },
        {
          id: `fc:${n}`,
          type: "file_change",
          run,
          payload: {
            diffStr: BODY,
            changes: [{ operation: "add", path: "/w/new.rs", fileType: "text" }],
          },
        },
        { id: `msg:${n}`, type: "assistant_message", run, payload: { text: BODY } },
      ];
      let ordinal = n * 100;
      for (const item of items) {
        yield* sql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, run_id, provider_turn_id, ordinal, type, status, updated_at, payload_json)
          VALUES (${item.id}, 't', ${item.run}, ${`pturn:${n}`}, ${ordinal++}, ${item.type}, 'completed', ${now}, ${JSON.stringify({ id: item.id, type: item.type, ...item.payload })})`;
      }
    }
    // Another thread's rows never show.
    yield* sql`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
      VALUES ('run:other', 'other', 1, 'codex', 'completed', ${now}, '{"id":"run:other"}')`;
  });

describe("usage records (P36)", () => {
  it.effect("page a thread's runs with what a count reads and none of the bodies", () =>
    Effect.gen(function* () {
      yield* seed(5);
      const first = yield* usageRecordsPage("t", 0, 2);
      expect(first.runs.map((r) => r.id)).toEqual(["run:1", "run:2"]);
      expect(first.nextAfterRun).toBe(2);
      expect(first.attempts.map((a) => a.id)).toEqual(["a:1", "a:2"]);
      expect(first.providerTurns.map((t) => t.id)).toEqual(["pturn:1", "pturn:2"]);
      expect(first.thread.id).toBe("t");
      // Checkpoints as the wire projection caps them.
      expect(first.checkpoints[0]?.filesTotal).toEqual({
        count: 250,
        additions: 250,
        deletions: 500,
      });
      expect(first.checkpoints[0]?.files).toHaveLength(200);
      expect(JSON.stringify(first)).not.toContain("xxxxxxxxxx");
      const item = (id: string) => first.turnItems.find((i) => i.id === id);
      expect(item("user:1")).toEqual({
        id: "user:1",
        type: "user_message",
        status: "completed",
        runId: "run:1",
        providerTurnId: "pturn:1",
        messageId: "m:1",
        createdBy: "user",
      });
      expect(item("cmd:1")?.outputIndicatesFailure).toBe(true);
      expect(item("cmd:1")?.input).toBeUndefined();
      expect(item("cmd-nocode:1")?.outputIndicatesFailure).toBe(true);
      expect(item("wt:1")).toMatchObject({ input: "git worktree add /w/x" });
      expect(item("wt:1")?.outputIndicatesFailure).toBeUndefined();
      expect(item("fc:1")?.changes).toEqual([{ path: "/w/new.rs", operation: "add" }]);

      const second = yield* usageRecordsPage("t", 2, 2);
      expect(second.runs.map((r) => r.id)).toEqual(["run:3", "run:4"]);
      const last = yield* usageRecordsPage("t", 4, 2);
      expect(last.runs.map((r) => r.id)).toEqual(["run:5"]);
      expect(last.nextAfterRun).toBeNull();
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("send provider threads on every page and sub-agents on the last (AIV-793)", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* seed(3);
      // One provider thread the thread names, one owned through one of its nodes, one of another thread's.
      yield* sql`INSERT INTO orchestration_v2_projection_nodes (node_id, thread_id, root_node_id, kind, status, payload_json)
        VALUES ('node:t', 't', 'node:t', 'tool_call', 'completed', '{}'), ('node:o', 'other', 'node:o', 'tool_call', 'completed', '{}')`;
      yield* sql`INSERT INTO orchestration_v2_projection_provider_threads (provider_thread_id, thread_id, owner_node_id, provider, status, updated_at, payload_json)
        VALUES ('pt', 't', NULL, 'codex', 'idle', ${now}, '{"id":"pt","driver":"codex","providerInstanceId":"codex"}'),
               ('pt:owned', NULL, 'node:t', 'claudeAgent', 'idle', ${now}, '{"id":"pt:owned","driver":"claudeAgent","providerInstanceId":"claude-x"}'),
               ('pt:other', NULL, 'node:o', 'codex', 'idle', ${now}, '{"id":"pt:other"}')`;
      yield* sql`INSERT INTO orchestration_v2_projection_subagents (subagent_id, thread_id, parent_node_id, provider, child_thread_id, origin, status, updated_at, payload_json)
        VALUES ('sa', 't', 'node:t', 'codex', 'child', 'app_owned', 'completed', ${now}, '{}')`;
      const first = yield* usageRecordsPage("t", 0, 2);
      const last = yield* usageRecordsPage("t", 2, 2);
      for (const page of [first, last]) {
        expect(page.providerThreads.map((p) => p.id).toSorted()).toEqual(["pt", "pt:owned"]);
      }
      expect(first).not.toHaveProperty("subagents");
      expect(last.nextAfterRun).toBeNull();
      expect(last.subagents).toEqual([{ childThreadId: "child" }]);
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("read each page by its own runs, never every row of the thread (AIV-793)", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* seed(4);
      yield* ensureReadIndexes(sql);
      const statements: Array<ReturnType<Statement.Statement<unknown>["compile"]>> = [];
      const observe: Statement.Transformer = (statement) => {
        statements.push(statement.compile());
        return Effect.succeed(statement);
      };
      const read = (after: number) =>
        usageRecordsPage("t", after, 2).pipe(
          Effect.provideService(Statement.CurrentTransformer, observe),
        );
      yield* read(0);
      yield* read(2);
      const walks: Array<string> = [];
      for (const [query, params] of statements) {
        if (!/^\s*SELECT/i.test(query)) continue;
        for (const { detail } of yield* sql.unsafe<{ detail: string }>(
          `EXPLAIN QUERY PLAN ${query}`,
          params,
        )) {
          // A read bounded by nothing but the thread, or a table scan, walks its history. Only the
          // provider threads (one row per native session) are scanned, each probing its owner node.
          if (
            /(turn_items|provider_turns|checkpoints|nodes|run_attempts).* \(thread_id=\?\)$/.test(
              detail,
            ) ||
            /^SCAN (?!pt$)\S+$/.test(detail)
          ) {
            walks.push(`${detail}\n  in: ${query.replace(/\s+/g, " ").trim()}`);
          }
        }
      }
      expect(walks).toEqual([]);
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect("bring a run's own message from another run's rows", () =>
    Effect.gen(function* () {
      yield* seed(3);
      const page = yield* usageRecordsPage("t", 1, 1);
      expect(page.runs.map((r) => r.id)).toEqual(["run:2"]);
      expect(page.turnItems.find((i) => i.messageId === "m:2")).toMatchObject({
        id: "user:2",
        runId: "run:1",
      });
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect(
    "page a thread without runs by its provider turns, and refuse one t3 doesn't have",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`INSERT INTO orchestration_v2_projection_threads (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
        VALUES ('sub', 'p', 's', 'claudeAgent', 'full-access', 'default', ${now}, ${now}, '{"id":"sub"}')`;
        for (const n of [1, 2, 3]) {
          yield* sql`INSERT INTO orchestration_v2_projection_provider_turns (provider_turn_id, thread_id, provider_thread_id, node_id, ordinal, status, payload_json)
          VALUES (${`pt:${n}`}, 'sub', 'pth', 'n', ${n}, 'completed', ${JSON.stringify({ id: `pt:${n}` })})`;
          yield* sql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, provider_turn_id, ordinal, type, status, updated_at, payload_json)
          VALUES (${`i:${n}`}, 'sub', ${`pt:${n}`}, ${n}, 'dynamic_tool', 'failed', ${now}, ${JSON.stringify({ outputIndicatesFailure: true, output: BODY })})`;
        }
        const first = yield* usageRecordsPage("sub", 0, 2);
        expect(first.runs).toEqual([]);
        expect(first.providerTurns.map((t) => t.id)).toEqual(["pt:1", "pt:2"]);
        expect(first.turnItems[0]).toEqual({
          id: "i:1",
          type: "dynamic_tool",
          status: "failed",
          runId: null,
          providerTurnId: "pt:1",
          outputIndicatesFailure: true,
        });
        expect(first.turnItems.map((i) => i.id)).toEqual(["i:1", "i:2"]);
        expect(first.nextAfterRun).not.toBeNull();
        const last = yield* usageRecordsPage("sub", first.nextAfterRun ?? 0, 2);
        expect(last.providerTurns.map((t) => t.id)).toEqual(["pt:3"]);
        expect(last.turnItems.map((i) => i.id)).toEqual(["i:3"]);
        expect(last.nextAfterRun).toBeNull();
        const missing = yield* usageRecordsPage("nope", 0, 100).pipe(Effect.flip);
        expect(missing._tag).toBe("AivaUsageRecordsNoSuchThread");
      }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );

  it.effect(
    "work out a command's failure from its output in SQLite as the wire projection does",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const filler = "ok\n".repeat(5_000);
        const outputs = [
          "",
          "all good",
          "cat: x: No such file or directory",
          "bash: foo: command not found",
          "Error: ENOENT: no such file",
          "Process exited with exit code 2",
          "exit code: 1",
          "Exit Code:3",
          "exit code 0",
          "exit code  7",
          "exit code\t1",
          "Get-Item : Cannot find path 'C:\\x' because it does not exist.",
          "The term 'foo' is not recognized as the name of a cmdlet",
          "not found",
          "exited",
          `${filler}command not found`,
          `${"y".repeat(MAX_FAILURE_OUTPUT)}command not found`,
        ];
        for (const output of outputs) {
          const [row] = yield* sql<{
            readonly failed: number;
          }>`SELECT ${outputFailedSql(sql, output)} AS failed`;
          const wire = toolOutputIndicatesFailure(output.slice(0, MAX_FAILURE_OUTPUT));
          expect([output.slice(0, 60), row?.failed === 1]).toEqual([output.slice(0, 60), wire]);
        }
      }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );
});
