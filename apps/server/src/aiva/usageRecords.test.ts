import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { usageRecordsPage } from "./usageRecords.ts";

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

  it.effect("read a thread without runs whole, and refuse one t3 doesn't have", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`INSERT INTO orchestration_v2_projection_threads (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
        VALUES ('sub', 'p', 's', 'claudeAgent', 'full-access', 'default', ${now}, ${now}, '{"id":"sub"}')`;
      yield* sql`INSERT INTO orchestration_v2_projection_provider_turns (provider_turn_id, thread_id, provider_thread_id, node_id, ordinal, status, payload_json)
        VALUES ('pt:1', 'sub', 'pth', 'n', 1, 'completed', '{"id":"pt:1"}')`;
      yield* sql`INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, provider_turn_id, ordinal, type, status, updated_at, payload_json)
        VALUES ('i:1', 'sub', 'pt:1', 1, 'dynamic_tool', 'failed', ${now}, '{"outputIndicatesFailure":true}')`;
      const page = yield* usageRecordsPage("sub", 0, 100);
      expect(page.runs).toEqual([]);
      expect(page.providerTurns.map((t) => t.id)).toEqual(["pt:1"]);
      expect(page.turnItems).toEqual([
        {
          id: "i:1",
          type: "dynamic_tool",
          status: "failed",
          runId: null,
          providerTurnId: "pt:1",
          outputIndicatesFailure: true,
        },
      ]);
      expect(page.nextAfterRun).toBeNull();
      const missing = yield* usageRecordsPage("nope", 0, 100).pipe(Effect.flip);
      expect(missing._tag).toBe("AivaUsageRecordsNoSuchThread");
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
  );
});
