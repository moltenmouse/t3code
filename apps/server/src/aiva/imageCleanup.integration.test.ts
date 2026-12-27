// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalTimers:off -- the tools work on files and a database outside the Effect runtime.
// P56 (AIV-1002): the two clean-ups, on a database t3's own migrations made and records shaped as Claude's.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterEach, assert, it, vi } from "@effect/vitest";
import { readToolOutputImage, toolOutputImageBlocks } from "@t3tools/shared/toolOutput";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { resolveAttachmentPathById } from "../attachmentStore.ts";
import { layerFromPath } from "../persistence/Sqlite.ts";
import {
  cleanUpClaudeRecords,
  type ClaudeCleanupInput,
  REMOVED_IMAGE_NOTE,
} from "./claudeRecordCleanup.ts";
import { cleanUpImages, type ImageCleanupInput } from "./imageCleanup.ts";

let root: string;
let dbPath: string;
let attachmentsDir: string;
let db: NodeSqlite.DatabaseSync;

/** A test with its own database, as t3's migrations leave it. */
const test = (name: string, body: () => void | Promise<void>) =>
  it.effect(name, () =>
    Effect.gen(function* () {
      root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-image-cleanup-"));
      dbPath = NodePath.join(root, "statev2.sqlite");
      attachmentsDir = NodePath.join(root, "attachments");
      yield* Effect.void.pipe(
        Effect.provide(layerFromPath(dbPath).pipe(Layer.provide(NodeServices.layer))),
      );
      db = new NodeSqlite.DatabaseSync(dbPath, { timeout: 5_000 });
      yield* Effect.promise(async () => body());
    }),
  );
afterEach(() => {
  vi.useRealTimers();
  db.close();
  NodeFS.rmSync(root, { recursive: true, force: true });
});

const picture = (seed: number) => Buffer.alloc(40_000, seed);
const image = (bytes: Buffer) => ({
  type: "image",
  source: { type: "base64", media_type: "image/png", data: bytes.toString("base64") },
});

const addThread = (thread: string, deletedAt: string | null = null) =>
  db
    .prepare(`
      INSERT INTO orchestration_v2_projection_threads (thread_id, project_id, title, default_provider,
        runtime_mode, interaction_mode, created_at, updated_at, deleted_at, payload_json)
      VALUES (?, 'project', 'x', 'claudeAgent', 'full-access', 'default', '', '', ?, '{}')
    `)
    .run(thread, deletedAt);
const addItem = (thread: string, id: string, output: unknown, type = "dynamic_tool") =>
  db
    .prepare(`
      INSERT INTO orchestration_v2_projection_turn_items (turn_item_id, thread_id, ordinal, type, status,
        updated_at, payload_json) VALUES (?, ?, 1, ?, 'completed', '', ?)
    `)
    .run(
      id,
      thread,
      type,
      JSON.stringify({ id, threadId: thread, type, toolName: "Read", output }),
    );
const payload = (id: string) =>
  (
    db
      .prepare(
        "SELECT payload_json AS p FROM orchestration_v2_projection_turn_items WHERE turn_item_id = ?",
      )
      .get(id) as { p: string }
  ).p;
const everyPayload = () =>
  JSON.stringify(
    db.prepare("SELECT * FROM orchestration_v2_projection_turn_items ORDER BY rowid").all(),
  );
/** The picture t3 serves for a record's first image. */
const served = (id: string) => {
  const [block] = toolOutputImageBlocks((JSON.parse(payload(id)) as { output: unknown }).output);
  const found = readToolOutputImage(block);
  if (found?.storedImageId === undefined) return Buffer.from(found?.data ?? "", "base64");
  return NodeFS.readFileSync(
    resolveAttachmentPathById({ attachmentsDir, attachmentId: found.storedImageId })!,
  );
};
const cleanUp = (options: Partial<ImageCleanupInput> = {}) =>
  cleanUpImages({ dbPath, attachmentsDir, apply: true, keepFreeBytes: 0, ...options });

const seedRecords = () => {
  addThread("thread:a");
  addThread("thread:b");
  addItem("thread:a", "a1", {
    content: [image(picture(1))],
    structuredContent: {
      type: "image",
      file: { base64: picture(1).toString("base64"), type: "image/png" },
    },
  });
  addItem("thread:a", "a2", { content: [{ type: "text", text: "again" }, image(picture(1))] });
  addItem("thread:a", "words", { content: [{ type: "text", text: "x".repeat(50_000) }] });
  addItem("thread:b", "b1", [
    { type: "image", mimeType: "image/png", data: picture(1).toString("base64") },
  ]);
};

test("only reports without apply", async () => {
  seedRecords();
  const before = everyPayload();
  const report = await cleanUp({ apply: false });
  assert.include(report, { records: 4, withImages: 3, images: 3, files: 2, fileBytes: 80_000 });
  assert.isAbove(report.bytesBefore, 200_000);
  assert.isBelow(report.bytesAfter, 3_000);
  assert.equal(everyPayload(), before);
  assert.isFalse(NodeFS.existsSync(attachmentsDir));
});

test("moves pictures to files t3 serves, and finds nothing the next time", async () => {
  seedRecords();
  const words = payload("words");
  const planned = await cleanUp({ apply: false });
  const report = await cleanUp();
  assert.deepEqual({ ...report, longestWriteMs: 0 }, planned);
  assert.lengthOf(NodeFS.readdirSync(attachmentsDir), 2);
  assert.notInclude(everyPayload(), picture(1).toString("base64").slice(0, 200));
  for (const id of ["a1", "a2", "b1"]) assert.deepEqual(served(id), picture(1));
  assert.deepInclude(JSON.parse(payload("a2")) as object, { id: "a2", toolName: "Read" });
  assert.equal(payload("words"), words);
  assert.include(await cleanUp(), { withImages: 0, images: 0 });
});

test("carries on where it was stopped", async () => {
  addThread("thread:a");
  for (let i = 1; i <= 250; i += 1) addItem("thread:a", `i${i}`, [image(Buffer.alloc(3_000, i))]);
  const stop = new AbortController();
  await cleanUp({
    signal: stop.signal,
    onProgress: (report) => {
      if (report.withImages === 120) stop.abort();
    },
  }).then(
    () => assert.fail("it was not stopped"),
    () => undefined,
  );
  assert.lengthOf(NodeFS.readdirSync(attachmentsDir), 120);
  assert.include(await cleanUp(), { withImages: 130, files: 130 });
  for (const i of [1, 120, 121, 250]) assert.deepEqual(served(`i${i}`), Buffer.alloc(3_000, i));
});

test("leaves a record t3 changes meanwhile, and those of deleted threads", async () => {
  seedRecords();
  addThread("thread:gone", "2026-12-01T00:00:00.000Z");
  addItem("thread:gone", "gone", [image(picture(3))]);
  const gone = payload("gone");
  // t3 keeps writing a2, so between its read and its swap too.
  const edit = db.prepare(`
    UPDATE orchestration_v2_projection_turn_items
    SET payload_json = json_set(payload_json, '$.title', 'edit ' || ?) WHERE turn_item_id = 'a2'
  `);
  let edits = 0;
  let next = setImmediate(function write() {
    edits += 1;
    edit.run(String(edits));
    next = setImmediate(write);
  });
  const report = await cleanUp().finally(() => clearImmediate(next));
  assert.include(report, { withImages: 2, changedMeanwhile: 1, deletedThreads: 1 });
  assert.equal(payload("gone"), gone);
  assert.equal((JSON.parse(payload("a2")) as { title: string }).title, `edit ${edits}`);
  assert.deepEqual(served("a2"), picture(1));

  assert.include(await cleanUp(), { withImages: 1, changedMeanwhile: 0 });
  assert.equal((JSON.parse(payload("a2")) as { title: string }).title, `edit ${edits}`);
  assert.deepEqual(served("a2"), picture(1));
});

test("stops before the disk is full, with every record whole", async () => {
  seedRecords();
  const before = everyPayload();
  const report = await cleanUp({ keepFreeBytes: Number.MAX_SAFE_INTEGER });
  assert.include(report, { withImages: 0, diskFull: true });
  assert.equal(everyPayload(), before);
});

const LONG_AGO = "2026-01-01T00:00:00.000Z";
const line = (entry: unknown) => `${JSON.stringify(entry)}\n`;
/** What Claude Code writes for a prompt with a picture, then a Read of one and a tool's screenshot. */
const record = [
  {
    type: "user",
    message: { role: "user", content: [image(picture(5)), { type: "text", text: "hi" }] },
  },
  { type: "assistant", message: { role: "assistant", content: [{ type: "tool_use", id: "t1" }] } },
  {
    type: "user",
    uuid: "u1",
    message: {
      role: "user",
      content: [{ type: "tool_result", tool_use_id: "t1", content: [image(picture(6))] }],
    },
    toolUseResult: {
      type: "image",
      file: { base64: picture(6).toString("base64"), type: "image/png", originalSize: 40_000 },
    },
  },
  {
    type: "user",
    message: {
      role: "user",
      content: [
        {
          type: "tool_result",
          tool_use_id: "t2",
          content: [{ type: "text", text: "captured" }, image(picture(7))],
        },
      ],
    },
    toolUseResult: [{ type: "text", text: "captured" }, image(picture(7))],
  },
  { type: "assistant", message: { role: "assistant", content: [{ type: "text", text: "né ✓" }] } },
];

const addSession = (
  native: string,
  options: { run?: string; session?: string; ranAt?: string; writtenAt?: string } = {},
) => {
  const thread = `thread:${native}`;
  addThread(thread);
  db.prepare(`
    INSERT INTO orchestration_v2_projection_provider_threads (provider_thread_id, thread_id, provider,
      status, updated_at, payload_json) VALUES (?, ?, 'claudeAgent', 'idle', '', ?)
  `).run(native, thread, JSON.stringify({ nativeThreadRef: { nativeId: native } }));
  db.prepare(`
    INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status,
      requested_at, completed_at, payload_json) VALUES (?, ?, 1, 'claudeAgent', ?, ?, ?, '{}')
  `).run(native, thread, options.run ?? "completed", LONG_AGO, options.ranAt ?? LONG_AGO);
  db.prepare(`
    INSERT INTO orchestration_v2_projection_provider_sessions (provider_session_id, provider, status,
      updated_at, payload_json) VALUES (?, 'claudeAgent', ?, '', '{}')
  `).run(native, options.session ?? "stopped");
  db.prepare("INSERT INTO orchestration_v2_projection_provider_session_bindings VALUES (?, ?)").run(
    native,
    thread,
  );
  return addRecord(`${native}.jsonl`, options.writtenAt);
};
const addRecord = (name: string, writtenAt = LONG_AGO, text = record.map(line).join("")) => {
  const path = NodePath.join(root, "claude/projects/-work", name);
  NodeFS.mkdirSync(NodePath.dirname(path), { recursive: true });
  NodeFS.writeFileSync(path, text);
  NodeFS.utimesSync(path, new Date(writtenAt), new Date(writtenAt));
  return path;
};
const cleanRecords = (options: Partial<ClaudeCleanupInput> = {}) =>
  cleanUpClaudeRecords({
    dbPath,
    homes: [NodePath.join(root, "claude")],
    idleDays: 7,
    apply: true,
    keepFreeBytes: 0,
    ...options,
  });
const text = (path: string) => NodeFS.readFileSync(path, "utf8");

test("swaps the tools' pictures in a still session's records for a note", () => {
  const path = addSession("still");
  const subagent = addRecord("still/subagents/agent-1.jsonl");
  const original = text(path);

  const planned = cleanRecords({ apply: false });
  assert.equal(text(path), original);
  assert.deepEqual(cleanRecords(), planned);
  assert.include(planned, { files: 2, withImages: 2, images: 4 });
  assert.equal(planned.bytesSaved, 2 * (original.length - text(path).length));

  const note = { type: "text", text: REMOVED_IMAGE_NOTE };
  const entries = text(path)
    .trimEnd()
    .split("\n")
    .map((entry) => JSON.parse(entry) as (typeof record)[number]);
  assert.deepEqual(entries, [
    record[0]!,
    record[1]!,
    {
      ...record[2]!,
      message: {
        role: "user",
        content: [{ type: "tool_result", tool_use_id: "t1", content: [note] }],
      },
      toolUseResult: { type: "image", file: { type: "image/png", originalSize: 40_000 } },
    } as never,
    {
      ...record[3]!,
      message: {
        role: "user",
        content: [
          {
            type: "tool_result",
            tool_use_id: "t2",
            content: [{ type: "text", text: "captured" }, note],
          },
        ],
      },
      toolUseResult: [{ type: "text", text: "captured" }, note],
    } as never,
    record[4]!,
  ]);
  assert.equal(text(subagent), text(path));
  assert.equal(NodeFS.statSync(path).mtime.toISOString(), LONG_AGO);
  assert.lengthOf(NodeFS.readdirSync(NodePath.dirname(path)), 2);
  assert.include(cleanRecords(), { withImages: 0, images: 0 });
});

test("leaves a session at work, used lately, or not t3's", () => {
  const now = "2026-12-20T12:00:00.000Z";
  vi.setSystemTime(new Date(now));
  const kept = [
    addSession("running", { run: "running" }),
    addSession("queued", { run: "queued" }),
    addSession("alive", { session: "ready" }),
    addSession("today", { ranAt: now }),
    addSession("written", { writtenAt: now }),
    addRecord("someone-elses.jsonl"),
  ];
  const before = kept.map(text);
  const report = cleanRecords();
  assert.deepEqual(kept.map(text), before);
  assert.include(report, { files: 6, withImages: 0 });
  assert.equal(report.left["at work"].files, 3);
  assert.equal(report.left["used lately"].files, 2);
  assert.equal(report.left["not t3's"].files, 1);
});

test("keeps an unfinished last line and lines longer than a read as they are", () => {
  const long = line({ type: "assistant", message: { content: "y".repeat(20 * 1024 * 1024) } });
  addSession("long");
  const path = addRecord("long.jsonl", LONG_AGO, `${long}${line(record[2])}{"type":"us`);
  assert.include(cleanRecords(), { withImages: 1, images: 1 });
  const after = text(path);
  assert.isTrue(after.startsWith(long));
  assert.isTrue(after.endsWith('}\n{"type":"us'));
  assert.include(after, REMOVED_IMAGE_NOTE);
});
