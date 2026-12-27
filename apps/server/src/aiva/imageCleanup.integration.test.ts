// @effect-diagnostics nodeBuiltinImport:off globalDate:off globalTimers:off -- the tools work on files and a database outside the Effect runtime.
// P56 (AIV-1002): the two clean-ups, on a database t3's own migrations made and records shaped as Claude's.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeModule from "node:module";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it, vi } from "@effect/vitest";
import { readToolOutputImage, toolOutputImageBlocks } from "@t3tools/shared/toolOutput";
import * as NetService from "@t3tools/shared/Net";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as TestConsole from "effect/testing/TestConsole";
import { Command } from "effect/cli";

import { resolveAttachmentPathById } from "../attachmentStore.ts";
import { layerFromPath } from "../persistence/Sqlite.ts";
import {
  cleanUpClaudeRecords,
  type ClaudeCleanupInput,
  REMOVED_IMAGE_NOTE,
} from "./claudeRecordCleanup.ts";
import { cleanUpImages, type ImageCleanupInput } from "./imageCleanup.ts";
import { imagesCommand } from "./imagesCommand.ts";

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
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          vi.useRealTimers();
          db.close();
          NodeFS.rmSync(root, { recursive: true, force: true });
        }),
      ),
    ),
  );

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
  const first = await cleanUp({
    signal: stop.signal,
    onProgress: (report) => {
      if (report.withImages === 120) stop.abort();
    },
  });
  assert.include(first, { withImages: 120, stopped: true });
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

/** Work that takes a while, with no pause for anything else. */
const slow = () => void Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 30);

test("counts a record that doesn't parse, and carries on past it", async () => {
  addThread("thread:a");
  addItem("thread:a", "before", [image(picture(1))]);
  addItem("thread:a", "broken", [image(picture(2))]);
  addItem("thread:a", "after", [image(picture(3))]);
  db.exec(`UPDATE orchestration_v2_projection_turn_items
    SET payload_json = substr(payload_json, 1, 40000) WHERE turn_item_id = 'broken'`);
  const broken = payload("broken");
  assert.include(await cleanUp({ apply: false }), { withImages: 2, unreadable: 1 });
  assert.include(await cleanUp(), { withImages: 2, unreadable: 1 });
  assert.equal(payload("broken"), broken);
  assert.deepEqual(served("after"), picture(3));
});

test("checks a file t3 already wrote, and has it on the disk before the record lets go", async () => {
  seedRecords();
  const copies = { a1: payload("a1"), a2: payload("a2") };
  await cleanUp();
  const restore = db.prepare(
    "UPDATE orchestration_v2_projection_turn_items SET payload_json = ? WHERE turn_item_id = ?",
  );
  const [damaged, whole] = NodeFS.readdirSync(attachmentsDir)
    .map((name) => NodePath.join(attachmentsDir, name))
    .toSorted((a) => (a.includes("thread-a") ? -1 : 1));
  NodeFS.writeFileSync(damaged!, Buffer.alloc(40_000));
  restore.run(copies.a1, "a1");
  await cleanUp();
  assert.deepEqual(served("a1"), picture(1));
  assert.deepEqual(NodeFS.readFileSync(whole!), picture(1));

  // The same again with the file whole: it's flushed all the same, and its folder.
  const handle = await NodeFSP.open(damaged!);
  const sync = vi.spyOn(Object.getPrototypeOf(handle) as typeof handle, "sync");
  await handle.close();
  const { ino } = NodeFS.statSync(damaged!);
  restore.run(copies.a2, "a2");
  await cleanUp();
  assert.equal(sync.mock.calls.length, 2);
  sync.mockRestore();
  assert.equal(NodeFS.statSync(damaged!).ino, ino);
});

test("stops among records without pictures, and leaves the database to others", async () => {
  addThread("thread:a");
  for (let i = 0; i < 10; i += 1)
    addItem("thread:a", `w${i}`, [{ type: "text", text: "x".repeat(2_000) }]);
  let looks = 0;
  const signal = {
    get aborted() {
      looks += 1;
      return looks > 4;
    },
  } as AbortSignal;
  assert.include(await cleanUp({ signal }), { records: 4, withImages: 0, stopped: true });
  db.exec("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode = DELETE");
  assert.isFalse(NodeFS.existsSync(`${dbPath}-wal`));
});

test("a report stops when asked, too", async () => {
  addThread("thread:a");
  for (let i = 1; i <= 50; i += 1) addItem("thread:a", `i${i}`, [image(picture(i))]);
  const stop = new AbortController();
  // Only a pause in the work lets this in, as it would a signal.
  setImmediate(() => stop.abort());
  const report = await cleanUp({ apply: false, signal: stop.signal, onProgress: slow });
  assert.isTrue(report.stopped);
  assert.isBelow(report.withImages, 50);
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

/** A session's id as Claude Code has them, from its name in a test. */
const idOf = (name: string) => {
  const hex = NodeCrypto.createHash("sha256").update(name).digest("hex");
  return `${hex.slice(0, 8)}-0000-4000-8000-${hex.slice(8, 20)}`;
};

const addSession = (
  name: string,
  options: {
    run?: string;
    session?: string;
    sessionAt?: string;
    ranAt?: string;
    writtenAt?: string;
  } = {},
) => {
  const native = idOf(name);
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
      updated_at, payload_json) VALUES (?, 'claudeAgent', ?, ?, '{}')
  `).run(native, options.session ?? "stopped", options.sessionAt ?? LONG_AGO);
  db.prepare("INSERT INTO orchestration_v2_projection_provider_session_bindings VALUES (?, ?)").run(
    native,
    thread,
  );
  return addRecord(name, options.writtenAt);
};
const addRecord = (
  name: string,
  writtenAt = LONG_AGO,
  text = record.map(line).join(""),
  below = "",
) => {
  const path = NodePath.join(root, "claude/projects/-work", `${idOf(name)}${below}.jsonl`);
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

test("swaps the tools' pictures in a still session's records for a note", async () => {
  const path = addSession("still");
  const subagent = addRecord("still", undefined, undefined, "/subagents/agent-1");
  const original = text(path);

  const planned = await cleanRecords({ apply: false });
  assert.equal(text(path), original);
  assert.deepEqual(await cleanRecords(), planned);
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
  assert.include(await cleanRecords(), { withImages: 0, images: 0 });
});

test("leaves a session at work, used lately, or not t3's", async () => {
  const now = "2026-12-20T12:00:00.000Z";
  vi.setSystemTime(new Date(now));
  const kept = [
    addSession("running", { run: "running" }),
    addSession("queued", { run: "queued" }),
    addSession("waiting", { session: "waiting" }),
    addSession("today", { ranAt: now }),
    addSession("written", { writtenAt: now }),
    addRecord("someone-elses"),
  ];
  const before = kept.map(text);
  const report = await cleanRecords();
  assert.deepEqual(kept.map(text), before);
  assert.include(report, { files: 6, withImages: 0 });
  assert.equal(report.left["at work"].files, 3);
  assert.equal(report.left["used lately"].files, 2);
  assert.equal(report.left["not t3's"].files, 1);
});

/** The module itself, whose functions can be stood in for. */
const NodeFSDefault = (NodeFS as unknown as { default: typeof NodeFS }).default;

/** Runs `body` with some of `node:fs` stood in for. */
const withFs = async (stand: Partial<typeof NodeFS>, body: () => Promise<void>) => {
  const real = Object.fromEntries(
    Object.keys(stand).map((name) => [name, NodeFSDefault[name as keyof typeof NodeFS]]),
  );
  Object.assign(NodeFSDefault, stand);
  NodeModule.syncBuiltinESMExports();
  try {
    await body();
  } finally {
    Object.assign(NodeFSDefault, real);
    NodeModule.syncBuiltinESMExports();
  }
};

/** A process as t3 starts Claude for a session; stopped by `kill`. */
const startClaude = (name: string) =>
  NodeChildProcess.spawn(process.execPath, [
    "-e",
    "setInterval(() => {}, 1000)",
    "--",
    `--resume=${idOf(name)}`,
  ]);

test("cleans a session t3 let go but still has as ready, not one whose Claude is alive", async () => {
  const released = addSession("released", { session: "ready" });
  const alive = addSession("alive", { session: "ready" });
  const claude = startClaude("alive");
  const ended = new Promise((resolve) => claude.once("exit", resolve));
  try {
    const report = await cleanRecords();
    assert.include(report, { withImages: 1 });
    assert.equal(report.left["at work"].files, 1);
    assert.include(text(released), REMOVED_IMAGE_NOTE);
    assert.notInclude(text(alive), REMOVED_IMAGE_NOTE);
  } finally {
    claude.kill();
    await ended;
  }
  assert.include(await cleanRecords(), { withImages: 1 });
  assert.include(text(alive), REMOVED_IMAGE_NOTE);
});

test("leaves a session ready within the time t3 keeps an idle Claude", async () => {
  vi.setSystemTime(new Date("2026-12-20T12:00:00.000Z"));
  addSession("lately", { session: "ready", sessionAt: "2026-12-20T08:01:00.000Z" });
  addSession("before", { session: "ready", sessionAt: "2026-12-20T07:59:00.000Z" });
  const report = await cleanRecords({ idleDays: 0 });
  assert.include(report, { withImages: 1 });
  assert.equal(report.left["at work"].files, 1);
});

test("leaves a session whose Claude starts just before the swap", async () => {
  const path = addSession("starting", { session: "ready" });
  let asked = 0;
  let claude: NodeChildProcess.ChildProcess | undefined;
  const { readdirSync } = NodeFSDefault;
  await withFs(
    {
      // The second look at the processes is the one before the swap.
      readdirSync: ((folder: string, options: never) => {
        if (folder === "/proc" && (asked += 1) === 2) claude = startClaude("starting");
        return readdirSync(folder, options);
      }) as never,
    },
    async () => {
      const report = await cleanRecords();
      assert.equal(report.left["changed meanwhile"].files, 1);
    },
  );
  claude?.kill();
  assert.notInclude(text(path), REMOVED_IMAGE_NOTE);
});

test("keeps an unfinished last line and lines longer than a read as they are", async () => {
  const long = line({ type: "assistant", message: { content: "y".repeat(20 * 1024 * 1024) } });
  addSession("long");
  const path = addRecord("long", LONG_AGO, `${long}${line(record[2])}{"type":"us`);
  assert.include(await cleanRecords(), { withImages: 1, images: 1 });
  const after = text(path);
  assert.isTrue(after.startsWith(long));
  assert.isTrue(after.endsWith('}\n{"type":"us'));
  assert.include(after, REMOVED_IMAGE_NOTE);
});

test("carries on past sessions deleted while it runs", async () => {
  const paths = ["one", "two", "three"].map((native) => addSession(native));
  let first = true;
  const report = await cleanRecords({
    onProgress: () => {
      if (first)
        for (const path of paths) if (!text(path).includes(REMOVED_IMAGE_NOTE)) NodeFS.rmSync(path);
      first = false;
    },
  });
  assert.include(report, { files: 1, withImages: 1, goneMeanwhile: 2 });

  // Deleted between being read and being swapped, which is when the disk space is asked for.
  const path = addSession("four");
  const late = await cleanUpClaudeRecords({
    dbPath,
    homes: [NodePath.join(root, "claude")],
    idleDays: 7,
    apply: true,
    get keepFreeBytes() {
      NodeFS.rmSync(path, { force: true });
      return 0;
    },
  });
  assert.include(late, { withImages: 0, goneMeanwhile: 1 });
  assert.lengthOf(NodeFS.readdirSync(NodePath.dirname(path)), 1);
});

test("stops between Claude's records when asked, and clears what a killed run left", async () => {
  const paths = Array.from({ length: 30 }, (_, i) => addSession(`s${i}`));
  const ended = NodeChildProcess.spawnSync(process.execPath, ["-e", ""]).pid;
  const leftover = `${paths[0]}.aiva-images.${ended}.part`;
  const inUse = `${paths[0]}.aiva-images.${process.ppid}.part`;
  for (const part of [leftover, inUse]) NodeFS.writeFileSync(part, "{}");
  await cleanRecords({ apply: false });
  assert.isTrue(NodeFS.existsSync(leftover));

  const stop = new AbortController();
  setImmediate(() => stop.abort());
  const report = await cleanRecords({ signal: stop.signal, onProgress: slow });
  assert.isTrue(report.stopped);
  const done = () => paths.filter((path) => text(path).includes(REMOVED_IMAGE_NOTE)).length;
  assert.equal(done(), report.withImages);
  assert.isBelow(report.withImages, 30);

  assert.include(await cleanRecords(), { withImages: 30 - report.withImages });
  assert.equal(done(), 30);
  assert.isFalse(NodeFS.existsSync(leftover));
  assert.isTrue(NodeFS.existsSync(inUse));
});

test("leaves a record written while t3 is asked about its session", async () => {
  const path = addSession("busy");
  const { prepare } = NodeSqlite.DatabaseSync.prototype;
  let asked = 0;
  const spy = vi.spyOn(NodeSqlite.DatabaseSync.prototype, "prepare").mockImplementation(function (
    this: NodeSqlite.DatabaseSync,
    sql: string,
  ) {
    // The second time is the look just before the swap.
    if (sql.includes("nativeThreadRef") && (asked += 1) === 2)
      NodeFS.appendFileSync(path, line({ type: "assistant", late: true }));
    return prepare.call(this, sql);
  });
  const report = await cleanRecords();
  spy.mockRestore();
  assert.equal(report.left["changed meanwhile"].files, 1);
  assert.notInclude(text(path), REMOVED_IMAGE_NOTE);
  assert.include(text(path), '"late":true');
});

test("carries over what is written as the record is swapped, and flushes the folder", async () => {
  const path = addSession("late");
  const late = line({ type: "assistant", message: { content: "z".repeat(5_000) } });
  const { renameSync, readSync, fsyncSync } = NodeFSDefault;
  let swapped = false;
  const flushed: Array<boolean> = [];
  await withFs(
    {
      renameSync: (from, to) => {
        NodeFS.appendFileSync(path, late);
        renameSync(from, to);
        swapped = true;
      },
      // A read may give less than it was asked for.
      readSync: ((fd: number, buffer: Buffer, offset: number, length: number, position: number) =>
        readSync(fd, buffer, offset, swapped ? Math.min(length, 999) : length, position)) as never,
      fsyncSync: (fd) => {
        if (swapped) flushed.push(NodeFS.fstatSync(fd).isDirectory());
        fsyncSync(fd);
      },
    },
    async () => {
      assert.include(await cleanRecords(), { withImages: 1 });
    },
  );
  assert.include(text(path), REMOVED_IMAGE_NOTE);
  assert.isTrue(text(path).endsWith(late));
  assert.deepEqual(flushed, [true]);
});

test("swaps them in the messages Claude Code logged as sent, too", async () => {
  const sent = {
    type: "api-request-blob",
    sessionId: "s",
    hash: "b9ecf36c",
    message: {
      role: "user",
      content: [
        { type: "tool_result", tool_use_id: "t1", content: [image(picture(6))] },
        { type: "text", text: "A message sent meanwhile" },
        image(picture(5)),
      ],
    },
  };
  addSession("steered");
  const path = addRecord("steered", LONG_AGO, line(record[2]) + line(sent));
  assert.include(await cleanRecords(), { withImages: 1, images: 2 });
  assert.deepEqual(JSON.parse(text(path).trimEnd().split("\n")[1]!), {
    ...sent,
    message: {
      role: "user",
      content: [
        {
          type: "tool_result",
          tool_use_id: "t1",
          content: [{ type: "text", text: REMOVED_IMAGE_NOTE }],
        },
        ...sent.message.content.slice(1),
      ],
    },
  });
});

it.effect("the command refuses a folder without a database, and names what it works on", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const base = yield* fs.makeTempDirectoryScoped({ prefix: "aiva-images-command-" });
    const run = (...args: ReadonlyArray<string>) =>
      Command.runWith(imagesCommand, { version: "0" })(["--base-dir", base, ...args]);
    const file = NodePath.join(base, "userdata", "statev2.sqlite");
    for (const args of [[], ["--apply"], ["--claude-records", "--apply"]]) {
      const error = yield* Effect.flip(run(...args));
      assert.include(String((error as Error).message), file);
    }
    assert.deepEqual(NodeFS.readdirSync(base), []);

    NodeFS.mkdirSync(NodePath.dirname(file));
    yield* Effect.void.pipe(
      Effect.provide(layerFromPath(file).pipe(Layer.provide(NodeServices.layer))),
    );
    const claude = NodePath.join(base, "claude");
    NodeFS.mkdirSync(NodePath.join(claude, "projects"), { recursive: true });
    NodeFS.writeFileSync(
      NodePath.join(base, "userdata", "settings.json"),
      JSON.stringify({
        providerInstances: { claudeAgent: { driver: "claudeAgent", config: { homePath: claude } } },
      }),
    );
    for (const args of [[], ["--apply"], ["--claude-records"], ["--claude-records", "--apply"]]) {
      const before = (yield* TestConsole.logLines).length;
      yield* run(...args);
      const said = (yield* TestConsole.logLines).slice(before).join("\n");
      assert.include(said, `T3's database: ${file}`);
      if (args[0] === "--claude-records")
        assert.include(said, NodeFS.realpathSync(NodePath.join(claude, "projects")));
    }
  }).pipe(Effect.scoped, Effect.provide(Layer.merge(NetService.layer, NodeServices.layer))),
);
