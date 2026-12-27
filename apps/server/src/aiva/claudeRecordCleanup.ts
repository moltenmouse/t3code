// @effect-diagnostics nodeBuiltinImport:off globalDate:off -- a command of its own, run beside a live t3.
/**
 * P56 (AIV-1002): swaps the pictures tools gave Claude for a short note in Claude Code's own records,
 * which keep each one twice and send them all again on resume. Only for t3's sessions at rest, looked up
 * again before each swap. Pictures a person sent stay: the agent couldn't open those again.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import { isProcessAlive } from "../serverRuntimeState.ts";
import { breather, freeBytes } from "./imageCleanup.ts";

export const REMOVED_IMAGE_NOTE =
  "[Picture removed to save space. Open the file or take the screenshot again to see it.]";
const DAY_MS = 24 * 60 * 60 * 1000;
/** The longest t3 keeps an idle, silent Claude (`DEFAULT_MAX_IDLE_PIN_MS` in ProviderSessionManager). */
const IDLE_PROCESS_MS = 4 * 60 * 60 * 1000;
const READ_BYTES = 8 * 1024 * 1024;

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const isImageBlock = (value: unknown) =>
  isRecord(value) &&
  value.type === "image" &&
  isRecord(value.source) &&
  value.source.type === "base64";

/** A record line without its tools' pictures, and how many went; the same line when it has none. */
function withoutToolImages(line: string): {
  readonly line: string;
  readonly images: number;
} {
  let entry: unknown;
  try {
    entry = JSON.parse(line);
  } catch {
    return { line, images: 0 };
  }
  // `api-request-blob` keeps a message as it was sent, when a tool's result went with a person's words. Claude
  // Code (2.1.354) goes by its `hash` on resume, to not write it twice, and never by its content.
  if (!isRecord(entry) || (entry.type !== "user" && entry.type !== "api-request-blob"))
    return { line, images: 0 };
  let images = 0;
  const noted = (blocks: ReadonlyArray<unknown>) =>
    blocks.map((block) =>
      isImageBlock(block) ? { type: "text", text: REMOVED_IMAGE_NOTE } : block,
    );
  const next: Record<string, unknown> = { ...entry };
  if (isRecord(entry.message) && Array.isArray(entry.message.content)) {
    const content = entry.message.content.map((part: unknown) => {
      if (!isRecord(part) || part.type !== "tool_result" || !Array.isArray(part.content))
        return part;
      const found = part.content.filter(isImageBlock).length;
      images += found;
      return found === 0 ? part : { ...part, content: noted(part.content) };
    });
    next.message = { ...entry.message, content };
  }
  if (images === 0) return { line, images: 0 };
  // Claude Code's own copy of the result, which it shows and never sends.
  const copy = entry.toolUseResult;
  if (Array.isArray(copy)) next.toolUseResult = noted(copy);
  else if (isRecord(copy) && Array.isArray(copy.content))
    next.toolUseResult = { ...copy, content: noted(copy.content) };
  else if (isRecord(copy) && copy.type === "image" && isRecord(copy.file)) {
    const { base64: _base64, ...file } = copy.file;
    next.toolUseResult = { ...copy, file };
  }
  return { line: JSON.stringify(next), images };
}

/** Whether t3 lets this native session be touched, and if not, why. */
export type SessionState = "still" | "at work" | "used lately" | "not t3's";

/** The command lines of every process now, or null where they can't be read. */
function commandLines(): string | null {
  if (NodeFS.existsSync("/proc/self/cmdline"))
    return NodeFS.readdirSync("/proc")
      .filter((name) => /^\d+$/.test(name))
      .map((pid) => {
        try {
          return NodeFS.readFileSync(`/proc/${pid}/cmdline`, "latin1");
        } catch {
          return ""; // It ended meanwhile.
        }
      })
      .join("\n");
  const listed = NodeChildProcess.spawnSync("ps", ["-axww", "-o", "command="], {
    encoding: "latin1",
    maxBuffer: 256 * 1024 * 1024,
  });
  return listed.status === 0 ? listed.stdout : null;
}

/** What t3 knows of its native sessions now: whose they are, then what each of those threads is doing. */
function readSessionStates(db: NodeSqlite.DatabaseSync, idleSince: number) {
  let processes = { text: commandLines(), at: Date.now() };
  const threads = new Map<string, Set<string>>();
  for (const { native, thread } of db
    .prepare(`
      SELECT json_extract(payload_json, '$.nativeThreadRef.nativeId') AS native, thread_id AS thread
        FROM orchestration_v2_projection_provider_threads
        WHERE json_valid(payload_json) AND thread_id IS NOT NULL
      UNION SELECT json_extract(payload_json, '$.nativeThreadId'), thread_id
        FROM orchestration_v2_projection_run_attempts WHERE json_valid(payload_json)
    `)
    .iterate() as Iterable<{ native: string | null; thread: string }>) {
    if (native === null) continue;
    const named = threads.get(native);
    if (named === undefined) threads.set(native, new Set([thread]));
    else named.add(thread);
  }
  const work = db.prepare(`
    WITH session AS (SELECT status, updated_at FROM orchestration_v2_projection_provider_sessions
      WHERE thread_id = ?1 OR provider_session_id IN (
        SELECT provider_session_id FROM orchestration_v2_projection_provider_session_bindings
        WHERE thread_id = ?1))
    SELECT
      EXISTS (SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = ?1
        AND status IN ('preparing', 'queued', 'starting', 'running', 'waiting'))
      OR EXISTS (SELECT 1 FROM session WHERE status NOT IN ('stopped', 'error', 'ready')) AS busy,
      (SELECT MAX(updated_at) FROM session WHERE status = 'ready') AS ready,
      (SELECT MAX(COALESCE(completed_at, requested_at)) FROM orchestration_v2_projection_runs
        WHERE thread_id = ?1) AS last
  `);
  return (nativeId: string): SessionState => {
    const named = threads.get(nativeId);
    if (named === undefined) return "not t3's";
    if (Date.now() - processes.at > 1_000) processes = { text: commandLines(), at: Date.now() };
    // t3 starts Claude with `--session-id` or `--resume`: alive, it names its session.
    if (processes.text?.includes(nativeId)) return "at work";
    let state: SessionState = "still";
    for (const thread of named) {
      const { busy, ready, last } = work.get(thread) as {
        busy: number;
        ready: string | null;
        last: string | null;
      };
      if (busy === 1) return "at work";
      // A session whose idle Claude t3 let go can stay `ready`: with no process it's at rest, once it's
      // older than t3 keeps an idle one. Where processes can't be seen, `ready` counts as at work.
      const seen = Math.max(Date.parse(ready ?? "") || 0, Date.parse(last ?? "") || 0);
      if (ready !== null && (processes.text === null || Date.now() - seen < IDLE_PROCESS_MS))
        return "at work";
      if (last !== null && Date.parse(last) > idleSince) state = "used lately";
    }
    return state;
  };
}

/** Copies `size` bytes of a record to `to` (when given) without its tools' pictures. */
function rewrite(from: number, size: number, to: number | null) {
  let images = 0;
  let written = 0;
  let rest: Array<Buffer> = [];
  const put = (bytes: Buffer) => {
    written += bytes.byteLength;
    if (to !== null) for (let at = 0; at < bytes.byteLength;) at += NodeFS.writeSync(to, bytes, at);
  };
  const line = (bytes: Buffer) => {
    if (!bytes.includes('"base64"')) return put(bytes);
    const result = withoutToolImages(bytes.toString("utf8"));
    images += result.images;
    put(result.images === 0 ? bytes : Buffer.from(result.line));
  };
  for (let position = 0; position < size;) {
    const chunk = Buffer.allocUnsafe(Math.min(READ_BYTES, size - position));
    const read = NodeFS.readSync(from, chunk, 0, chunk.byteLength, position);
    if (read === 0) break;
    position += read;
    let start = 0;
    for (;;) {
      const end = chunk.subarray(0, read).indexOf(10, start);
      if (end === -1) break;
      line(Buffer.concat([...rest, chunk.subarray(start, end)]));
      put(Buffer.from("\n"));
      rest = [];
      start = end + 1;
    }
    if (start < read) rest.push(chunk.subarray(start, read));
  }
  if (rest.length > 0) line(Buffer.concat(rest));
  return { images, written };
}

export interface ClaudeCleanupReport {
  files: number;
  bytes: number;
  /** Files with pictures to swap, their pictures, and the bytes saved. */
  withImages: number;
  images: number;
  bytesSaved: number;
  /** Files deleted between being listed and being read or swapped. */
  goneMeanwhile: number;
  /** Files left alone, by why. */
  left: Record<
    Exclude<SessionState, "still"> | "changed meanwhile",
    { files: number; bytes: number }
  >;
  diskFull?: true;
  /** Set when it was asked to stop. */
  stopped?: true;
}

export interface ClaudeCleanupInput {
  readonly dbPath: string;
  /** Claude Code's config folders; ones that share a `projects` folder count once. */
  readonly homes: ReadonlyArray<string>;
  readonly idleDays: number;
  readonly apply: boolean;
  readonly keepFreeBytes: number;
  readonly onProgress?: (report: ClaudeCleanupReport) => void;
  readonly signal?: AbortSignal;
}

const isMissing = (error: unknown) =>
  error instanceof Error && "code" in error && error.code === "ENOENT";

/** What `read` gives, or null when its file or folder has gone since it was listed. */
function unlessGone<A>(read: () => A): A | null {
  try {
    return read();
  } catch (error) {
    if (isMissing(error)) return null;
    throw error;
  }
}

/** The `projects` folders of Claude Code's homes, each once. */
export const claudeProjectFolders = (homes: ReadonlyArray<string>) => [
  ...new Set(
    homes.flatMap((home) => {
      const folder = unlessGone(() => NodeFS.realpathSync(NodePath.join(home, "projects")));
      return folder === null ? [] : [folder];
    }),
  ),
];

/** Every file in a folder and those below it. */
function* filesBelow(folder: string): Generator<string> {
  for (const entry of unlessGone(() => NodeFS.readdirSync(folder, { withFileTypes: true })) ?? []) {
    const path = NodePath.join(folder, entry.name);
    if (entry.isDirectory()) yield* filesBelow(path);
    else if (entry.isFile()) yield path;
  }
}

/** A rewritten record on its way, named after the process writing it. */
const partOf = (path: string) => `${path}.aiva-images.${process.pid}.part`;
const leftByEndedRun = (path: string) => {
  const pid = /\.jsonl\.aiva-images\.(\d+)\.part$/.exec(path)?.[1];
  return pid !== undefined && !isProcessAlive(Number(pid));
};

export async function cleanUpClaudeRecords(
  input: ClaudeCleanupInput,
): Promise<ClaudeCleanupReport> {
  const db = new NodeSqlite.DatabaseSync(input.dbPath, { readOnly: true, timeout: 5_000 });
  const none = () => ({ files: 0, bytes: 0 });
  const report: ClaudeCleanupReport = {
    files: 0,
    bytes: 0,
    withImages: 0,
    images: 0,
    bytesSaved: 0,
    goneMeanwhile: 0,
    left: {
      "at work": none(),
      "used lately": none(),
      "not t3's": none(),
      "changed meanwhile": none(),
    },
  };
  try {
    const idleSince = Date.now() - input.idleDays * DAY_MS;
    const stateOf = readSessionStates(db, idleSince);
    const breathe = breather();
    for (const root of claudeProjectFolders(input.homes)) {
      for (const path of filesBelow(root)) {
        await breathe();
        if (input.signal?.aborted) {
          report.stopped = true;
          return report;
        }
        if (input.apply && leftByEndedRun(path)) NodeFS.rmSync(path, { force: true });
        // `<project>/<session>.jsonl`, and its sub-agents' `<project>/<session>/subagents/*.jsonl`.
        const [, session] = NodePath.relative(root, path).split(NodePath.sep);
        if (session === undefined || !path.endsWith(".jsonl")) continue;
        const from = unlessGone(() => NodeFS.openSync(path, "r"));
        if (from === null) {
          report.goneMeanwhile += 1;
          continue;
        }
        try {
          cleanUpRecord(path, session.replace(/\.jsonl$/, ""), from);
        } finally {
          NodeFS.closeSync(from);
        }
        if (report.diskFull) return report;
        input.onProgress?.(report);
      }
    }
    return report;

    function cleanUpRecord(path: string, session: string, from: number): void {
      const before = NodeFS.fstatSync(from);
      report.files += 1;
      report.bytes += before.size;
      const leave = (why: keyof ClaudeCleanupReport["left"]) => {
        report.left[why].files += 1;
        report.left[why].bytes += before.size;
      };
      const known = stateOf(session);
      // Written since, by a Claude t3 may not know of.
      const state = known === "still" && before.mtimeMs > idleSince ? "used lately" : known;
      if (state !== "still") return leave(state);
      const found = rewrite(from, before.size, null);
      if (found.images === 0) return;
      if (input.apply) {
        const free = unlessGone(() => freeBytes(NodePath.dirname(path)));
        if (free !== null && free - found.written < input.keepFreeBytes) {
          report.diskFull = true;
          return;
        }
        const swapped = unlessGone(() =>
          swap(path, from, before, () => readSessionStates(db, idleSince)(session) === "still"),
        );
        if (swapped === null) {
          report.goneMeanwhile += 1;
          return;
        }
        if (!swapped) return leave("changed meanwhile");
      }
      report.withImages += 1;
      report.images += found.images;
      report.bytesSaved += before.size - found.written;
    }
  } finally {
    db.close();
  }
}

/** Makes a rename in it last. */
function flushFolder(path: string) {
  let folder: number;
  try {
    folder = NodeFS.openSync(path, "r");
  } catch {
    // Windows can't open a folder, and keeps its names by itself.
    return;
  }
  try {
    NodeFS.fsyncSync(folder);
  } finally {
    NodeFS.closeSync(folder);
  }
}

/** Puts the rewritten record in place, unless its session has moved on since. */
function swap(path: string, from: number, before: NodeFS.Stats, still: () => boolean): boolean {
  const part = partOf(path);
  const to = NodeFS.openSync(part, "w", before.mode);
  try {
    rewrite(from, before.size, to);
    // Its time stays: t3 and Claude Code go by it for which copy is newest and which are old.
    NodeFS.futimesSync(to, before.atime, before.mtime);
    NodeFS.fsyncSync(to);
    // t3's word first, as it takes a while; then nothing but the look at the file before the swap.
    const resting = still();
    const now = NodeFS.statSync(path);
    if (
      !resting ||
      now.ino !== before.ino ||
      now.size !== before.size ||
      now.mtimeMs !== before.mtimeMs
    ) {
      NodeFS.rmSync(part);
      return false;
    }
    NodeFS.renameSync(part, path);
    // Claude Code opens the record by name for each write: one that slipped in just before is carried over.
    const late = NodeFS.fstatSync(from).size - before.size;
    if (late > 0) {
      const tail = Buffer.alloc(late);
      let read = 0;
      while (read < late) {
        const got = NodeFS.readSync(from, tail, read, late - read, before.size + read);
        if (got === 0) break;
        read += got;
      }
      NodeFS.appendFileSync(path, tail.subarray(0, read));
    }
    flushFolder(NodePath.dirname(path));
    return true;
  } catch (error) {
    NodeFS.rmSync(part, { force: true });
    throw error;
  } finally {
    NodeFS.closeSync(to);
  }
}
