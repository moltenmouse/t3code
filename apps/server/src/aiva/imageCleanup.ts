// @effect-diagnostics nodeBuiltinImport:off -- a command of its own, run beside a live t3.
/**
 * P56 (AIV-1002): `t3 aiva-images` moves the pictures in old tool records into files, as P55 does for
 * new ones. It works beside a running t3: a record is read without a lock, its files are written and
 * flushed, and one short write swaps the record if it hasn't changed. Stop it any time; a record done
 * is small and passed over the next time. The database file keeps its size: t3 reuses the space.
 */
import * as NodeFS from "node:fs";
import * as NodeSqlite from "node:sqlite";

import type { OrchestrationV2TurnItem } from "@t3tools/contracts";

import { stripUnservedToolOutputImageBytes } from "../orchestration-v2/toolOutputImageBytes.ts";
import { moveImages } from "./storedImages.ts";

/** A record shorter than this can't hold a picture worth a file, and most are. */
const SMALL_RECORD_BYTES = 1024;
const ROWS_PER_READ = 100;
const MOVABLE_IMAGE = /"(?:data|base64|blob)":"/;

export interface ImageCleanupReport {
  /** Tool records looked into, and those holding pictures. */
  records: number;
  withImages: number;
  /** Bytes of those records before and after. */
  bytesBefore: number;
  bytesAfter: number;
  /** Pictures found, how many are different within their thread, and those files' bytes. */
  images: number;
  files: number;
  fileBytes: number;
  /** Records t3 changed while they were worked on: left as they are, for the next run. */
  changedMeanwhile: number;
  /** Records of deleted threads, which t3 removes itself. */
  deletedThreads: number;
  /** Records that don't parse: left as they are. */
  unreadable: number;
  /** Longest a write held the database, in ms. */
  longestWriteMs: number;
  /** Set when it ended early for want of disk space. */
  diskFull?: true;
  /** Set when it was asked to stop. */
  stopped?: true;
}

export interface ImageCleanupInput {
  readonly dbPath: string;
  readonly attachmentsDir: string;
  /** Without it, nothing is written: only the report. */
  readonly apply: boolean;
  /** Stops before the disk with the attachments has less than this left. */
  readonly keepFreeBytes: number;
  readonly onProgress?: (report: ImageCleanupReport) => void;
  readonly signal?: AbortSignal;
}

export const freeBytes = (dir: string) => {
  const stat = NodeFS.statfsSync(dir);
  return stat.bavail * stat.bsize;
};

/** Lets signals in every so often: this work never waits by itself. */
export function breather() {
  let next = performance.now() + 100;
  return async () => {
    if (performance.now() < next) return;
    await new Promise((resolve) => setImmediate(resolve));
    next = performance.now() + 100;
  };
}

function parseItem(payload: string): OrchestrationV2TurnItem | null {
  try {
    const item: unknown = JSON.parse(payload);
    return typeof item === "object" && item !== null ? (item as OrchestrationV2TurnItem) : null;
  } catch {
    return null;
  }
}

export async function cleanUpImages(input: ImageCleanupInput): Promise<ImageCleanupReport> {
  const db = new NodeSqlite.DatabaseSync(input.dbPath, {
    readOnly: !input.apply,
    timeout: 5_000,
  });
  const report: ImageCleanupReport = {
    records: 0,
    withImages: 0,
    bytesBefore: 0,
    bytesAfter: 0,
    images: 0,
    files: 0,
    fileBytes: 0,
    changedMeanwhile: 0,
    deletedThreads: 0,
    unreadable: 0,
    longestWriteMs: 0,
  };
  try {
    if (input.apply) {
      NodeFS.mkdirSync(input.attachmentsDir, { recursive: true });
      // As t3 has it: no wait for the disk while the write lock is held. A swap lost to a power cut is redone.
      db.exec("PRAGMA synchronous = NORMAL");
    }
    // By rowid, so t3's inserts and updates can't make it skip or repeat; octet_length reads no payload.
    const page = db.prepare(`
      SELECT item.rowid AS row, item.thread_id AS thread,
        EXISTS (SELECT 1 FROM orchestration_v2_projection_threads AS thread
          WHERE thread.thread_id = item.thread_id AND thread.deleted_at IS NOT NULL) AS deleted
      FROM orchestration_v2_projection_turn_items AS item
      WHERE item.rowid > ? AND item.type = 'dynamic_tool' AND octet_length(item.payload_json) > ?
      ORDER BY item.rowid LIMIT ?
    `);
    const read = db.prepare(
      "SELECT payload_json AS payload FROM orchestration_v2_projection_turn_items WHERE rowid = ?",
    );
    const write = input.apply
      ? db.prepare(`
          UPDATE orchestration_v2_projection_turn_items SET payload_json = ?
          WHERE rowid = ? AND payload_json = ?
        `)
      : null;
    const seen = new Map<string, Set<string>>();
    const breathe = breather();
    let after = 0;
    for (;;) {
      const rows = page.all(after, SMALL_RECORD_BYTES, ROWS_PER_READ) as Array<{
        row: number;
        thread: string;
        deleted: number;
      }>;
      if (rows.length === 0) return report;
      for (const { row, thread, deleted } of rows) {
        await breathe();
        if (input.signal?.aborted) {
          report.stopped = true;
          return report;
        }
        after = row;
        report.records += 1;
        if (deleted === 1) {
          report.deletedThreads += 1;
          continue;
        }
        const payload = (read.get(row) as { payload: string } | undefined)?.payload;
        if (payload === undefined || !MOVABLE_IMAGE.test(payload)) continue;
        const item = parseItem(payload);
        if (item === null) {
          report.unreadable += 1;
          continue;
        }
        if (item.type !== "dynamic_tool") continue;
        const stripped = stripUnservedToolOutputImageBytes(item) as typeof item;
        const output = await moveImages(thread, stripped.output, async (image) => {
          if (
            input.apply &&
            freeBytes(input.attachmentsDir) - image.bytes.byteLength < input.keepFreeBytes
          )
            report.diskFull = true;
          if (report.diskFull) return;
          report.images += 1;
          const known = seen.get(thread) ?? new Set();
          seen.set(thread, known);
          if (!known.has(image.id)) {
            known.add(image.id);
            report.files += 1;
            report.fileBytes += image.bytes.byteLength;
          }
          if (input.apply) await image.save(input.attachmentsDir, { flush: true });
        });
        if (report.diskFull) return report;
        if (output === item.output) continue;
        const next = JSON.stringify({ ...stripped, output });
        if (write !== null) {
          const started = performance.now();
          const { changes } = write.run(next, row, payload);
          report.longestWriteMs = Math.max(report.longestWriteMs, performance.now() - started);
          if (changes === 0) {
            report.changedMeanwhile += 1;
            continue;
          }
        }
        report.withImages += 1;
        report.bytesBefore += Buffer.byteLength(payload);
        report.bytesAfter += Buffer.byteLength(next);
        input.onProgress?.(report);
      }
    }
  } finally {
    db.close();
  }
}
