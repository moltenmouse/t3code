// @effect-diagnostics nodeBuiltinImport:off -- writes picture files beside t3's own attachments.
/**
 * P55 (AIV-1002): a picture in a tool's output is kept as a file in t3's attachments folder, once per
 * thread, and its record holds only the file's id (`storedImageId`), not the picture as base64. The
 * `tool-output-image` asset reads the file; deleting the thread removes it as it does any attachment.
 * Records are written this way only with `aiva.json`; they are read either way.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { OrchestrationV2TurnItem } from "@t3tools/contracts";
import { readToolOutputImage, toolOutputImageBlocks } from "@t3tools/shared/toolOutput";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  createDeterministicAttachmentId,
  parseThreadSegmentFromAttachmentId,
  resolveAttachmentPathById,
  toSafeThreadAttachmentSegment,
} from "../attachmentStore.ts";
import { inferImageExtension } from "../imageMime.ts";
import { loadAivaSettings } from "./settings.ts";

class StoreImagesError extends Schema.TaggedError<StoreImagesError>()("StoreImagesError", {
  cause: Schema.Defect(),
}) {}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

/** A picture on its way out of a record. */
export interface OutgoingImage {
  readonly id: string;
  readonly bytes: Buffer;
  /** Writes the file unless the thread has it; `flush` checks what it has and waits for the disk. */
  readonly save: (attachmentsDir: string, options?: { readonly flush: boolean }) => Promise<void>;
}

/** Whether the file is there: with `flush`, byte for byte and on the disk, as its writer may not have waited. */
async function hasFile(file: string, bytes: Buffer, flush: boolean) {
  if (!flush) return (await NodeFSP.stat(file).catch(() => null))?.size === bytes.byteLength;
  const stored = await NodeFSP.open(file, "r+").catch(() => null);
  if (stored === null) return false;
  try {
    if (!(await stored.readFile()).equals(bytes)) return false;
    await stored.sync();
    return true;
  } finally {
    await stored.close();
  }
}

/** Its new names too: btrfs may lose a rename that was followed only by flushes of other files. */
async function flushFolder(path: string) {
  // Windows can't open a folder, and keeps its names by itself.
  const folder = await NodeFSP.open(path).catch(() => null);
  await folder?.sync().finally(() => folder.close());
}

function outgoingImage(threadId: string, mimeType: string, data: string): OutgoingImage | null {
  const bytes = Buffer.from(data, "base64");
  const digest = NodeCrypto.createHash("sha256").update(bytes).digest("hex");
  const id = createDeterministicAttachmentId(threadId, `tool-image:${mimeType}:${digest}`);
  if (id === null) return null;
  const save: OutgoingImage["save"] = async (attachmentsDir, options) => {
    const file = NodePath.join(attachmentsDir, `${id}${inferImageExtension({ mimeType })}`);
    const flush = options?.flush === true;
    if (await hasFile(file, bytes, flush)) {
      if (flush) await flushFolder(attachmentsDir);
      return;
    }
    // Whole or not at all: t3 sweeps a `.part` left behind.
    const part = `${file}.${NodeCrypto.randomUUID()}.part`;
    try {
      await NodeFSP.writeFile(part, bytes, { flush });
      await NodeFSP.rename(part, file);
      if (flush) await flushFolder(attachmentsDir);
    } catch (error) {
      await NodeFSP.rm(part, { force: true });
      throw error;
    }
  };
  return { id, bytes, save };
}

/** The output with each picture's data swapped for its file's id, once `save` has kept it. */
export async function moveImages(
  threadId: string,
  output: unknown,
  save: (image: OutgoingImage) => Promise<void>,
): Promise<unknown> {
  const moved = new Map<unknown, unknown>();
  for (const block of toolOutputImageBlocks(output)) {
    const image = readToolOutputImage(block);
    if (image?.data === undefined || !isRecord(block)) continue;
    const outgoing = outgoingImage(threadId, image.mimeType, image.data);
    if (outgoing === null) continue;
    await save(outgoing);
    const { data: _data, ...rest } = isRecord(block.source) ? block.source : block;
    const body = { ...rest, storedImageId: outgoing.id };
    moved.set(block, isRecord(block.source) ? { ...block, source: body } : body);
  }
  if (moved.size === 0) return output;
  const swap = (block: unknown) => moved.get(block) ?? block;
  if (Array.isArray(output)) return output.map(swap);
  return isRecord(output) && Array.isArray(output.content)
    ? { ...output, content: output.content.map(swap) }
    : swap(output);
}

/** The item with its pictures kept as files. One that can't be written stays in the record. */
export const storeToolImages = Effect.fn("aiva.storeToolImages")(function* (
  attachmentsDir: string | undefined,
  item: OrchestrationV2TurnItem,
) {
  if (attachmentsDir === undefined || item.type !== "dynamic_tool") return item;
  if (toolOutputImageBlocks(item.output).length === 0 || loadAivaSettings() === null) return item;
  return yield* Effect.tryPromise({
    try: () => moveImages(item.threadId, item.output, (image) => image.save(attachmentsDir)),
    catch: (cause) => new StoreImagesError({ cause }),
  }).pipe(
    Effect.map((output) => (output === item.output ? item : { ...item, output })),
    Effect.catch((cause) =>
      Effect.logWarning("aiva: a tool's picture stays in its record", {
        threadId: item.threadId,
        itemId: item.id,
        cause,
      }).pipe(Effect.as(item)),
    ),
  );
});

/** A stored picture's bytes, or null when its file is gone. */
export const readStoredImage = (attachmentsDir: string, attachmentId: string) => {
  const path = resolveAttachmentPathById({ attachmentsDir, attachmentId });
  return path === null
    ? Effect.succeed(null)
    : Effect.promise(() => NodeFSP.readFile(path).catch(() => null));
};

/** The files a thread's items name, to go with it; another thread's (a fork's source) are not its own. */
export function threadStoredImageIds(
  threadId: string,
  outputs: Iterable<unknown>,
): ReadonlyArray<string> {
  const segment = toSafeThreadAttachmentSegment(threadId);
  return Array.from(outputs).flatMap((output) =>
    toolOutputImageBlocks(output).flatMap((block) => {
      const id = readToolOutputImage(block)?.storedImageId;
      return id !== undefined && parseThreadSegmentFromAttachmentId(id) === segment ? [id] : [];
    }),
  );
}
