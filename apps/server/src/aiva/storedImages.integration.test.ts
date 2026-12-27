// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P55 (AIV-1002) from an agent's tool result to what t3 stores, serves and lets go of.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpPlatform from "@effect/platform-node/NodeHttpPlatform";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterEach, assert, beforeEach, it } from "@effect/vitest";
import {
  EventId,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2TurnItem,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { readToolOutputImage, toolOutputImageBlocks } from "@t3tools/shared/toolOutput";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as AssetSigner from "../assets/AssetSigner.ts";
import { ASSET_ROUTE_PREFIX, issueAssetUrl, resolveAsset } from "../assets/AssetAccess.ts";
import * as NativeAppIconResolver from "../assets/NativeAppIconResolver.ts";
import * as WorkspacePreviewRevisions from "../assets/WorkspacePreviewRevisions.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderEventIngestor from "../orchestration-v2/ProviderEventIngestor.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import { projectTurnItemForDetail } from "../orchestration-v2/WireProjection.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectFaviconResolver from "../project/ProjectFaviconResolver.ts";
import * as T3ProjectFileLoader from "../project/T3ProjectFileLoader.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as BuiltInDrivers from "../sourceControl/builtInDrivers.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import { moveImages } from "./storedImages.ts";

const layerPlatform = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
const layerConfig = ServerConfig.layerTest(process.cwd(), { prefix: "aiva-stored-images-" }).pipe(
  Layer.provide(layerPlatform),
);
const layerDatabase = SqlitePersistence.layerMemory;
const layerStores = Layer.merge(
  EventStore.layer,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer)),
).pipe(Layer.provide(layerDatabase));
const layerSink = EventSink.layer.pipe(Layer.provide(Layer.mergeAll(layerStores, layerDatabase)));
const layerIngestor = ProviderEventIngestor.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
        getInstance: () => Effect.undefined,
      }),
      layerStores,
      layerSink,
      IdAllocator.layer,
      ThreadCommandExecutor.layer,
      GitVcsDriver.layer.pipe(Layer.provide(layerConfig), Layer.provide(layerPlatform)),
      layerConfig,
    ),
  ),
);
/** The asset route over the same store, as the server has it. */
const layerAssets = Layer.mergeAll(
  NodeHttpPlatform.layer,
  Layer.effect(
    Orchestrator.OrchestratorV2,
    Effect.map(ProjectionStore.ProjectionStoreV2, (store) =>
      Orchestrator.OrchestratorV2.of({
        getTurnItem: (input: Parameters<typeof store.getTurnItem>[0]) =>
          store.getTurnItem(input).pipe(Effect.orDie),
      } as unknown as Orchestrator.OrchestratorV2["Service"]),
    ),
  ).pipe(Layer.provide(layerStores)),
  WorkspacePaths.layer,
  ProjectFaviconResolver.layer.pipe(
    Layer.provide(WorkspacePaths.layer),
    Layer.provide(T3ProjectFileLoader.layer),
  ),
  NativeAppIconResolver.layer.pipe(Layer.provide(layerConfig)),
  AssetSigner.layer.pipe(Layer.provide(ServerSecretStore.layer.pipe(Layer.provide(layerConfig)))),
  WorkspacePreviewRevisions.layer,
  Layer.succeed(BuiltInDrivers.SourceControlDrivers, []),
);
const layer = Layer.mergeAll(
  layerDatabase,
  layerStores,
  layerSink,
  layerIngestor,
  layerAssets,
  layerConfig,
).pipe(Layer.provideMerge(layerPlatform));

const before = process.env.T3CODE_AIVA_SETTINGS;
let settings: string;
beforeEach(() => {
  settings = NodePath.join(
    NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-stored-images-")),
    "aiva.json",
  );
  NodeFS.writeFileSync(settings, "{}");
  process.env.T3CODE_AIVA_SETTINGS = settings;
});
afterEach(() => {
  if (before === undefined) delete process.env.T3CODE_AIVA_SETTINGS;
  else process.env.T3CODE_AIVA_SETTINGS = before;
  NodeFS.rmSync(NodePath.dirname(settings), { recursive: true, force: true });
});

const driver = ProviderDriverKind.make("claudeAgent");
const instanceId = ProviderInstanceId.make("claudeAgent");
const picture = (seed: number) => {
  const bytes = Buffer.alloc(30_000, seed);
  bytes.set([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 13, 0x49, 0x48, 0x44, 0x52]);
  bytes.writeUInt32BE(390, 16);
  bytes.writeUInt32BE(844, 20);
  return bytes;
};
/** What Claude's Read gives for a picture: the block it sent the model, and its own copy. */
const claudeRead = (bytes: Buffer) => ({
  content: [
    {
      type: "image",
      source: { type: "base64", media_type: "image/png", data: bytes.toString("base64") },
    },
  ],
  structuredContent: {
    type: "image",
    file: { base64: bytes.toString("base64"), type: "image/png", originalSize: bytes.length },
  },
});

const seedThread = Effect.fn("seedThread")(function* (name: string) {
  const now = yield* DateTime.now;
  const threadId = ThreadId.make(`thread:${name}`);
  const thread: OrchestrationV2AppThread = {
    createdBy: "user",
    creationSource: "web",
    id: threadId,
    projectId: ProjectId.make("project:pictures"),
    title: name,
    providerInstanceId: instanceId,
    modelSelection: { instanceId, model: "claude-opus-5-6" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    branchPullRequest: null,
    activeOrderKey: null,
    activeProviderThreadId: ProviderThreadId.make(`provider-thread:${name}`),
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
  const event: OrchestrationV2DomainEvent = {
    id: EventId.make(`event:${name}`),
    type: "thread.created",
    threadId,
    occurredAt: now,
    payload: thread,
  };
  yield* (yield* EventSink.EventSinkV2).write({ events: [event] });
  return threadId;
});

/** A tool call ends with `output`; what t3 then holds for it. */
const ends = Effect.fn("ends")(function* (
  threadId: ThreadId,
  ordinal: number,
  toolName: string,
  output: unknown,
) {
  const now = yield* DateTime.now;
  const id = TurnItemId.make(`turn-item:${threadId}:${ordinal}`);
  const turnItem: OrchestrationV2TurnItem = {
    id,
    threadId,
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal,
    status: "completed",
    title: toolName,
    startedAt: now,
    completedAt: now,
    updatedAt: now,
    type: "dynamic_tool",
    toolName,
    input: {},
    output,
  };
  yield* (yield* ProviderEventIngestor.ProviderEventIngestorV2).ingestNormalized({
    providerSessionId: ProviderSessionId.make("provider-session:pictures"),
    providerInstanceId: instanceId,
    threadId,
    event: { type: "turn_item.updated", driver, turnItem },
  });
  const stored = yield* (yield* ProjectionStore.ProjectionStoreV2).getTurnItem({
    threadId,
    itemId: id,
  });
  assert.isNotNull(stored);
  return { given: turnItem, stored: stored! };
});

/** Characters of `text` anywhere in t3's database. */
const rowsHolding = Effect.fn("rowsHolding")(function* (text: string) {
  const sql = yield* SqlClient.SqlClient;
  const [found] = yield* sql<{ rows: number }>`
    SELECT (SELECT COUNT(*) FROM orchestration_v2_projection_turn_items
            WHERE instr(payload_json, ${text}) > 0)
         + (SELECT COUNT(*) FROM orchestration_events
            WHERE instr(payload_json, ${text}) > 0) AS rows
  `;
  return found!.rows;
});

const served = Effect.fn("served")(function* (item: OrchestrationV2TurnItem, index: number) {
  const url = yield* issueAssetUrl({
    resource: { _tag: "tool-output-image", threadId: item.threadId, itemId: item.id, index },
  });
  const suffix = url.relativeUrl.slice(`${ASSET_ROUTE_PREFIX}/`.length);
  const separator = suffix.indexOf("/");
  const asset = yield* resolveAsset(suffix.slice(0, separator), suffix.slice(separator + 1));
  return { url, asset };
});

const files = Effect.map(ServerConfig.ServerConfig, ({ attachmentsDir }) =>
  NodeFS.existsSync(attachmentsDir) ? NodeFS.readdirSync(attachmentsDir) : [],
);

it.layer(layer)("pictures agents open", (it) => {
  it.effect("are kept once as a file, served as before, and leave the record", () =>
    Effect.gen(function* () {
      const threadId = yield* seedThread("kept-once");
      const shot = picture(7);
      const first = yield* ends(threadId, 1, "Read", claudeRead(shot));
      const again = yield* ends(threadId, 2, "Read", claudeRead(shot));
      const tool = yield* ends(threadId, 3, "mcp__aiva__swarmsurf_screenshot", [
        { type: "text", text: "captured" },
        { type: "image", mimeType: "image/png", data: picture(9).toString("base64") },
      ]);

      assert.equal(yield* rowsHolding(shot.toString("base64").slice(100, 400)), 0);
      assert.equal(yield* rowsHolding(picture(9).toString("base64").slice(100, 400)), 0);
      assert.lengthOf(yield* files, 2);

      for (const { stored } of [first, again]) {
        const { url, asset } = yield* served(stored, 0);
        assert.deepEqual(url.imageDimensions, { width: 390, height: 844 });
        assert.deepEqual(asset, { kind: "bytes", mimeType: "image/png", bytes: shot });
      }
      assert.deepEqual((yield* served(tool.stored, 0)).asset, {
        kind: "bytes",
        mimeType: "image/png",
        bytes: picture(9),
      });

      // What the apps are sent for a step is what they were sent when the picture was in the record.
      const detail = (item: OrchestrationV2TurnItem) =>
        (projectTurnItemForDetail(item) as { output?: { content?: unknown } }).output;
      assert.deepEqual(detail(first.stored)?.content, [{ type: "image", mimeType: "image/png" }]);
      assert.deepEqual(detail(tool.stored), detail(tool.given));

      // Deleting the thread names the files to remove.
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const ids = yield* store.getThreadAttachmentIds(threadId);
      assert.sameMembers(
        ids.map((id) => `${id}.png`),
        yield* files,
      );
    }),
  );

  it.effect("stay in the record without aiva.json, or when the file can't be written", () =>
    Effect.gen(function* () {
      const threadId = yield* seedThread("in-record");
      NodeFS.rmSync(settings);
      const plain = yield* ends(threadId, 1, "Read", claudeRead(picture(11)));
      assert.isAbove(yield* rowsHolding(picture(11).toString("base64").slice(100, 400)), 0);

      NodeFS.writeFileSync(settings, "{}");
      const { attachmentsDir } = yield* ServerConfig.ServerConfig;
      NodeFS.renameSync(attachmentsDir, `${attachmentsDir}.away`);
      const full = yield* ends(threadId, 2, "Read", claudeRead(picture(13)));
      NodeFS.renameSync(`${attachmentsDir}.away`, attachmentsDir);

      for (const [stored, bytes] of [
        [plain.stored, picture(11)],
        [full.stored, picture(13)],
      ] as const) {
        assert.deepEqual((yield* served(stored, 0)).asset, {
          kind: "bytes",
          mimeType: "image/png",
          bytes,
        });
      }
    }),
  );

  it.effect("a flushed save replaces a file of the same size that isn't the picture", () =>
    Effect.gen(function* () {
      const { attachmentsDir } = yield* ServerConfig.ServerConfig;
      const { content } = claudeRead(picture(17));
      const save = Effect.promise(() =>
        moveImages("thread:flushed", content, (image) =>
          image.save(attachmentsDir, { flush: true }),
        ),
      );
      const [block] = toolOutputImageBlocks(yield* save);
      const file = NodePath.join(
        attachmentsDir,
        `${readToolOutputImage(block)!.storedImageId!}.png`,
      );
      NodeFS.writeFileSync(file, Buffer.alloc(picture(17).length));
      yield* save;
      assert.deepEqual(NodeFS.readFileSync(file), picture(17));
    }),
  );
});
