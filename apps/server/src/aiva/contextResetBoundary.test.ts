import { assert, it } from "@effect/vitest";
import {
  EventId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";

const threadId = ThreadId.make("thread:reset-boundary");
const providerThreadId = ProviderThreadId.make("provider-thread:reset-boundary");
const providerInstanceId = ProviderInstanceId.make("codex");
const driver = ProviderDriverKind.make("codex");

const layer = ProjectionStore.layer.pipe(
  Layer.provide(NodeCrypto.layerDigest),
  Layer.provideMerge(SqlitePersistence.layerMemory),
);

const providerThread = (
  now: DateTime.Utc,
  n: number,
  boundary?: number,
): OrchestrationV2DomainEvent => ({
  threadId,
  occurredAt: now,
  id: EventId.make(`reset-boundary:provider-thread:${n}`),
  type: "provider-thread.updated",
  payload: {
    id: providerThreadId,
    driver,
    providerInstanceId,
    providerSessionId: ProviderSessionId.make("session:reset-boundary"),
    appThreadId: threadId,
    ownerNodeId: null,
    nativeThreadRef: { driver, nativeId: `native-${n}`, strength: "strong" },
    nativeConversationHeadRef: null,
    status: "active",
    firstRunOrdinal: 1,
    lastRunOrdinal: n,
    handoffIds: [],
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    ...(boundary === undefined ? {} : { aivaContextResetAfterRunOrdinal: boundary }),
  },
});

// P16: a reset is recorded on the provider thread; adapters then send whole rows without it.
it.effect(
  "a provider thread keeps its reset boundary without reading its row first (AIV-793)",
  () =>
    Effect.gen(function* () {
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      yield* store.apply({
        threadId,
        occurredAt: now,
        id: EventId.make("reset-boundary:thread"),
        type: "thread.created",
        payload: {
          id: threadId,
          projectId: ProjectId.make("project:reset-boundary"),
          title: "Reset boundary",
          providerInstanceId,
          modelSelection: { instanceId: providerInstanceId, model: "gpt-6" },
          createdBy: "user",
          creationSource: "web",
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: "/workspace",
          activeProviderThreadId: null,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      });
      const stored = Effect.gen(function* () {
        const [row] = yield* sql<{ boundary: number | null; nativeId: string }>`
        SELECT json_extract(payload_json, '$.aivaContextResetAfterRunOrdinal') AS boundary,
          json_extract(payload_json, '$.nativeThreadRef.nativeId') AS nativeId
        FROM orchestration_v2_projection_provider_threads WHERE provider_thread_id = ${providerThreadId}`;
        return row;
      });
      const rowReads: Array<string> = [];
      const observe: Statement.Transformer = (statement) => {
        const [query] = statement.compile();
        if (
          /SELECT\s+payload_json\s+FROM\s+orchestration_v2_projection_provider_threads/.test(query)
        )
          rowReads.push(query);
        return Effect.succeed(statement);
      };
      const apply = (event: OrchestrationV2DomainEvent) =>
        store.apply(event).pipe(Effect.provideService(Statement.CurrentTransformer, observe));

      yield* apply(providerThread(now, 1));
      assert.deepEqual(yield* stored, { boundary: null, nativeId: "native-1" });
      yield* apply(providerThread(now, 2, 2));
      assert.deepEqual(yield* stored, { boundary: 2, nativeId: "native-2" });
      // A whole row without the boundary: the rest is the adapter's, the boundary stays.
      yield* apply(providerThread(now, 3));
      assert.deepEqual(yield* stored, { boundary: 2, nativeId: "native-3" });
      yield* apply(providerThread(now, 4, 4));
      assert.deepEqual(yield* stored, { boundary: 4, nativeId: "native-4" });
      assert.deepEqual(rowReads, []);
      const projection = yield* store.getThreadProjection(threadId);
      assert.equal(projection.providerThreads[0]?.aivaContextResetAfterRunOrdinal, 4);
    }).pipe(Effect.provide(layer)),
);
