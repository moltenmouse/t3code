import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  type OrchestrationV2AppThread,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";

// aiva P26 (AIV-614): upstream now leaves a loop's delivery out of the shell's person-written time
// and the link card's check. The settlement candidates' resuming time still counted it, so a loop
// that ran after a pull request merged kept the thread from auto-settling. It no longer does.
const layerSql = ProjectionStore.layer.pipe(
  Layer.provide(NodeCrypto.layerDigest),
  Layer.provideMerge(SqlitePersistence.layerMemory),
);
const now = DateTime.makeUnsafe("2026-09-04T12:00:00Z");
const old = DateTime.subtract(now, { days: 10 });
const providerInstanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId: providerInstanceId, model: "test-model" };

it.effect("a loop's delivery is not a resuming message for settlement", () =>
  Effect.gen(function* () {
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread:aiva-p26");
    const thread: OrchestrationV2AppThread = {
      createdBy: "user",
      creationSource: "web",
      id: threadId,
      projectId: ProjectId.make("project:aiva-p26"),
      title: "loop",
      providerInstanceId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: "feature",
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
      forkedFrom: null,
      createdAt: old,
      updatedAt: old,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    };
    yield* store.apply({
      id: EventId.make("event:aiva-p26:thread"),
      type: "thread.created",
      threadId,
      occurredAt: old,
      payload: thread,
    });
    const runId = RunId.make("run:aiva-p26:1");
    yield* store.apply({
      id: EventId.make("event:aiva-p26:run"),
      type: "run.created",
      threadId,
      occurredAt: old,
      payload: {
        id: runId,
        threadId,
        ordinal: 1,
        providerInstanceId,
        modelSelection,
        providerThreadId: null,
        userMessageId: MessageId.make("message:aiva-p26:run"),
        rootNodeId: null,
        activeAttemptId: null,
        status: "completed",
        requestedAt: old,
        startedAt: old,
        completedAt: old,
        checkpointId: null,
        contextHandoffId: null,
      },
    });
    const message = (id: string, at: DateTime.Utc, scheduledTaskId?: string) =>
      store.apply({
        id: EventId.make(`event:aiva-p26:${id}`),
        type: "message.updated",
        threadId,
        occurredAt: at,
        payload: {
          createdBy: "user",
          creationSource: "web",
          id: MessageId.make(`message:aiva-p26:${id}`),
          threadId,
          runId: null,
          nodeId: null,
          role: "user",
          text: id,
          attachments: [],
          streaming: false,
          createdAt: at,
          updatedAt: at,
          ...(scheduledTaskId === undefined
            ? {}
            : { scheduledTaskId: ScheduledTaskId.make(scheduledTaskId) }),
        },
      });
    const written = DateTime.subtract(now, { hours: 2 });
    yield* message("written", written);
    yield* message("loop", now, "task:aiva-p26");

    const [candidate] = yield* store.getSettlementCandidates(threadId);
    assert.isDefined(candidate);
    assert.equal(
      DateTime.formatIso(candidate.latestResumingMessageAt!),
      DateTime.formatIso(written),
    );
  }).pipe(Effect.provide(layerSql)),
);
