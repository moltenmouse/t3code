// aiva P68: the first COMMIT after a long read leaves what the read held up to the checkpoint worker.
import * as NodeSqlite from "node:sqlite";
import type * as NodeWorkerThreads from "node:worker_threads";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import { vi } from "vite-plus/test";

import * as SqliteClient from "./nodeSqliteClient.ts";

/** The checkpoint worker is never told of a write here, so what is copied, the writer copied. */
vi.mock("node:worker_threads", async (importOriginal) => {
  const actual = await importOriginal<typeof NodeWorkerThreads>();
  class QuietCheckpoints extends actual.Worker {
    constructor(...args: ConstructorParameters<typeof actual.Worker>) {
      super(...args);
      if (args[1]?.workerData?.frames !== undefined) this.postMessage = () => {};
    }
  }
  return { ...actual, Worker: QuietCheckpoints };
});

it.effect("a write after a long read doesn't copy what the read held up", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-sqlite-backlog-" });
    const filename = path.join(directory, "state.sqlite");
    const connect = Effect.acquireRelease(
      Effect.sync(() => new NodeSqlite.DatabaseSync(filename)),
      (db) => Effect.sync(() => db.close()),
    );
    const reader = yield* connect;
    reader.exec("PRAGMA journal_mode = WAL; CREATE TABLE blobs(data BLOB NOT NULL)");
    const looker = yield* connect;
    looker.prepare("SELECT COUNT(*) FROM blobs").get();
    const log = () =>
      looker.prepare("PRAGMA wal_checkpoint(NOOP)").get() as { log: number; checkpointed: number };
    yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      reader.exec("BEGIN");
      reader.prepare("SELECT COUNT(*) FROM blobs").get();
      // 60 MB, some 14,600 pages.
      for (let write = 0; write < 3; write++)
        yield* sql`INSERT INTO blobs VALUES (zeroblob(20000000))`;
      reader.exec("COMMIT");
      const before = log();
      assert.isAbove(before.log, 14_000);
      yield* sql`INSERT INTO blobs VALUES (zeroblob(1))`;
      assert.equal(log().checkpointed, before.checkpointed);
    }).pipe(Effect.provide(SqliteClient.layer({ filename, writerWorker: true })));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
