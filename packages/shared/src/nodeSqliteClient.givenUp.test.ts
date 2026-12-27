// aiva P62 (AIV-1009): a read that was given up lets go of its reader, and nobody else's read suffers for it.
import type * as NodeWorkerThreads from "node:worker_threads";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import { vi } from "vite-plus/test";

import * as SqliteClient from "./nodeSqliteClient.ts";

const LONG = "long_read";
const seen = vi.hoisted(() => ({
  exits: [] as Array<Promise<void>>,
  /** Readers alive now, and the most there were at once. */
  alive: 0,
  most: 0,
  longReads: 0,
  onLongRead: () => {},
  /** Long reads that ran to their end with someone still listening to the worker. */
  longAnswers: 0,
}));
const fresh = () => Object.assign(seen, { exits: [], alive: 0, most: 0, longAnswers: 0 });
vi.mock("node:worker_threads", async (importOriginal) => {
  const actual = await importOriginal<typeof NodeWorkerThreads>();
  class WatchedWorker extends actual.Worker {
    readonly long = new Set<number>();
    constructor(...args: ConstructorParameters<typeof actual.Worker>) {
      super(...args);
      if (args[1]?.workerData?.readOnly !== true) return;
      seen.most = Math.max(seen.most, ++seen.alive);
      this.once("exit", () => seen.alive--);
      seen.exits.push(new Promise((resolve) => this.once("exit", () => resolve())));
      this.on("message", (reply: { readonly id: number; readonly more?: boolean }) => {
        if (this.long.has(reply.id) && reply.more !== true) seen.longAnswers++;
      });
    }
    override postMessage(message: { readonly id: number; readonly sql?: string }) {
      super.postMessage(message);
      if (!message.sql?.includes("long_read")) return;
      this.long.add(message.id);
      seen.longReads++;
      seen.onLongRead();
    }
  }
  return { ...actual, Worker: WatchedWorker };
});

const client = <A, E>(use: (sql: SqlClient.SqlClient) => Effect.Effect<A, E>) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-sqlite-given-up-" });
    const filename = path.join(directory, "state.sqlite");
    return yield* Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`PRAGMA journal_mode = WAL`;
      yield* sql`CREATE TABLE entries(name TEXT NOT NULL)`;
      yield* sql`INSERT INTO entries VALUES ('first')`;
      yield* Effect.all(times(4, small(sql)), { concurrency: 4 });
      return yield* use(sql);
    }).pipe(
      Effect.provide(SqliteClient.layer({ filename, readerWorker: true, writerWorker: true })),
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer));

const times = <A>(n: number, value: A) => Array.from({ length: n }, () => value);
const count = (sql: SqlClient.SqlClient) =>
  Effect.map(sql<{ n: number }>`SELECT count(*) AS n FROM entries`, (rows) => rows[0]!.n);
const small = (sql: SqlClient.SqlClient) => count(sql).pipe(SqliteClient.readOnly);
/** One statement that gives nothing until it is over: 10 million steps take about a second. */
const long = (sql: SqlClient.SqlClient, millions: number) =>
  sql.unsafe<{ n: number }>(
    `WITH RECURSIVE ${LONG}(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM ${LONG} WHERE i < ${millions * 1e6})
     SELECT max(i) AS n FROM ${LONG}`,
  );
const longReadsSent = (total: number) =>
  Effect.callback<void>((resume) => {
    const check = () => {
      if (seen.longReads >= total) resume(Effect.void);
    };
    seen.onLongRead = check;
    check();
  });
/** Lets the clock run while `effect` does. */
const asTimePasses = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.raceFirst(effect, Effect.forever(TestClock.adjust("100 millis")));
/** Starts the reads, gives them up once a worker has them, and returns when their callers are told. */
const giveUp = Effect.fnUntraced(function* <A, E, R>(reads: ReadonlyArray<Effect.Effect<A, E, R>>) {
  const sent = seen.longReads + reads.length;
  const fibers = yield* Effect.forEach(reads, (read) => Effect.forkChild(read));
  yield* longReadsSent(sent);
  yield* asTimePasses(Fiber.interruptAll(fibers));
});
it.effect.each(["in a transaction", "on its own"] as const)(
  "a long read given up %s doesn't hold its reader",
  (how) => {
    fresh();
    return client((sql) =>
      Effect.gen(function* () {
        const read = how === "on its own" ? long(sql, 30) : sql.withTransaction(long(sql, 30));
        yield* giveUp(times(4, read.pipe(SqliteClient.readOnly)));
        assert.equal(yield* small(sql), 1);
        assert.equal(seen.longAnswers, 0);
        assert.equal(seen.exits.length, 5);
      }),
    );
  },
);

it.effect("a read that is over in a moment keeps its reader", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      const sent = seen.longReads + 4;
      const reads = times(4, long(sql, 0.001).pipe(SqliteClient.readOnly));
      const fibers = yield* Effect.forEach(reads, (read) => Effect.forkChild(read));
      yield* longReadsSent(sent);
      yield* Fiber.interruptAll(fibers);
      yield* TestClock.adjust("1 second");
      yield* Effect.all(times(4, small(sql)), { concurrency: 4 });
      assert.equal(seen.exits.length, 4);
    }),
  );
});

it.effect.each(["", "in a savepoint "] as const)(
  "a transaction goes on after one read %sof it was given up",
  (where) => {
    fresh();
    return client((sql) =>
      Effect.gen(function* () {
        const sent = seen.longReads + 1;
        const read = where === "" ? long(sql, 5) : sql.withTransaction(long(sql, 5));
        const transaction = yield* sql
          .withTransaction(
            Effect.gen(function* () {
              const first = yield* count(sql);
              const gone = yield* Effect.timeoutOption(read, "50 millis");
              return [first, Option.isNone(gone), yield* count(sql)];
            }),
          )
          .pipe(SqliteClient.readOnly, Effect.forkChild);
        yield* longReadsSent(sent);
        assert.deepEqual(yield* asTimePasses(Fiber.join(transaction)), [1, true, 1]);
        assert.equal(seen.exits.length, 4);
      }),
    );
  },
);

it.effect("a read queued behind one that must finish gets its answer", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      // Twelve are set aside; the next four find no room and keep their readers, though their callers are told.
      const reads = times(4, long(sql, 50).pipe(SqliteClient.readOnly));
      yield* Effect.forEach([1, 2, 3, 4], () => giveUp(reads));
      assert.equal(seen.longAnswers, 0);
      const answers = yield* Effect.all(times(8, small(sql)), { concurrency: "unbounded" });
      assert.deepEqual(answers, times(8, 1));
      assert.isAbove(seen.longAnswers, 0);
      assert.equal(seen.most, 16);
    }),
  );
});

it.effect("a read given up between its batches of rows ends", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      const rows = sql.unsafe(
        `WITH RECURSIVE ${LONG}(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM ${LONG} WHERE i < 200000)
         SELECT i, hex(zeroblob(2000)) AS pad FROM ${LONG}`,
      );
      yield* giveUp(times(4, sql.withTransaction(rows).pipe(SqliteClient.readOnly)));
      assert.equal(yield* small(sql), 1);
      yield* Effect.promise(() => Promise.all(seen.exits.slice(0, seen.exits.length - 4)));
    }),
  );
});

it.effect("a reader set aside lets go of the write-ahead log when it is over", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      yield* giveUp(times(4, sql.withTransaction(long(sql, 12)).pipe(SqliteClient.readOnly)));
      yield* sql`INSERT INTO entries VALUES ('second')`;
      assert.equal(yield* small(sql), 2);
      yield* Effect.promise(() => Promise.all(seen.exits.slice(0, 4)));
      const [log] = yield* sql<{ busy: number; log: number }>`PRAGMA wal_checkpoint(TRUNCATE)`;
      assert.equal(log!.busy, 0);
      assert.equal(log!.log, 0);
    }),
  );
});
