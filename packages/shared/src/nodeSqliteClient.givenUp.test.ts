// aiva P62 (AIV-1009): a read that was given up lets go of its reader, and nobody else's read suffers for it.
import type * as NodeWorkerThreads from "node:worker_threads";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Scheduler from "effect/Scheduler";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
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
  onExit: () => {},
  /** Long reads that ran to their end with someone still listening to the worker. */
  longAnswers: 0,
  /** Readers started from now on never get ready. */
  silent: false,
  /** Answers to long reads wait here while set. */
  held: undefined as Array<() => void> | undefined,
  /** Which test it is: readers set aside in one may end in the next. */
  test: 0,
}));
const fresh = () =>
  Object.assign(seen, {
    exits: [],
    alive: 0,
    most: 0,
    longAnswers: 0,
    silent: false,
    held: undefined,
    test: seen.test + 1,
  });
vi.mock("node:worker_threads", async (importOriginal) => {
  const actual = await importOriginal<typeof NodeWorkerThreads>();
  class WatchedWorker extends actual.Worker {
    readonly long = new Set<number>();
    readonly answered = new Set<number>();
    constructor(...args: ConstructorParameters<typeof actual.Worker>) {
      super(
        ...((seen.silent && args[1]?.workerData?.readOnly === true
          ? ["setInterval(() => {}, 1 << 30);", args[1]]
          : args) as typeof args),
      );
      if (args[1]?.workerData?.readOnly !== true) return;
      const { test } = seen;
      seen.most = Math.max(seen.most, ++seen.alive);
      this.once("exit", () => {
        if (seen.test !== test) return;
        seen.alive--;
        seen.onExit();
      });
      seen.exits.push(new Promise((resolve) => this.once("exit", () => resolve())));
      this.on("message", (reply: { readonly id: number; readonly more?: boolean }) => {
        if (!this.long.has(reply.id) || reply.more === true) return;
        this.long.delete(reply.id);
        if (seen.test === test) seen.longAnswers++;
      });
    }
    // The client's own listener: an answer can be kept from it until a chosen moment.
    override on(event: string, listener: (...args: Array<any>) => void) {
      if (event !== "message") return super.on(event, listener);
      return super.on(event, (reply: { readonly id: number }) => {
        if (seen.held !== undefined && this.answered.has(reply.id)) {
          seen.held.push(() => listener(reply));
          seen.onLongRead();
        } else listener(reply);
      });
    }
    override postMessage(message: { readonly id: number; readonly sql?: string }) {
      super.postMessage(message);
      if (!message.sql?.includes("long_read")) return;
      this.long.add(message.id);
      this.answered.add(message.id);
      // Counted once it is being worked on: one set aside before that would be gone at once.
      const before = this.performance.eventLoopUtilization();
      const whenAtWork = () => {
        const { active } = this.performance.eventLoopUtilization(before);
        if (this.long.has(message.id) && active < 5 && this.threadId !== -1) {
          setImmediate(whenAtWork);
          return;
        }
        seen.longReads++;
        seen.onLongRead();
      };
      whenAtWork();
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
/** One reader for each slot; a read that ended in time keeps its own, so they needn't be the newest. */
const onlyFourLeft = Effect.promise(async () => {
  while (seen.alive > 4) {
    await new Promise<void>((resolve) => {
      seen.onExit = resolve;
    });
  }
});
/** Lets the clock run while `effect` does. */
const asTimePasses = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.raceFirst(effect, Effect.forever(TestClock.adjust("100 millis")));
/** One the test can hold the answer of. */
const heldRead = (sql: SqlClient.SqlClient): Effect.Effect<number, SqlError.SqlError> =>
  Effect.as(long(sql, 0.001), 1).pipe(SqliteClient.readOnly);
const heldAnswers = (n: number) =>
  Effect.callback<void>((resume) => {
    seen.onLongRead = () => {
      if ((seen.held?.length ?? 0) >= n) resume(Effect.void);
    };
    seen.onLongRead();
  });
/** It pauses after each of its steps, so that others get between them. */
const startSlowly = (read: Effect.Effect<number, SqlError.SqlError>) =>
  Effect.forkChild(
    Effect.provideService(SqliteClient.readOnly(read), Scheduler.MaxOpsBeforeYield, 1),
  );
/** Starts the reads, gives them up once a worker has them, and returns when their callers are told. */
const giveUp = Effect.fnUntraced(function* <A, E, R>(reads: ReadonlyArray<Effect.Effect<A, E, R>>) {
  const sent = seen.longReads + reads.length;
  const fibers = yield* Effect.forEach(reads, (read) => Effect.forkChild(read));
  yield* longReadsSent(sent);
  yield* asTimePasses(Fiber.interruptAll(fibers));
});
it.effect.each(["in a transaction", "in a nested one", "on its own"] as const)(
  "a long read given up %s doesn't hold its reader",
  (how) => {
    fresh();
    return client((sql) =>
      Effect.gen(function* () {
        const alone = long(sql, 30);
        const nested = Effect.andThen(count(sql), sql.withTransaction(alone));
        const read =
          how === "on its own"
            ? alone
            : sql.withTransaction(how === "in a transaction" ? alone : nested);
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

it.effect(
  "a transaction goes on with savepoints of its own after a nested read was given up",
  () => {
    fresh();
    return client((sql) =>
      Effect.gen(function* () {
        const sent = seen.longReads + 1;
        const transaction = yield* sql
          .withTransaction(
            Effect.gen(function* () {
              const before = yield* sql.withTransaction(count(sql));
              const gone = yield* Effect.timeoutOption(
                sql.withTransaction(sql.withTransaction(long(sql, 5))),
                "50 millis",
              );
              const failed = yield* Effect.flip(
                sql.withTransaction(sql`SELECT nothing FROM entries`),
              );
              const after = yield* sql.withTransaction(
                Effect.andThen(sql.withTransaction(count(sql)), count(sql)),
              );
              return [before, Option.isNone(gone), failed._tag, after];
            }),
          )
          .pipe(SqliteClient.readOnly, Effect.forkChild);
        yield* longReadsSent(sent);
        assert.deepEqual(yield* asTimePasses(Fiber.join(transaction)), [1, true, "SqlError", 1]);
        assert.equal(seen.exits.length, 4);
      }),
    );
  },
);

it.effect("a transaction that goes on behind a nested read given up can be given up too", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      const reads = times(
        4,
        sql
          .withTransaction(
            Effect.andThen(
              Effect.timeoutOption(sql.withTransaction(long(sql, 30)), "50 millis"),
              count(sql),
            ),
          )
          .pipe(SqliteClient.readOnly),
      );
      const sent = seen.longReads + 4;
      const fibers = yield* Effect.forEach(reads, (read) => Effect.forkChild(read));
      yield* longReadsSent(sent);
      yield* TestClock.adjust("1 second");
      yield* asTimePasses(Fiber.interruptAll(fibers));
      assert.equal(yield* small(sql), 1);
      assert.equal(seen.longAnswers, 0);
    }),
  );
});

it.effect("the wait for a read that ended doesn't reach the next transaction", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      const first = seen.longReads + 1;
      const read = yield* sql
        .withTransaction(long(sql, 1))
        .pipe(SqliteClient.readOnly, Effect.forkChild);
      yield* longReadsSent(first);
      // It ends by itself while the clock stands still, 0.1 s before its worker would be set aside.
      yield* Fiber.interrupt(read);
      assert.equal(seen.longAnswers, 1);
      const transaction = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* Effect.timeoutOption(long(sql, 5), "50 millis");
            yield* Effect.sleep("100 millis");
            return yield* count(sql);
          }),
        )
        .pipe(SqliteClient.readOnly, Effect.forkChild);
      yield* longReadsSent(first + 1);
      yield* TestClock.adjust("50 millis");
      assert.equal(yield* asTimePasses(Fiber.join(transaction)), 1);
      assert.equal(seen.exits.length, 4);
    }),
  );
});

// With no room to set it aside, a reader is claimed again while the read given up before still runs on it. Room comes at
// different moments between that claim and the first use of the reader: the next read pauses after each of its steps.
it.effect("a reader claimed again is not taken away", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      const gone = (n: number, millions: number) =>
        giveUp(times(n, long(sql, millions).pipe(SqliteClient.readOnly)));
      // Eleven finish for long. In each round a twelfth does for a moment, and four are held meanwhile.
      yield* gone(4, 120);
      yield* gone(4, 120);
      yield* gone(3, 120);
      for (const steps of [40, 48]) {
        const alone: Effect.Effect<number, SqlError.SqlError> = count(sql);
        for (const next of [alone, sql.withTransaction(alone)]) {
          const room = new Promise<void>((resolve) => {
            seen.onExit = resolve;
          });
          yield* gone(1, 3);
          yield* gone(4, 8);
          yield* Effect.promise(() => room);
          const fibers = yield* Effect.forEach(times(4, next), startSlowly);
          for (let step = 0; step < steps; step++) yield* Effect.yieldNow;
          yield* TestClock.adjust("100 millis");
          const answers = yield* asTimePasses(Effect.forEach(fibers, (fiber) => Fiber.join(fiber)));
          assert.deepEqual(answers, times(4, 1), `after ${steps} steps`);
          yield* Effect.all(times(4, small(sql)), { concurrency: 4 });
        }
      }
    }),
  );
});

it.effect("a BEGIN that failed doesn't leave its reader in a transaction", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      const failed = sql.unsafe("BEGIN nothing").pipe(SqliteClient.readOnly, Effect.flip);
      yield* Effect.all(times(4, failed), { concurrency: 4 });
      yield* giveUp(times(4, long(sql, 30).pipe(SqliteClient.readOnly)));
      assert.equal(yield* small(sql), 1);
      assert.equal(seen.longAnswers, 0);
    }),
  );
});

it.effect("reads that are cancelled again and again share one watch", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      for (let round = 0; round < 20; round++)
        yield* giveUp(times(4, long(sql, 0.2).pipe(SqliteClient.readOnly)));
      yield* asTimePasses(onlyFourLeft);
      assert.equal(yield* small(sql), 1);
      assert.isAtMost(seen.most, 16);
    }),
  );
});

// The answer comes in every pause of the cleanup after a read was given up, with and without a watch from an earlier one.
it.effect.each([false, true])(
  "a read that ends as it is given up leaves its reader well (watched=%s)",
  (watched) => {
    fresh();
    return client((sql) =>
      Effect.gen(function* () {
        for (let steps = 0; steps < 40; steps++) {
          if (watched) {
            const sent = seen.longReads + 1;
            const before = yield* Effect.forkChild(heldRead(sql));
            yield* longReadsSent(sent);
            yield* Fiber.interrupt(before);
          }
          seen.held = [];
          const read = yield* startSlowly(heldRead(sql));
          yield* heldAnswers(1);
          const stopping = yield* Effect.forkChild(Fiber.interrupt(read));
          for (let step = 0; step < steps; step++) yield* Effect.yieldNow;
          for (const answer of seen.held.splice(0)) answer();
          seen.held = undefined;
          yield* asTimePasses(Fiber.join(stopping));
          yield* TestClock.adjust("1 second");
          assert.deepEqual(
            yield* Effect.all(times(4, small(sql)), { concurrency: 4 }),
            times(4, 1),
          );
          assert.equal(seen.exits.length, 4, `after ${steps} steps`);
        }
      }),
    );
  },
);

it.effect(
  "a new reader that hangs is replaced, counted from its start, and the others go on",
  () => {
    fresh();
    return client((sql) =>
      Effect.gen(function* () {
        yield* giveUp([long(sql, 3).pipe(SqliteClient.readOnly)]);
        seen.silent = true;
        // Each caller gives up long before the two minutes.
        for (let caller = 0; caller < 5; caller++) {
          const fibers = yield* Effect.forEach(times(4, small(sql)), (read) =>
            Effect.forkChild(read),
          );
          yield* TestClock.adjust("20 seconds");
          yield* Fiber.interruptAll(fibers);
        }
        seen.silent = false;
        // While others are free, nobody is sent to it.
        assert.deepEqual(yield* Effect.all(times(3, small(sql)), { concurrency: 3 }), times(3, 1));
        assert.equal(seen.exits.length, 5);
        const four = yield* Effect.forkChild(Effect.all(times(4, small(sql)), { concurrency: 4 }));
        yield* TestClock.adjust("20 seconds");
        assert.deepEqual(yield* Fiber.join(four), times(4, 1));
        // Replaced by now, and all four are readers again.
        assert.deepEqual(yield* Effect.all(times(4, small(sql)), { concurrency: 4 }), times(4, 1));
        assert.equal(seen.exits.length, 6);
      }),
    );
  },
);

it.effect("a new reader that is slow to start keeps only its own slot waiting", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      yield* giveUp([long(sql, 3).pipe(SqliteClient.readOnly)]);
      seen.silent = true;
      const slow = yield* Effect.forkChild(small(sql));
      yield* Effect.yieldNow;
      yield* TestClock.adjust("30 seconds");
      // Were the readers turned off, these would wait for the writer.
      const written = yield* Deferred.make<void>();
      const answered = yield* Deferred.make<void>();
      const write = yield* sql`INSERT INTO entries VALUES ('second')`.pipe(
        Effect.andThen(Deferred.succeed(written, undefined)),
        Effect.andThen(Deferred.await(answered)),
        sql.withTransaction,
        Effect.forkChild,
      );
      yield* Deferred.await(written);
      const answers = yield* Effect.all(times(3, small(sql)), { concurrency: 3 });
      assert.deepEqual(answers, times(3, 1));
      yield* Deferred.succeed(answered, undefined);
      yield* Fiber.join(write);
      assert.equal(seen.exits.length, 5);
      yield* Fiber.interrupt(slow);
    }),
  );
});

it.effect("a read queued behind one that must finish gets its answer", () => {
  fresh();
  return client((sql) =>
    Effect.gen(function* () {
      // Twelve are set aside; the next four find no room and keep their readers, though their callers are told.
      const reads = times(4, long(sql, 30).pipe(SqliteClient.readOnly));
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
      yield* asTimePasses(onlyFourLeft);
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
