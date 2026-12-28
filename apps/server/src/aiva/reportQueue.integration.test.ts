// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P51 (AIV-991), end to end on t3's orchestrator and store: what a parent hears of its children's turns, in how many
// messages, and what comes first.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import { MessageId, RunId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

import { queuedRunsInDeliveryOrder } from "../orchestration-v2/QueuedRunOrder.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerReportQueue, makeWorld, otherAccount, refusedModel } from "./reportQueue.testkit.ts";

const settings = NodePath.join(
  NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-report-queue-")),
  "aiva.json",
);
const before = process.env.T3CODE_AIVA_SETTINGS;
beforeAll(() => {
  NodeFS.writeFileSync(settings, "{}");
  process.env.T3CODE_AIVA_SETTINGS = settings;
});
afterAll(() => {
  process.env.T3CODE_AIVA_SETTINGS = before;
  NodeFS.rmSync(NodePath.dirname(settings), { recursive: true, force: true });
});

type World = Effect.Success<ReturnType<typeof makeWorld>>;

/** A parent at work, with children whose tasks were reported before. */
const working = Effect.fn("working")(function* (name: string, titles: ReadonlyArray<string>) {
  const world = yield* makeWorld(name);
  const first = yield* world.seedRun(world.parent, 1, "completed");
  const children = yield* Effect.forEach(titles, (title) => world.child(title, first));
  const turn = yield* world.seedRun(world.parent, 2, "running");
  return { ...world, children, first, turn };
});

/** A child's turn from its message to its answer. */
const turnOf = Effect.fn("turnOf")(function* (
  world: World,
  threadId: Parameters<World["send"]>[0],
  from: Parameters<World["send"]>[1],
  answer: string,
  status: "completed" | "failed" = "completed",
) {
  const run = yield* world.send(threadId, from, `For ${answer}`);
  yield* world.play(run, "running");
  yield* world.play(run, status, answer);
  return run;
});

/** What the message of a turn says. */
const textOf = (world: World, run: Parameters<World["play"]>[0]) =>
  world
    .read(run.threadId)
    .pipe(Effect.map(({ messages }) => messages.find((row) => row.id === run.userMessageId)!.text));

const reported = (world: World, text: string) =>
  world.until(
    `the parent is told "${text}"`,
    world.waitingReports.pipe(
      Effect.map((all) => all.some(({ message }) => message.text.includes(text))),
    ),
  );

it.layer(layerReportQueue(SqlitePersistence.layerMemory), { excludeTestServices: true })(
  "a busy parent",
  (it) => {
    // AIV-1013: the turn's end and the worker that hands the message over both see that it wasn't read.
    it.effect.each(["end", "worker"] as const)(
      "gives a message its running turn didn't read one turn, when the %s sees it first",
      (first) =>
        Effect.gen(function* () {
          const world = yield* makeWorld(`unread-${first}`);
          const turn = yield* world.send(world.parent, "person", "One.");
          yield* world.play(turn, "running");
          yield* world.open(turn);
          yield* world.send(world.parent, "person", "Two.", { steer: turn.id }, "gpt-5.5");
          // Its own pick stays, whatever the session is switched to since.
          yield* world.orchestrator.dispatch({
            type: "thread.model-selection.set",
            commandId: world.commandId(),
            threadId: world.parent,
            modelSelection: turn.modelSelection,
          });
          yield* world.unread(turn, "Two.");
          if (first === "worker") {
            yield* world.closed(turn);
            yield* world.deliver;
          }
          yield* world.play(turn, "completed", "Did one.");
          const next = yield* world.nextStarted(turn);
          assert.equal(yield* textOf(world, next), "Two.");
          assert.equal(next.modelSelection.model, "gpt-5.5");
          yield* world.play(next, "running");
          yield* world.deliver;
          yield* world.play(next, "completed", "Did two.");
          yield* world.deliver;
          const { runs } = yield* world.read(world.parent);
          assert.deepEqual(
            runs.map((run) => run.userMessageId),
            [turn.userMessageId, next.userMessageId],
          );
        }),
    );

    it.effect.each(["end", "worker"] as const)(
      "keeps the place of a waiting message sent into a turn that didn't read it, when the %s sees it first",
      (first) =>
        Effect.gen(function* () {
          const world = yield* makeWorld(`place-${first}`);
          const turn = yield* world.send(world.parent, "person", "One.");
          yield* world.play(turn, "running");
          yield* world.open(turn);
          const two = yield* world.send(world.parent, "person", "Two.", "queue_after_active");
          yield* world.send(world.parent, "person", "/compact", "queue_after_active");
          yield* world.orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: world.commandId(),
            threadId: world.parent,
            queuedRunId: two.id,
            targetRunId: turn.id,
          });
          yield* world.unread(turn, "Two.");
          if (first === "worker") {
            yield* world.closed(turn);
            yield* world.deliver;
          }
          yield* world.play(turn, "completed", "Did one.");
          const next = yield* world.nextStarted(turn);
          assert.equal(yield* textOf(world, next), "Two.");
          const waiting = (yield* world.read(world.parent)).runs.filter(
            (run) => run.status === "queued",
          );
          assert.equal(waiting.length, 1);
          assert.equal(yield* textOf(world, waiting[0]!), "/compact");
        }),
    );

    it.effect.each(["unread", "read"] as const)(
      "loses no message that didn't reach a stopped turn, though its agent has it as %s",
      (as) =>
        Effect.gen(function* () {
          const world = yield* makeWorld(`stopped-${as}`);
          const turn = yield* world.send(world.parent, "person", "One.");
          yield* world.play(turn, "running");
          yield* world.open(turn);
          yield* world.send(world.parent, "person", "Two.", { steer: turn.id });
          if (as === "unread") yield* world.unread(turn, "Two.");
          yield* world.stopped(turn);
          yield* world.play(turn, "completed", "Did one.");
          yield* world.deliver;
          const now = world.read(world.parent);
          // One the Stop reached doesn't run, and the session says so.
          if (as === "unread") {
            yield* world.until(
              "it says so",
              now.pipe(
                Effect.map(({ turnItems }) =>
                  turnItems.some(
                    (item) =>
                      item.type === "system_notice" && item.message.includes('needed: "Two."'),
                  ),
                ),
              ),
            );
            yield* world.deliver;
            assert.equal((yield* now).runs.length, 1);
          } else assert.equal(yield* textOf(world, yield* world.nextStarted(turn)), "Two.");
        }),
    );

    // AIV-1014: the start wrote the turn back as it had read it, and wiped a report noted on it since.
    it.effect("is told of a child that ended while its own turn failed to start", () =>
      Effect.gen(function* () {
        const world = yield* working("start-failed", ["ann"]);
        const { threadId } = world.children[0]!;
        yield* world.play(world.turn, "completed", "Done.");
        const turn = yield* world.send(world.parent, "person", "Go on.");
        // It starts again, as after a restart of t3: a report was noted on it and read before.
        yield* world.write([
          {
            type: "run.updated" as const,
            threadId: world.parent,
            runId: turn.id,
            occurredAt: turn.requestedAt,
            payload: {
              ...turn,
              delegatedCompletion: { disposition: "open", nextGeneration: 2, delivery: null },
            },
          },
        ]);
        const task = yield* world.send(threadId, "parent", "Look at it.");
        yield* world.play(task, "running");
        yield* world.drop(threadId, "provider-turn.start");
        const turnNow = world
          .read(world.parent)
          .pipe(Effect.map(({ runs }) => runs.find((run) => run.id === turn.id)!));
        // Ann's is noted on the turn after the start read it, and goes into the queue after the start's write.
        yield* world.holdReportsFor(
          world.until(
            "the start failed",
            turnNow.pipe(Effect.map(({ status }) => status === "failed")),
          ),
        );
        yield* world.during(
          Effect.gen(function* () {
            yield* world.play(task, "completed", "Ann looked at it.");
            yield* world.until(
              "Ann's report is noted",
              turnNow.pipe(Effect.map((run) => run.delegatedCompletion?.delivery != null)),
            );
          }),
        );
        yield* world.work;
        assert.isTrue(yield* world.happened);
        assert.equal((yield* turnNow).status, "failed");
        const told = yield* world.nextStarted(turn);
        assert.include(yield* textOf(world, told), "Ann looked at it.");
      }),
    );

    it.effect("isn't told of a child's turn for mail from others, and is of every other one", () =>
      Effect.gen(function* () {
        const world = yield* working("quiet", ["ann", "bob"]);
        const [ann, bob] = world.children;
        yield* turnOf(world, ann!.threadId, "quiet", "Read Bob's mail.");
        yield* turnOf(world, bob!.threadId, "quiet", "Read Ann's mail.");
        assert.lengthOf((yield* world.read(world.parent)).subagents, 2);
        // The parent's own request, a wake for CI or its mail, and a person writing to the child.
        for (const from of ["parent", "mail", "person"] as const) {
          yield* turnOf(world, ann!.threadId, from, `Done for ${from}.`);
          yield* reported(world, `Done for ${from}.`);
        }
        const [report, ...more] = yield* world.waitingReports;
        assert.lengthOf(more, 0);
        assert.notInclude(report!.message.text, "Read Bob's mail.");
        assert.notInclude(report!.message.text, "Read Ann's mail.");
      }),
    );

    it.effect("is told of a turn for others' mail once the parent or a person writes into it", () =>
      Effect.gen(function* () {
        const world = yield* working("steered", ["ann", "bob", "cyd"]);
        for (const [index, { from, parked }] of [
          { from: "parent", parked: false },
          { from: "person", parked: false },
          { from: "mail", parked: true },
        ].entries()) {
          const child = world.children[index]!;
          const run = yield* world.send(child.threadId, "quiet", "You have mail.");
          yield* world.play(run, "running");
          yield* world.steer(run, from as "parent", `And do this ${index}.`, parked);
          yield* world.play(run, "completed", `Did it for the ${from}.`);
          yield* reported(world, `Did it for the ${from}.`);
        }
      }),
    );

    it.effect(
      "gets one result, under one task, of a message a quiet turn ended without taking",
      () =>
        Effect.gen(function* () {
          const world = yield* working("race", ["ann", "bob", "cyd", "dan"]);
          for (const [index, { how, ends }] of [
            { how: "written", ends: "before t3 commits it" },
            { how: "written", ends: "before the provider has it" },
            { how: "queued", ends: "before t3 commits it" },
            { how: "queued", ends: "before the provider has it" },
          ].entries()) {
            const { threadId } = world.children[index]!;
            const before = (yield* world.read(world.parent)).subagents.length;
            const quiet = yield* world.send(threadId, "quiet", "You have mail.");
            yield* world.play(quiet, "running");
            yield* world.open(quiet);
            const queued =
              how === "queued"
                ? // Another model has t3 look at the provider as it moves the message into the turn.
                  yield* world.send(
                    threadId,
                    "person",
                    `Do ${index}.`,
                    "queue_after_active",
                    "gpt-5.4-mini",
                  )
                : undefined;
            const end = world.play(quiet, "completed", `Answered the mail ${index}.`);
            if (ends === "before t3 commits it") yield* world.during(end);
            if (queued === undefined)
              yield* world.send(threadId, "parent", `Do ${index}.`, { steer: quiet.id });
            else
              yield* world.orchestrator.dispatch({
                type: "queued-message.promote-to-steer",
                commandId: world.commandId(),
                threadId,
                queuedRunId: queued.id,
                targetRunId: quiet.id,
              });
            assert.isTrue(yield* world.happened);
            assert.equal(
              (yield* world.read(threadId)).messages.find((row) => row.text === `Do ${index}.`)
                ?.runId,
              quiet.id,
            );
            if (ends === "before the provider has it") yield* end;
            // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- t3 must do nothing about the ended turn yet; no event marks that.
            yield* Effect.sleep("300 millis");
            yield* world.deliver;
            // The provider had ended that turn: t3 sent the message again, as a turn of its own.
            const { runs, messages } = yield* world.read(threadId);
            const again = runs.find(
              (run) =>
                run.id === messages.find((row) => row.text === `Do ${index}.`)?.runId &&
                run.id !== quiet.id,
            );
            assert.isDefined(again, `${how}, ends ${ends}`);
            yield* world.play(again!, "running");
            yield* world.play(again!, "completed", `Did ${index}.`);
            yield* reported(world, `Did ${index}.`);
            const { subagents } = yield* world.read(world.parent);
            assert.lengthOf(subagents, before + 1, `${how}, ends ${ends}`);
            assert.notInclude(
              subagents.map((task) => task.result).join(),
              `Answered the mail ${index}.`,
            );
          }
        }),
    );

    it.effect("sees a quiet turn that was given a task wait, as any task's", () =>
      Effect.gen(function* () {
        const world = yield* working("waiting", ["ann"]);
        const run = yield* world.send(world.children[0]!.threadId, "quiet", "You have mail.");
        yield* world.play(run, "running");
        yield* world.steer(run, "parent", "And do this.");
        yield* world.play(run, "waiting", "Done, soon.");
        yield* world.until(
          "the task waits",
          world
            .read(world.parent)
            .pipe(Effect.map((parent) => parent.subagents.at(-1)?.status === "waiting")),
        );
      }),
    );

    it.effect("isn't told of a wake Aiva took back, and is of a request a person removed", () =>
      Effect.gen(function* () {
        const world = yield* working("withdrawn", ["ann"]);
        const child = world.children[0]!.threadId;
        const busy = yield* world.send(child, "quiet", "You have mail.");
        yield* world.play(busy, "running");
        const wake = yield* world.send(child, "mail", "CI passed.", "queue_after_active");
        const asked = yield* world.send(child, "parent", "Do more.", "queue_after_active");
        assert.equal(wake.status, "queued");
        for (const run of [wake, asked]) yield* world.cancel(run);
        yield* reported(world, asked.delegatedTaskId!);
        const tasks = (yield* world.read(world.parent)).subagents;
        assert.equal(
          tasks.find((task) => task.id === wake.delegatedTaskId)?.completionDelivery?.state,
          "disposed",
        );
        const reports = yield* world.waitingReports;
        assert.lengthOf(reports, 1);
        assert.notInclude(reports[0]!.message.text, wake.delegatedTaskId!);
      }),
    );

    it.effect(
      "has one report waiting, with every child's newest result, however many turns it took",
      () =>
        Effect.gen(function* () {
          const world = yield* working("one", ["ann", "bob", "cyd"]);
          const [ann, bob, cyd] = world.children;
          // Asked in one turn and answered in the next, which asks for more: t3 keeps a report for each turn.
          const early = [
            {
              run: yield* world.send(ann!.threadId, "parent", "Go on."),
              says: "Ann's first answer. It has more.",
            },
            {
              run: yield* world.send(bob!.threadId, "parent", "Go on."),
              says: "Bob broke. The disk is full.",
            },
          ];
          yield* world.play(world.turn, "completed", "Asked.");
          yield* world.seedRun(world.parent, 3, "running");
          yield* turnOf(world, cyd!.threadId, "parent", "Cyd is done.");
          yield* reported(world, "Cyd is done.");
          for (const { run, says } of early) {
            yield* world.play(run, "running");
            yield* world.play(run, says.startsWith("Bob") ? "failed" : "completed", says);
            yield* reported(world, says);
          }
          yield* turnOf(world, ann!.threadId, "mail", "Ann is stuck. Which colour do you want?");
          yield* reported(world, "Ann is stuck.");
          yield* turnOf(world, ann!.threadId, "mail", "Ann is done.");
          yield* turnOf(world, bob!.threadId, "mail", "Bob is done.");
          yield* reported(world, "Bob is done.");
          yield* reported(world, "Ann is done.");
          const reports = yield* world.waitingReports;
          assert.lengthOf(reports, 1);
          const { text } = reports[0]!.message;
          for (const newest of ["Ann is done.", "Bob is done.", "Cyd is done."])
            assert.include(text, newest);
          assert.include(text, "[failed]: Bob broke.");
          assert.include(text, "Ann is stuck.");
          assert.notInclude(text, "It has more.");
        }),
    );

    it.effect("takes a person's messages before the reports that wait, in their order", () =>
      Effect.gen(function* () {
        const world = yield* working("person", ["ann", "bob"]);
        yield* turnOf(world, world.children[0]!.threadId, "parent", "Ann is done.");
        yield* reported(world, "Ann is done.");
        const ci = yield* world.send(world.parent, "mail", "CI passed.", "queue_after_active");
        const one = yield* world.send(world.parent, "person", "First.", "queue_after_active");
        const two = yield* world.send(world.parent, "person", "Second.", "queue_after_active");
        yield* turnOf(world, world.children[1]!.threadId, "parent", "Bob is done.");
        yield* reported(world, "Bob is done.");
        const report = (yield* world.waitingReports)[0]!.run.id;
        // Before the report is where a person's message is already.
        yield* world.orchestrator.dispatch({
          type: "queued-run.reorder",
          commandId: world.commandId(),
          threadId: world.parent,
          runId: one.id,
          beforeRunId: report,
        });
        const started: Array<RunId> = [];
        let turn = world.turn;
        for (let index = 0; index < 4; index += 1) {
          yield* world.play(turn, "completed", "Next.");
          const next = yield* world.nextStarted(turn);
          started.push(next.id);
          turn = next;
        }
        assert.deepEqual(started.slice(0, 2), [two.id, one.id]);
        assert.sameMembers(started.slice(2), [report, ci.id]);
      }),
    );

    it.effect.each(["the last one", "the one before", "an earlier turn's", "none"] as const)(
      "takes a person's messages into a turn that starts if they name one of it (%s)",
      (named) =>
        Effect.gen(function* () {
          const world = yield* working(`joins-${named.replaceAll(/\W/g, "-")}`, []);
          yield* world.play(world.turn, "completed", "Done.");
          const turn = yield* world.send(world.parent, "person", "One.");
          assert.equal(turn.status, "starting");
          const write = (text: string, before: MessageId) => {
            const joinsTurnOf = {
              "the last one": before,
              "the one before": turn.userMessageId,
              "an earlier turn's": world.turn.userMessageId,
              none: undefined,
            }[named];
            const messageId = MessageId.make(`message:${world.parent}:${text}`);
            return world.orchestrator
              .dispatch({
                type: "message.dispatch",
                commandId: world.commandId(),
                threadId: world.parent,
                messageId,
                text,
                attachments: [],
                deliveryIntent: "auto",
                ...(joinsTurnOf === undefined ? {} : { joinsTurnOf }),
                dispatchMode: { type: "start_immediately" },
                createdBy: "user",
                creationSource: "web",
              })
              .pipe(Effect.as(messageId));
          };
          const two = yield* write("Two.", turn.userMessageId);
          const three = yield* write("Three.", two);
          const compact = yield* write("/compact", three);
          const runOf = (id: MessageId) =>
            world
              .read(world.parent)
              .pipe(Effect.map(({ messages }) => messages.find((row) => row.id === id)?.runId));
          assert.notEqual(yield* runOf(two), turn.id);
          yield* world.play(turn, "running");
          yield* world.open(turn);
          // The next one goes straight into the turn that runs now.
          const four = yield* write("Four.", compact);
          yield* world.until(
            "the fourth is in",
            runOf(four).pipe(Effect.map((id) => id === turn.id)),
          );
          assert.notEqual(yield* runOf(compact), turn.id);
          const written = (yield* world.read(world.parent)).turnItems
            .filter((item) => item.type === "user_message" && item.runId === turn.id)
            .toSorted((x, y) => x.ordinal - y.ordinal)
            .map((item) => (item.type === "user_message" ? item.text : ""));
          assert.deepEqual(
            written,
            named === "the last one" || named === "the one before"
              ? ["One.", "Two.", "Three.", "Four."]
              : ["One.", "Four."],
          );
        }),
    );

    it.effect.each(["its agent would start again for it", "it picks a model"] as const)(
      "has a message that asked to join a starting turn wait for its own when %s",
      (why) =>
        Effect.gen(function* () {
          const world = yield* working(`waits-${why.replaceAll(/\W/g, "-")}`, []);
          yield* world.play(world.turn, "completed", "Done.");
          const turn = yield* world.send(world.parent, "person", "One.");
          if (why === "its agent would start again for it") yield* world.onlyRestarts;
          yield* world.orchestrator.dispatch({
            type: "message.dispatch",
            commandId: world.commandId(),
            threadId: world.parent,
            messageId: MessageId.make(`message:${world.parent}:two`),
            text: "Two.",
            attachments: [],
            deliveryIntent: "auto",
            joinsTurnOf: turn.userMessageId,
            ...(why === "it picks a model"
              ? { modelSelection: { ...turn.modelSelection, model: "gpt-5.5" } }
              : {}),
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* world.play(turn, "running");
          yield* world.open(turn);
          yield* world.deliver;
          const { attempts, runs } = yield* world.read(world.parent);
          assert.equal(runs.find((run) => run.id === turn.id)?.status, "running");
          assert.equal(attempts.filter((attempt) => attempt.runId === turn.id).length, 1);
          yield* world.play(turn, "completed", "Did one.");
          assert.equal(yield* textOf(world, yield* world.nextStarted(turn)), "Two.");
        }),
    );

    it.effect("has a person's messages in the order they sent them, however fast", () =>
      Effect.gen(function* () {
        const world = yield* makeWorld("fast");
        const run = yield* world.send(world.parent, "person", "One.");
        const write = (text: string) => world.send(world.parent, "person", text, { steer: run.id });
        yield* world.play(run, "running");
        // Two wait for the provider's turn. It opens while t3 is busy with the thread, the next one in line.
        yield* write("Two.");
        const three = yield* write("Three.");
        const gate = yield* Deferred.make<void>();
        yield* world.during(Deferred.await(gate));
        const busy = yield* Effect.forkChild(
          world.orchestrator.dispatch({
            type: "queued-message.promote-to-steer",
            commandId: world.commandId(),
            threadId: world.parent,
            queuedRunId: three.id,
            targetRunId: run.id,
          }),
        );
        yield* world.until("t3 is busy with the thread", world.happened);
        const fourth = yield* Effect.forkChild(write("Four."));
        let looks = 0;
        yield* world.until(
          "the fourth is in line",
          Effect.sync(() => (looks += 1) > 8),
        );
        yield* world.open(run);
        yield* Deferred.succeed(gate, undefined);
        yield* Effect.all([Fiber.join(busy), Fiber.join(fourth)]);
        const written = world.read(world.parent).pipe(
          Effect.map(({ turnItems }) =>
            turnItems
              .filter((item) => item.type === "user_message" && item.runId === run.id)
              .toSorted((a, b) => a.ordinal - b.ordinal)
              .map((item) => (item.type === "user_message" ? item.text : "")),
          ),
        );
        yield* world.until(
          "they are all in the turn",
          written.pipe(Effect.map((all) => all.length === 4)),
        );
        assert.deepEqual(yield* written, ["One.", "Two.", "Three.", "Four."]);
      }),
    );

    it.effect("takes a person's messages though it refused one of theirs", () =>
      Effect.gen(function* () {
        const world = yield* makeWorld("refused");
        const turn = yield* world.send(world.parent, "person", "One.");
        yield* world.play(turn, "running");
        const write = (text: string, model?: string) =>
          world.send(world.parent, "person", text, { steer: turn.id }, model);
        const refused = yield* write("Two.", refusedModel);
        yield* write("Three.");
        yield* world.open(turn);
        const isIn = (text: string) =>
          world
            .read(world.parent)
            .pipe(
              Effect.map(({ messages }) =>
                messages.some((row) => row.text === text && row.runId === turn.id),
              ),
            );
        yield* world.until("the third is in the turn", isIn("Three."));
        yield* write("Four.");
        assert.isTrue(yield* isIn("Four."));
        const { runs } = yield* world.read(world.parent);
        assert.deepEqual(
          runs.filter((run) => run.status === "queued").map((run) => run.id),
          [refused.id],
        );
      }),
    );

    it.effect("keeps a person's message with their others when it's moved before a report", () =>
      Effect.gen(function* () {
        const world = yield* working("moved", ["ann"]);
        yield* turnOf(world, world.children[0]!.threadId, "parent", "Ann is done.");
        yield* reported(world, "Ann is done.");
        const queue = (from: "person" | "agent", text: string) =>
          world.send(world.parent, from, text, "queue_after_active");
        const one = yield* queue("person", "One.");
        const two = yield* queue("person", "Two.");
        const agent = yield* queue("agent", "From an agent.");
        const report = (yield* world.waitingReports)[0]!.run.id;
        const order = world
          .read(world.parent)
          .pipe(
            Effect.map((parent) => queuedRunsInDeliveryOrder(parent).map((run) => String(run.id))),
          );
        assert.deepEqual(yield* order, [one.id, two.id, report, agent.id]);
        for (const [moving, expected] of [
          [one, [two.id, one.id, report, agent.id]],
          // The last of theirs is there already.
          [one, [two.id, one.id, report, agent.id]],
        ] as const) {
          yield* world.orchestrator.dispatch({
            type: "queued-run.reorder",
            commandId: world.commandId(),
            threadId: world.parent,
            runId: moving.id,
            beforeRunId: report,
          });
          assert.deepEqual(yield* order, [...expected]);
        }
      }),
    );

    it.effect("gets a result that comes while it reads a report in the next one", () =>
      Effect.gen(function* () {
        const world = yield* working("during", ["ann", "bob", "cyd"]);
        const [ann, bob, cyd] = world.children;
        yield* turnOf(world, ann!.threadId, "parent", "Ann is done.");
        yield* reported(world, "Ann is done.");
        const slow = yield* world.send(bob!.threadId, "parent", "Take your time.");
        yield* world.play(slow, "running");
        yield* world.play(world.turn, "completed", "Over to the report.");
        const reading = yield* world.nextStarted(world.turn);
        yield* world.play(reading, "running");
        yield* turnOf(world, cyd!.threadId, "mail", "Cyd is done.");
        yield* reported(world, "Cyd is done.");
        yield* world.play(slow, "completed", "Bob is done.");
        const parentTasks = world.read(world.parent).pipe(Effect.map((parent) => parent.subagents));
        yield* world.until(
          "Bob's result is in",
          parentTasks.pipe(Effect.map((all) => all.some((task) => task.result === "Bob is done."))),
        );
        // Bob's result belongs to the turn whose report is being read: it goes with what waits after that.
        yield* world.play(reading, "completed", "Read.");
        const heard: Array<string> = [];
        let last = reading;
        for (
          let turns = 0;
          heard.join().split("Bob is done.").length < 2 && turns < 3;
          turns += 1
        ) {
          last = yield* world.nextStarted(last);
          const { messages } = yield* world.read(world.parent);
          heard.push(messages.find((row) => row.id === last.userMessageId)!.text);
          yield* world.play(last, "running");
          yield* world.play(last, "completed", "Read too.");
        }
        assert.include(heard.join(), "Cyd is done.");
        assert.notInclude(heard.join(), "Ann is done.");
        yield* world.until(
          "every result is delivered",
          parentTasks.pipe(
            Effect.map((all) =>
              all.every((task) => task.completionDelivery?.state === "delivered"),
            ),
          ),
        );
        assert.lengthOf(yield* world.waitingReports, 0);
        assert.lengthOf(heard, 1);
      }),
    );

    it.effect("is told a result once, though the report it reads is sent again", () =>
      Effect.gen(function* () {
        const world = yield* working("told-once", ["ann", "bob"]);
        const [ann, bob] = world.children;
        yield* turnOf(world, ann!.threadId, "parent", "Ann is done.");
        yield* reported(world, "Ann is done.");
        yield* world.play(world.turn, "completed", "Over to the report.");
        const reading = yield* world.nextStarted(world.turn);
        yield* world.play(reading, "running");
        yield* turnOf(world, bob!.threadId, "parent", "Bob is done.");
        yield* reported(world, "Bob is done.");
        // Ann's report was first written into the turn before, which ended. T3 gave it this turn, and now the
        // worker, which had yet to hear that the turn didn't take it, sends it as well.
        const before = yield* world.read(world.parent);
        const report = before.messages.find((row) => row.id === reading.userMessageId)!;
        yield* world.orchestrator.dispatch({
          type: "message.dispatch",
          commandId: world.commandId(),
          threadId: world.parent,
          messageId: report.id,
          text: report.text,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: report.createdBy,
          creationSource: report.creationSource,
          delegatedCompletion: report.delegatedCompletion!,
        });
        const waiting = yield* world.waitingReports;
        assert.lengthOf(waiting, 1);
        assert.include(waiting[0]!.message.text, "Bob is done.");
        assert.notInclude(waiting[0]!.message.text, "Ann is done.");
        assert.lengthOf((yield* world.read(world.parent)).runs, before.runs.length);
        yield* world.play(reading, "completed", "Read.");
        yield* world.play(yield* world.nextStarted(reading), "running");
        const { subagents } = yield* world.read(world.parent);
        assert.deepEqual(
          subagents.filter((task) => task.result === "Ann is done.").map((task) => task.runId),
          [world.turn.id],
        );
      }),
    );

    it.effect("wakes for the report that waited behind a turn that failed", () =>
      Effect.gen(function* () {
        const world = yield* working("held", ["ann", "bob"]);
        const [ann, bob] = world.children;
        const slow = yield* world.send(bob!.threadId, "parent", "Take your time.");
        yield* world.play(slow, "running");
        yield* world.play(world.turn, "completed", "Asked Bob.");
        const turn = yield* world.seedRun(world.parent, 3, "running");
        yield* turnOf(world, ann!.threadId, "parent", "Ann is done.");
        yield* reported(world, "Ann is done.");
        // No child works for it any more but Bob, who has nothing to say yet.
        yield* world.play(turn, "failed", undefined, "provider");
        const anns = yield* world.nextStarted(turn);
        assert.include(yield* textOf(world, anns), "Ann is done.");
        yield* world.play(anns, "running");
        yield* world.play(anns, "failed", undefined, "provider");
        yield* world.play(slow, "completed", "Bob is done.");
        assert.include(yield* textOf(world, yield* world.nextStarted(anns)), "Bob is done.");
      }),
    );

    it.effect(
      "wakes for a held report once another child's result joins it, and not in between",
      () =>
        Effect.gen(function* () {
          const world = yield* working("joined", ["ann", "bob", "cyd"]);
          const [ann, bob, cyd] = world.children;
          // Bob and Cyd are asked in one turn, so t3 has one report for both.
          const asked = yield* Effect.forEach([bob!, cyd!], ({ threadId }) =>
            world.send(threadId, "parent", "Take your time."),
          );
          for (const run of asked) yield* world.play(run, "running");
          yield* world.play(world.turn, "completed", "Asked them.");
          const turn = yield* world.send(world.parent, "person", "Go on.");
          yield* world.play(turn, "running");
          const anns = yield* world.send(ann!.threadId, "parent", "And you.");
          yield* world.play(anns, "running");
          yield* world.play(asked[0]!, "completed", "Bob is done.");
          yield* reported(world, "Bob is done.");
          const person = yield* world.send(world.parent, "person", "Hello.", "queue_after_active");
          yield* world.open(turn);
          yield* world.restart;
          assert.isTrue((yield* world.waitingReports)[0]?.run.queueHeld);
          // The turn for Ann's report fails as well, with nothing new since it started.
          yield* world.play(anns, "completed", "Ann is done.");
          const reading = yield* world.nextStarted(turn);
          assert.include(yield* textOf(world, reading), "Ann is done.");
          yield* world.play(reading, "running");
          yield* world.play(reading, "failed", undefined, "provider");
          yield* world.play(asked[1]!, "completed", "Cyd is done.");
          const text = yield* textOf(world, yield* world.nextStarted(reading));
          assert.include(text, "Bob is done.");
          assert.include(text, "Cyd is done.");
          // A person's message still waits for a turn that goes well.
          const { runs } = yield* world.read(world.parent);
          assert.isTrue(runs.find((run) => run.id === person.id)?.queueHeld);
        }),
    );

    it.effect("wakes for a report when a restart holds another", () =>
      Effect.gen(function* () {
        const world = yield* working("restart", ["ann", "bob"]);
        const [ann, bob] = world.children;
        const slow = yield* world.send(bob!.threadId, "parent", "Take your time.");
        yield* world.play(slow, "running");
        yield* world.play(world.turn, "completed", "Asked Bob.");
        const turn = yield* world.send(world.parent, "person", "Go on.");
        yield* world.play(turn, "running");
        yield* turnOf(world, ann!.threadId, "parent", "Ann is done.");
        yield* reported(world, "Ann is done.");
        yield* world.open(turn);
        yield* world.restart;
        const [held] = yield* world.waitingReports;
        assert.isTrue(held?.run.queueHeld);
        yield* world.play(slow, "completed", "Bob is done.");
        const heard: Array<string> = [];
        let last = turn;
        for (let turns = 0; turns < 2; turns += 1) {
          last = yield* world.nextStarted(last);
          const { messages } = yield* world.read(world.parent);
          heard.push(messages.find((row) => row.id === last.userMessageId)!.text);
          yield* world.play(last, "running");
          yield* world.play(last, "completed", "Read.");
        }
        assert.include(heard[0], "Bob is done.");
        assert.include(heard[1], "Ann is done.");
      }),
    );

    it.effect(
      "takes a held message of a person's once a report's turn went well, unless they pressed Stop since",
      () =>
        Effect.gen(function* () {
          for (const stop of ["never", "before", "since"] as const) {
            const world = yield* working(`stop-${stop}`, ["ann", "bob"]);
            const [ann, bob] = world.children;
            const slow = yield* world.send(bob!.threadId, "parent", "Take your time.");
            yield* world.play(slow, "running");
            yield* world.play(world.turn, "completed", "Asked Bob.");
            const turn = yield* world.seedRun(world.parent, 3, "running");
            yield* turnOf(world, ann!.threadId, "parent", "Ann is done.");
            yield* reported(world, "Ann is done.");
            if (stop === "before") yield* world.stopped(turn);
            const person = yield* world.send(
              world.parent,
              "person",
              "Hello.",
              "queue_after_active",
            );
            if (stop === "since") yield* world.stopped(turn);
            yield* world.play(turn, "failed", undefined, "provider");
            // After a Stop, Ann's report doesn't wake it; Bob's is a new one.
            if (stop === "since") yield* world.play(slow, "completed", "Bob is done.");
            const report = yield* world.nextStarted(turn);
            assert.include(
              yield* textOf(world, report),
              stop === "since" ? "Bob is done." : "Ann is done.",
            );
            yield* world.play(report, "running");
            yield* world.play(report, "completed", "Read.");
            const next = yield* world.nextStarted(report);
            assert.equal(next.id === person.id, stop !== "since", `Stop ${stop}`);
          }
        }),
    );

    it.effect(
      "wakes for a person's message first as a result joins a held report, unless they pressed Stop",
      () =>
        Effect.gen(function* () {
          for (const stop of [false, true]) {
            const world = yield* working(`person-first-${stop}`, ["ann", "bob", "cyd"]);
            const [ann, bob, cyd] = world.children;
            const ask = (child: typeof ann) =>
              world
                .send(child!.threadId, "parent", "Take your time.")
                .pipe(Effect.tap((run) => world.play(run, "running")));
            const cyds = yield* ask(cyd);
            yield* world.play(world.turn, "completed", "Asked Cyd.");
            const turn = yield* world.send(world.parent, "person", "Go on.");
            yield* world.play(turn, "running");
            // Asked in one turn, so t3 has one report for both.
            const anns = yield* ask(ann);
            const bobs = yield* ask(bob);
            const queue = (from: "mail" | "person", text: string) =>
              world.send(world.parent, from, text, "queue_after_active");
            const mail = yield* queue("mail", "You have mail.");
            yield* world.play(anns, "completed", "Ann is done.");
            yield* reported(world, "Ann is done.");
            const person = yield* queue("person", "Hello.");
            let ended = turn;
            if (stop) {
              yield* world.stopped(turn);
              yield* world.play(turn, "failed", undefined, "provider");
              // Since the Stop only another report's turn has run, and it went well.
              yield* world.play(cyds, "completed", "Cyd is done.");
              ended = yield* world.nextStarted(turn);
              yield* world.play(ended, "running");
            }
            yield* world.play(ended, "completed", "Went on.");
            const next = yield* world.nextStarted(ended);
            assert.equal(next.id, stop ? mail.id : person.id);
            // t3 goes down as that turn starts. As it's up again, Aiva takes back its wake for the mail,
            // and Bob is done, before t3 takes up the queue.
            yield* world.recover;
            if (stop) yield* world.play(next, "cancelled");
            const held = world
              .read(world.parent)
              .pipe(
                Effect.map(({ runs }) =>
                  runs.filter((run) => run.queueHeld === true).map((run) => run.id),
                ),
              );
            assert.lengthOf(yield* held, stop ? 2 : 3);
            yield* world.play(bobs, "completed", "Bob is done.");
            const first = yield* world.nextStarted(ended);
            if (stop) assert.include(yield* textOf(world, first), "Bob is done.");
            else assert.equal(first.id, person.id);
            assert.deepEqual(yield* held, stop ? [person.id] : []);
          }
        }),
    );

    it.effect.each(["read all", "left something unread", "was stopped"] as const)(
      "takes a person's held messages before a result that finds it idle, if the last turn %s",
      (last) =>
        Effect.gen(function* () {
          const world = yield* working(`idle-${last.replaceAll(" ", "-")}`, ["ann"]);
          const anns = yield* world.send(world.children[0]!.threadId, "parent", "Take your time.");
          yield* world.play(anns, "running");
          yield* world.play(world.turn, "completed", "Asked Ann.");
          const turn = yield* world.send(world.parent, "person", "Go on.");
          yield* world.play(turn, "running");
          if (last === "left something unread") yield* world.steer(turn, "person", "And this.");
          const person = yield* world.send(world.parent, "person", "Hello.", "queue_after_active");
          if (last === "was stopped") {
            yield* world.stopped(turn);
            yield* world.play(turn, "failed", undefined, "provider");
          } else {
            yield* world.play(turn, "completed", "Went on.");
            assert.equal((yield* world.nextStarted(turn)).id, person.id);
            // t3 goes down as that turn starts, and Ann is done before it takes up the queue again.
            yield* world.recover;
            if (last === "left something unread") yield* world.unread(turn, "And this.");
          }
          const isHeld = world
            .read(world.parent)
            .pipe(Effect.map(({ runs }) => runs.find((run) => run.id === person.id)!.queueHeld));
          assert.isTrue(yield* isHeld);
          yield* world.play(anns, "completed", "Ann is done.");
          const order = {
            "read all": ["Hello.", "Ann is done."],
            "left something unread": ["And this.", "Hello.", "Ann is done."],
            "was stopped": ["Ann is done."],
          }[last];
          let at = turn;
          for (const text of order) {
            at = yield* world.nextStarted(at);
            assert.include(yield* textOf(world, at), text);
            // What a person's Stop holds stays so while the report starts.
            if (last === "was stopped") assert.isTrue(yield* isHeld);
            yield* world.play(at, "running");
            yield* world.play(at, "completed", "Read.");
          }
        }),
    );

    it.effect(
      "passes over a person's message for an agent that is switched off, until it's on again",
      () =>
        Effect.gen(function* () {
          const world = yield* working("switched-off", ["ann"]);
          const queue = (text: string, account: string | typeof otherAccount) =>
            world.send(world.parent, "person", text, "queue_after_active", account);
          const there = yield* queue("On the other one.", otherAccount);
          const here = yield* queue("Here.", "gpt-5.4");
          yield* turnOf(world, world.children[0]!.threadId, "parent", "Ann is done.");
          yield* reported(world, "Ann is done.");
          yield* world.switchAgent(otherAccount, false);
          const goOn = Effect.fnUntraced(function* (turn: typeof there) {
            yield* world.play(turn, "completed", "Done.");
            const next = yield* world.nextStarted(turn);
            yield* world.play(next, "running");
            return next;
          });
          const first = yield* goOn(world.turn);
          assert.equal(first.id, here.id);
          const report = yield* goOn(first);
          assert.include(yield* textOf(world, report), "Ann is done.");
          yield* world.switchAgent(otherAccount, true);
          assert.equal((yield* goOn(report)).id, there.id);
        }),
    );

    it.effect(
      "wakes behind a message for an agent that is switched off, though its turn failed",
      () =>
        Effect.gen(function* () {
          const world = yield* working("off-then-failed", []);
          const queue = (text: string, account?: typeof otherAccount) =>
            world.send(world.parent, "person", text, "queue_after_active", account);
          const there = yield* queue("On the other one.", otherAccount);
          const here = yield* queue("Here.");
          const wake = yield* world.wake(world.parent);
          yield* world.switchAgent(otherAccount, false);
          yield* world.play(world.turn, "failed", undefined, "provider");
          assert.equal((yield* world.nextStarted(world.turn)).id, wake.id);
          const { runs } = yield* world.read(world.parent);
          for (const { id } of [there, here])
            assert.isTrue(runs.find((run) => run.id === id)?.queueHeld);
        }),
    );

    it.effect("passes over a message for an agent that is switched off and out of usage", () =>
      Effect.gen(function* () {
        const world = yield* working("off-and-out", []);
        yield* world.play(world.turn, "completed", "Done.");
        const limited = yield* world.seedRun(world.parent, 3, "running", otherAccount);
        yield* world.send(
          world.parent,
          "person",
          "On the other one.",
          "queue_after_active",
          otherAccount,
        );
        const here = yield* world.send(
          world.parent,
          "person",
          "Here.",
          "queue_after_active",
          "gpt-5.4",
        );
        yield* world.switchAgent(otherAccount, false);
        yield* world.play(limited, "failed", undefined, "limit");
        assert.equal((yield* world.nextStarted(limited)).id, here.id);
      }),
    );

    it.effect("starts nothing by itself after a Stop, whatever agent is switched off", () =>
      Effect.gen(function* () {
        const world = yield* working("off-and-stopped", []);
        yield* world.send(
          world.parent,
          "person",
          "On the other one.",
          "queue_after_active",
          otherAccount,
        );
        yield* world.send(world.parent, "person", "Here.", "queue_after_active");
        yield* world.switchAgent(otherAccount, false);
        yield* world.play(world.turn, "completed", "Done.");
        const turn = yield* world.nextStarted(world.turn);
        yield* world.play(turn, "running");
        yield* world.stopped(turn);
        // The turn hasn't ended yet.
        const came = [
          yield* world.wake(world.parent),
          yield* world.send(world.parent, "agent", "From an agent.", "queue_after_active"),
        ];
        const { runs } = yield* world.read(world.parent);
        for (const { id } of came) assert.isTrue(runs.find((run) => run.id === id)?.queueHeld);
      }),
    );

    it.effect("holds nothing else for a message that waits for an agent that is switched off", () =>
      Effect.gen(function* () {
        const world = yield* working("off-holds-nothing", ["ann", "bob"]);
        const [ann, bob] = world.children;
        const there = yield* world.send(
          world.parent,
          "person",
          "On the other one.",
          "queue_after_active",
          otherAccount,
        );
        const here = yield* world.send(world.parent, "person", "Here.", "queue_after_active");
        yield* world.switchAgent(otherAccount, false);
        yield* world.play(world.turn, "completed", "Done.");
        const turn = yield* world.nextStarted(world.turn);
        assert.equal(turn.id, here.id);
        yield* world.play(turn, "running");
        const held = world
          .read(world.parent)
          .pipe(
            Effect.map(({ runs }) =>
              runs.filter((run) => run.queueHeld === true).map((run) => run.id),
            ),
          );
        assert.deepEqual(yield* held, [there.id]);
        // Two results, and a person who writes from outside Aiva's apps, which release a queue as they send.
        yield* turnOf(world, ann!.threadId, "parent", "Ann is done.");
        yield* reported(world, "Ann is done.");
        const messageId = MessageId.make("message:off-holds-nothing:teams");
        yield* world.orchestrator.dispatch({
          type: "message.dispatch",
          commandId: world.commandId(),
          threadId: world.parent,
          messageId,
          text: "From Teams.",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "mcp",
        });
        yield* turnOf(world, bob!.threadId, "parent", "Bob is done.");
        yield* reported(world, "Bob is done.");
        assert.deepEqual(yield* held, [there.id]);
        assert.lengthOf(yield* world.waitingReports, 1);
        yield* world.play(turn, "completed", "Done.");
        const next = yield* world.nextStarted(turn);
        assert.equal(next.userMessageId, messageId);
        yield* world.play(next, "running");
        yield* world.play(next, "completed", "Answered.");
        const report = yield* textOf(world, yield* world.nextStarted(next));
        assert.include(report, "Ann is done.");
        assert.include(report, "Bob is done.");
      }),
    );

    it.effect(
      "keeps a person's messages behind the turn a restart cut off, unless another turn ran first",
      () =>
        Effect.gen(function* () {
          for (const first of ["the turn goes on", "a report", "a quick report"] as const) {
            const world = yield* working(`goes-on-${first.length}`, ["ann", "bob"]);
            const [ann, bob] = world.children;
            const slow = yield* world.send(bob!.threadId, "parent", "Take your time.");
            yield* world.play(slow, "running");
            yield* world.play(world.turn, "completed", "Asked Bob.");
            const turn = yield* world.send(world.parent, "person", "Go on.");
            yield* world.play(turn, "running");
            yield* turnOf(world, ann!.threadId, "parent", "Ann is done.");
            yield* reported(world, "Ann is done.");
            const person = yield* world.send(
              world.parent,
              "person",
              "Hello.",
              "queue_after_active",
            );
            yield* world.open(turn);
            yield* world.restart;
            if (first === "the turn goes on") yield* world.deliver;
            yield* world.play(slow, "completed", "Bob is done.");
            if (first === "the turn goes on") yield* reported(world, "Bob is done.");
            const next = yield* world.nextStarted(turn);
            assert.equal(
              next.restartContinuationOfRunId,
              first === "the turn goes on" ? turn.id : undefined,
            );
            yield* world.play(next, "running");
            // t3's worker finds that another turn has run, and doesn't have the first go on. A quick
            // turn is over before it looks: it leaves these for last when t3 starts.
            if (first === "a report") yield* world.deliver;
            yield* world.play(next, "completed", "Done.");
            assert.equal((yield* world.nextStarted(next)).id, person.id, first);
          }
        }),
    );

    it.effect(
      "keeps what a person had queued before their Stop, though an older message is sent again",
      () =>
        Effect.gen(function* () {
          const world = yield* working("again", ["ann", "bob", "cyd"]);
          const [ann, bob, cyd] = world.children;
          // Each is asked in a turn of its own, so each has a report of its own.
          const tasks: Array<typeof world.turn> = [];
          let turn = world.turn;
          for (const child of [ann, bob, cyd]) {
            const task = yield* world.send(child!.threadId, "parent", "Take your time.");
            yield* world.play(task, "running");
            tasks.push(task);
            yield* world.send(world.parent, "person", "Go on.", "queue_after_active");
            yield* world.play(turn, "completed", "Asked.");
            turn = yield* world.nextStarted(turn);
            yield* world.play(turn, "running");
          }
          yield* world.open(turn);
          yield* world.send(world.parent, "person", "Written.", { steer: turn.id });
          yield* world.play(tasks[0]!, "completed", "Ann is done.");
          yield* world.play(turn, "completed", "Done.");
          const stopped = yield* world.nextStarted(turn);
          yield* world.play(stopped, "running");
          const queued = yield* world.send(world.parent, "person", "Queued.", "queue_after_active");
          const isHeld = world
            .read(world.parent)
            .pipe(
              Effect.map(
                ({ runs }) => runs.find((run) => run.id === queued.id)?.queueHeld === true,
              ),
            );
          yield* world.stopped(stopped);
          yield* world.play(stopped, "failed", undefined, "provider");
          yield* world.until("t3 holds the queue", isHeld);
          yield* world.play(tasks[1]!, "completed", "Bob is done.");
          const report = yield* world.nextStarted(stopped);
          yield* world.play(report, "running");
          // Only now does t3 find that the turn before the stopped one never took what was written into it.
          yield* world.resend(turn, "Written.");
          assert.isTrue(
            (yield* world.read(world.parent)).runs.some((run) => run.ordinal > report.ordinal),
          );
          yield* world.play(report, "completed", "Read.");
          yield* world.play(tasks[2]!, "completed", "Cyd is done.");
          assert.include(yield* textOf(world, yield* world.nextStarted(report)), "Cyd is done.");
          assert.isTrue(yield* isHeld);
        }),
    );

    it.effect(
      "isn't told the mail's answer while t3 looks for a message's turn, or that turn waits",
      () =>
        Effect.gen(function* () {
          const world = yield* working("unsettled", ["ann", "bob", "cyd"]);
          for (const [index, then] of (["runs", "is removed", "was taken"] as const).entries()) {
            const { threadId } = world.children[index]!;
            const quiet = yield* world.send(threadId, "quiet", "You have mail.");
            yield* world.play(quiet, "running");
            yield* world.open(quiet);
            yield* world.send(threadId, "parent", `Do ${index}.`, { steer: quiet.id });
            const taskId = (yield* world.read(threadId)).runs.find(
              (run) => run.id === quiet.id,
            )!.delegatedTaskId!;
            const task = world
              .read(world.parent)
              .pipe(Effect.map(({ subagents }) => subagents.find((row) => row.id === taskId)!));
            yield* world.play(quiet, "completed", `Answered the mail ${index}.`);
            yield* world.captured(quiet);
            assert.isNull((yield* task).result, then);
            if (then === "was taken") {
              yield* world.drop(threadId, "provider-turn.steer");
              yield* reported(world, `Answered the mail ${index}.`);
              continue;
            }
            // Another turn runs as the message is sent again, and fails; a Stop then holds the message.
            const busy = yield* world.send(threadId, "quiet", "You have more mail.");
            yield* world.play(busy, "running");
            yield* world.resend(quiet, `Do ${index}.`);
            const again = (yield* world.read(threadId)).runs.find(
              (run) => run.status === "queued" && run.delegatedTaskId === taskId,
            )!;
            if (then === "is removed") yield* world.stopped(busy);
            yield* world.play(busy, "failed", undefined, "provider");
            if (then === "is removed")
              yield* world.until(
                "the message is held",
                world
                  .read(threadId)
                  .pipe(
                    Effect.map(
                      ({ runs }) => runs.find((run) => run.id === again.id)?.queueHeld === true,
                    ),
                  ),
              );
            yield* world.captured(busy);
            assert.isNull((yield* task).result, then);
            if (then === "is removed") {
              yield* world.cancel(again);
              yield* reported(world, taskId);
              assert.notEqual((yield* task).status, "completed");
            } else {
              const run = yield* world.nextStarted(busy);
              yield* world.play(run, "running");
              yield* world.play(run, "completed", `Did ${index}.`);
              yield* reported(world, `Did ${index}.`);
            }
            assert.notInclude((yield* task).result ?? "", `Answered the mail ${index}.`);
          }
        }),
    );

    it.effect("gets what it asked for though the turn it was written into fails", () =>
      Effect.gen(function* () {
        const world = yield* working("lost", ["ann"]);
        const { threadId } = world.children[0]!;
        const quiet = yield* world.send(threadId, "quiet", "You have mail.");
        yield* world.play(quiet, "running");
        yield* world.open(quiet);
        yield* world.send(threadId, "parent", "Do it.", { steer: quiet.id });
        yield* world.play(quiet, "failed", undefined, "provider");
        yield* world.resend(quiet, "Do it.");
        const run = yield* world.nextStarted(quiet);
        assert.equal(yield* textOf(world, run), "Do it.");
        // It's tried once: the parent hears of it if that fails too.
        yield* world.play(run, "running");
        yield* world.play(run, "failed", undefined, "provider");
        yield* reported(world, "[failed]");
        assert.isFalse(
          (yield* world.read(threadId)).runs.some((row) =>
            ["queued", "starting"].includes(row.status),
          ),
        );
      }),
    );

    it.effect("gets what a child had queued before a Stop, once the child has worked since", () =>
      Effect.gen(function* () {
        const world = yield* working("stopped-child", ["ann"]);
        const { threadId } = world.children[0]!;
        const first = yield* world.send(threadId, "parent", "One.");
        yield* world.play(first, "running");
        const queued = yield* world.send(threadId, "parent", "Two.", "queue_after_active");
        yield* world.stopped(first);
        yield* world.play(first, "failed", undefined, "provider");
        yield* world.until(
          "t3 holds the queue",
          world
            .read(threadId)
            .pipe(
              Effect.map(
                ({ runs }) => runs.find((run) => run.id === queued.id)?.queueHeld === true,
              ),
            ),
        );
        const since = yield* world.send(threadId, "parent", "Three.");
        yield* world.play(since, "running");
        yield* world.play(since, "failed", undefined, "provider");
        assert.equal((yield* world.nextStarted(since)).id, queued.id);
      }),
    );

    it.effect("takes what a person had queued before their Stop once they write into a turn", () =>
      Effect.gen(function* () {
        const world = yield* working("stop-steer", ["ann"]);
        const slow = yield* world.send(world.children[0]!.threadId, "parent", "Take your time.");
        yield* world.play(slow, "running");
        yield* world.play(world.turn, "completed", "Asked Ann.");
        const turn = yield* world.send(world.parent, "person", "Go on.");
        yield* world.play(turn, "running");
        const queued = yield* world.send(world.parent, "person", "Queued.", "queue_after_active");
        yield* world.stopped(turn);
        yield* world.play(turn, "failed", undefined, "provider");
        yield* world.play(slow, "completed", "Ann is done.");
        const report = yield* world.nextStarted(turn);
        yield* world.play(report, "running");
        yield* world.steer(report, "person", "And go on.");
        yield* world.play(report, "completed", "Read.");
        assert.equal((yield* world.nextStarted(report)).id, queued.id);
      }),
    );

    it.effect("gets a completed task from a turn for others' mail that a restart cut off", () =>
      Effect.gen(function* () {
        const world = yield* working("cut-off", ["ann"]);
        const { threadId } = world.children[0]!;
        const quiet = yield* world.send(threadId, "quiet", "You have mail.");
        yield* world.play(quiet, "running");
        yield* world.steer(quiet, "parent", "Do it.");
        yield* world.restart;
        yield* world.deliver;
        const again = yield* world.nextStarted(quiet);
        assert.equal(again.restartContinuationOfRunId, quiet.id);
        yield* world.play(again, "running");
        yield* world.play(again, "completed", "Did it.");
        // The restart ended the parent's turn too, so it's told right away.
        const text = yield* textOf(world, yield* world.nextStarted(world.turn));
        assert.include(text, "[completed]:\nDid it.");
      }),
    );

    it.effect("gets what a child at its first task answered in a turn for others' mail", () =>
      Effect.gen(function* () {
        const world = yield* working("first", []);
        const { threadId } = yield* world.child("ann", world.turn, "running");
        const asked = (yield* world.read(threadId)).runs[0]!;
        const own = yield* world.child("own", asked);
        const work = yield* world.send(own.threadId, "agent", "Build half.");
        yield* world.play(work, "running");
        yield* world.play(asked, "completed", "Waiting for the other half.");
        const mail = yield* world.send(threadId, "quiet", "You have mail.");
        yield* world.play(mail, "running");
        yield* world.steer(mail, "parent", "Which port?");
        yield* world.play(mail, "completed", "Port 1.");
        yield* world.play(work, "completed", "Half.");
        const last = yield* world.nextStarted(mail);
        yield* world.play(last, "running");
        yield* world.play(last, "completed", "Built it.");
        yield* reported(world, "Built it.");
        yield* reported(world, "Port 1.");
      }),
    );

    it.effect("has a task end as its own turn did, however a turn for others' mail ends", () =>
      Effect.gen(function* () {
        const world = yield* working("status", ["ann", "bob"]);
        for (const [index, status] of (["failed", "completed"] as const).entries()) {
          const { threadId } = world.children[index]!;
          const asked = yield* world.send(threadId, "parent", "Run the tests.");
          yield* world.play(asked, "running");
          yield* world.background(asked, true);
          yield* world.play(asked, "completed", `Fixed ${index}.`);
          const mail = yield* world.send(threadId, "quiet", "You have mail.");
          yield* world.play(mail, "running");
          yield* world.background(asked, false);
          yield* world.play(mail, status, `Mail ${index}.`);
          yield* reported(world, `Fixed ${index}.`);
          const { subagents, turnItems } = yield* world.read(world.parent);
          const task = subagents.find((row) => row.id === asked.delegatedTaskId)!;
          assert.equal(task.status, "completed");
          assert.equal(task.result!.includes(`Mail ${index}.`), status === "completed");
          const card = turnItems.find(
            (item) => item.type === "subagent" && item.subagentId === task.id,
          );
          assert.equal(card?.type === "subagent" ? card.result : undefined, task.result);
        }
      }),
    );

    it.effect("gets a task's answer though its last turn, after another task's, said nothing", () =>
      Effect.gen(function* () {
        const world = yield* working("silent-wake", ["ann"]);
        const { threadId } = world.children[0]!;
        const asked = yield* world.send(threadId, "parent", "Run the tests.");
        yield* world.play(asked, "running");
        yield* world.background(asked, true);
        yield* world.play(asked, "completed", "The tests pass.");
        const other = yield* world.send(threadId, "parent", "Which port?");
        yield* world.play(other, "running");
        const wake = yield* world.wake(threadId);
        assert.equal(wake.delegatedTaskId, asked.delegatedTaskId);
        yield* world.background(asked, false);
        yield* world.play(other, "completed", "Port 1.");
        yield* world.play(yield* world.nextStarted(other), "running");
        yield* world.play(wake, "completed");
        yield* reported(world, "The tests pass.");
        assert.notInclude(
          (yield* world.waitingReports).map(({ message }) => message.text).join(),
          "without an assistant result",
        );
      }),
    );

    it.effect("gets no answer of a follow-up for a child's first task", () =>
      Effect.gen(function* () {
        const world = yield* working("first-task", []);
        const { threadId, taskId } = yield* world.child("ann", world.turn, "running");
        const task = (id: string) =>
          Effect.map(world.read(world.parent), ({ subagents }) =>
            subagents.find((row) => row.id === id),
          );
        const first = (yield* world.read(threadId)).runs[0]!;
        // What's asked before the first result is stored is still the first task's.
        const more = yield* world.send(threadId, "parent", "The docs too.", "queue_after_active");
        assert.isUndefined(more.delegatedTaskId);
        yield* world.play(first, "completed", "All is built.");
        yield* world.play(yield* world.nextStarted(first), "running");
        assert.isNull((yield* task(taskId))!.result);
        yield* world.play(more, "completed");
        yield* reported(world, "All is built.");

        const asked = yield* world.send(threadId, "parent", "Test it.");
        assert.isDefined(asked.delegatedTaskId);
        yield* world.play(asked, "running");
        const helper = yield* world.child("helper", asked, "running");
        yield* world.play(asked, "completed");
        yield* world.play((yield* world.read(helper.threadId)).runs[0]!, "completed", "Half.");
        yield* world.deliver;
        const report = yield* world.nextStarted(asked);
        assert.isUndefined(report.delegatedTaskId);
        yield* world.play(report, "running");
        yield* world.play(report, "completed", "The tests pass.");
        yield* reported(world, "The tests pass.");
        assert.equal((yield* task(taskId))!.result, "All is built.");
        assert.equal((yield* task(asked.delegatedTaskId!))!.result, "The tests pass.");
      }),
    );

    it.effect("gets what a task's helper made of it, never an older task's answer", () =>
      Effect.gen(function* () {
        const world = yield* working("silent-helper", []);
        for (const [index, said] of ["All is built.", undefined].entries()) {
          const { threadId } = yield* world.child(`ann${index}`, world.turn, "running");
          const first = (yield* world.read(threadId)).runs[0]!;
          yield* world.play(first, "completed", `First ${index}.`);
          yield* reported(world, `First ${index}.`);
          const asked = yield* world.send(threadId, "parent", "Build it.");
          const taskId = asked.delegatedTaskId!;
          yield* world.play(asked, "running");
          const helper = yield* world.child(`helper${index}`, asked, "running");
          yield* world.play(asked, "completed", said && "Waiting for the other half.");
          yield* world.play((yield* world.read(helper.threadId)).runs[0]!, "completed", "Half.");
          yield* world.deliver;
          // The helper's report starts this one; no task is written on it.
          const report = yield* world.nextStarted(asked);
          assert.isUndefined(report.delegatedTaskId);
          yield* world.play(report, "running");
          if (said !== undefined) {
            yield* world.background(report, true);
            const wake = yield* world.wake(threadId);
            assert.equal(wake.delegatedTaskId, taskId);
            yield* world.background(report, false);
            yield* world.play(report, "completed", said);
            yield* world.play(yield* world.nextStarted(report), "running");
            yield* world.play(wake, "completed");
          } else yield* world.play(report, "completed");
          const task = world
            .read(world.parent)
            .pipe(Effect.map(({ subagents }) => subagents.find((row) => row.id === taskId)!));
          yield* world.until(
            "the task ends",
            Effect.map(task, (row) => row.result !== null),
          );
          assert.equal(
            (yield* task).result,
            said ?? "Child task completed without an assistant result.",
          );
        }
      }),
    );

    it.effect("still stops a task that no turn has any more, and only that", () =>
      Effect.gen(function* () {
        const world = yield* working("lost-task", ["ann", "bob"]);
        const [ann, bob] = world.children;
        // t3 before this patch lost the task of a turn that was given it while it ran.
        const lost = yield* world.lostTask(ann!);
        const quiet = yield* world.send(bob!.threadId, "quiet", "You have mail.");
        yield* world.play(quiet, "running");
        yield* world.steer(quiet, "parent", "Do it.");
        const given = (yield* world.read(bob!.threadId)).runs.find((run) => run.id === quiet.id)!;
        yield* world.play(world.turn, "completed", "Asked them.");
        yield* world.orchestrator.dispatch({
          type: "thread.stop",
          commandId: world.commandId(),
          threadId: world.parent,
        });
        const status = (id: string | undefined) =>
          world
            .read(world.parent)
            .pipe(Effect.map(({ subagents }) => subagents.find((row) => row.id === id)?.status));
        assert.equal(yield* status(lost), "cancelled");
        assert.equal(yield* status(given.delegatedTaskId), "running");
        // Its turn ends, and the task with it: it isn't lost.
        yield* world.play(quiet, "interrupted");
        yield* world.until(
          "the task ends",
          status(given.delegatedTaskId).pipe(Effect.map((now) => now === "interrupted")),
        );
      }),
    );

    it.effect("passes over a person's message for an account that is out of usage", () =>
      Effect.gen(function* () {
        const world = yield* working("elsewhere", ["ann"]);
        yield* world.play(world.turn, "completed", "Done.");
        const limited = yield* world.seedRun(world.parent, 3, "running", otherAccount);
        yield* world.play(limited, "failed", undefined, "limit");
        const turn = yield* world.seedRun(world.parent, 4, "running");
        yield* turnOf(world, world.children[0]!.threadId, "parent", "Ann is done.");
        yield* reported(world, "Ann is done.");
        const queue = (text: string, account: string | typeof otherAccount) =>
          world.send(world.parent, "person", text, "queue_after_active", account);
        const first = yield* queue("First.", "gpt-5.4");
        const there = yield* queue("On the other one.", otherAccount);
        const last = yield* queue("Last.", "gpt-5.4");
        yield* world.play(turn, "failed", undefined, "provider");
        const started: Array<RunId> = [];
        let at = yield* world.nextStarted(turn);
        for (let turns = 0; turns < 2; turns += 1) {
          yield* world.play(at, "running");
          yield* world.play(at, "completed", "Read.");
          at = yield* world.nextStarted(at);
          started.push(at.id);
        }
        assert.deepEqual(started, [first.id, last.id]);
        const { runs } = yield* world.read(world.parent);
        assert.isTrue(runs.find((run) => run.id === there.id)?.queueHeld);
      }),
    );

    it.effect(
      "gets what a child answered in a turn for others' mail, though its task ended later",
      () =>
        Effect.gen(function* () {
          const world = yield* working("answered", ["ann", "bob"]);
          for (const [index, from] of (["parent", "person"] as const).entries()) {
            const { threadId } = world.children[index]!;
            const own = yield* world.child(`own-${index}`, (yield* world.read(threadId)).runs[0]!);
            const asked = yield* world.send(threadId, "parent", "Build it.");
            yield* world.play(asked, "running");
            const work = yield* world.send(own.threadId, "agent", "Build half.");
            yield* world.play(work, "running");
            yield* world.play(asked, "completed", "Waiting for the other half.");
            // Mail comes while the task waits, and somebody writes into its turn.
            const mail = yield* world.send(threadId, "quiet", "You have mail.");
            yield* world.play(mail, "running");
            yield* world.steer(mail, from, "Which port?");
            yield* world.play(mail, "completed", `Port ${index}.`);
            const more = yield* world.send(threadId, "quiet", "You have more mail.");
            yield* world.play(more, "running");
            yield* world.play(more, "completed", `Chatter ${index}.`);
            yield* world.play(work, "completed", "Half.");
            const last = yield* world.nextStarted(more);
            yield* world.play(last, "running");
            yield* world.play(last, "completed", `Built ${index}.`);
            yield* reported(world, `Built ${index}.`);
            yield* reported(world, `Port ${index}.`);
            const { subagents } = yield* world.read(world.parent);
            assert.notInclude(subagents.map((task) => task.result).join(), `Chatter ${index}.`);
          }
        }),
    );

    it.effect("gets both answers when a turn for others' mail took only one of two messages", () =>
      Effect.gen(function* () {
        const world = yield* working("two", ["ann"]);
        const { threadId } = world.children[0]!;
        const quiet = yield* world.send(threadId, "quiet", "You have mail.");
        yield* world.play(quiet, "running");
        yield* world.open(quiet);
        yield* world.send(threadId, "parent", "Do one.", { steer: quiet.id });
        yield* world.send(threadId, "parent", "Do two.", { steer: quiet.id });
        yield* world.deliver;
        yield* world.unread(quiet, "Do one.");
        yield* world.play(quiet, "completed", "Did two.");
        const again = yield* world.nextStarted(quiet);
        assert.equal(yield* textOf(world, again), "Do one.");
        yield* world.play(again, "running");
        yield* world.play(again, "completed", "Did one.");
        yield* reported(world, "Did one.");
        yield* reported(world, "Did two.");
      }),
    );

    it.effect("gets a child's result only once the child has heard all it waits for", () =>
      Effect.gen(function* () {
        const world = yield* working("nested", ["cat"]);
        const cat = world.children[0]!.threadId;
        const [before] = (yield* world.read(cat)).runs;
        const [ga, gb, gc] = yield* Effect.forEach(["ga", "gb", "gc"], (title) =>
          world.child(title, before!),
        );
        const reads = Effect.fn("reads")(function* (after: Parameters<World["nextStarted"]>[0]) {
          const run = yield* world.nextStarted(after);
          yield* world.play(run, "running");
          return run;
        });
        // Mail from others has Cat ask Gc. Then the parent asks Cat, which asks Ga, and Gb when Ga is done.
        const quiet = yield* world.send(cat, "quiet", "You have mail.");
        yield* world.play(quiet, "running");
        const forMail = yield* world.send(gc!.threadId, "agent", "Look at this mail.");
        yield* world.play(quiet, "completed", "Asked Gc.");
        const asked = yield* world.send(cat, "parent", "Build it.");
        yield* world.play(asked, "running");
        const first = yield* world.send(ga!.threadId, "agent", "Build half.");
        yield* world.play(asked, "completed", "Waiting for Ga.");
        yield* world.play(first, "completed", "Ga's half.");
        const second = yield* reads(asked);
        const last = yield* world.send(gb!.threadId, "agent", "Build the other half.");
        yield* world.play(second, "completed", "Waiting for Gb.");
        // Both end, Gc first, while Cat reads more mail.
        const busy = yield* world.send(cat, "quiet", "You have more mail.");
        yield* world.play(busy, "running");
        for (const [run, says] of [
          [forMail, "Gc read it."],
          [last, "Gb's half."],
        ] as const) {
          yield* world.play(run, "completed", says);
          yield* world.until(
            `Cat is told "${says}"`,
            world
              .reportsWaitingIn(cat)
              .pipe(Effect.map((all) => all.some(({ message }) => message.text.includes(says)))),
          );
        }
        yield* world.play(busy, "completed", "Read more mail.");
        let turn = busy;
        for (const _ of [forMail, last]) {
          turn = yield* reads(turn);
          const { messages } = yield* world.read(cat);
          const { text } = messages.find((row) => row.id === turn.userMessageId)!;
          assert.lengthOf(yield* world.waitingReports, 0);
          yield* world.play(
            turn,
            "completed",
            text.includes("Gb's half.") ? "Both halves are built." : "Gc read the mail.",
          );
          if (text.includes("Gb's half.")) break;
        }
        yield* reported(world, "Both halves are built.");
      }),
    );

    /** Two requests to Cat, whose own answers reach her in one turn, which ends both. */
    const twoInOne = Effect.fn("twoInOne")(function* (name: string) {
      const world = yield* working(name, ["cat"]);
      const cat = world.children[0]!.threadId;
      const [before] = (yield* world.read(cat)).runs;
      const [ga, gb] = yield* Effect.forEach(["ga", "gb"], (title) => world.child(title, before!));
      const ask = Effect.fn("ask")(function* (what: string, of: { readonly threadId: typeof cat }) {
        const run = yield* world.send(cat, "parent", what);
        yield* world.play(run, "running");
        const part = yield* world.send(of.threadId, "agent", what);
        yield* world.play(run, "completed", `Asked for it: ${what}`);
        return { run, part };
      });
      const one = yield* ask("Build one.", ga!);
      const two = yield* ask("Build two.", gb!);
      yield* world.play(one.part, "completed", "One is built.");
      const both = yield* world.nextStarted(two.run);
      yield* world.play(both, "running");
      yield* world.open(both);
      yield* world.play(two.part, "completed", "Two is built.");
      yield* world.until(
        "Cat has both in one turn",
        world.deliver.pipe(
          Effect.andThen(world.read(cat)),
          Effect.map(
            ({ messages }) =>
              messages.filter((row) => row.runId === both.id && row.delegatedCompletion).length ===
              2,
          ),
        ),
      );
      // The second may have been written into the turn since the worker last ran; it has yet to hand it over.
      yield* world.deliver;
      yield* world.play(both, "completed", "Both are built.");
      const parent = world.read(world.parent);
      const tasks = parent.pipe(
        Effect.map(({ subagents }) =>
          subagents.filter((row) => row.childThreadId === cat && row.result !== "cat is ready."),
        ),
      );
      yield* world.until(
        "both tasks end",
        tasks.pipe(
          Effect.map((all) => all.length === 2 && all.every((row) => row.status === "completed")),
        ),
      );
      /** The reports the parent was sent for a task. */
      const reportsOf = (id: string) =>
        parent.pipe(
          Effect.map(({ messages }) =>
            messages.filter((row) => row.delegatedCompletion?.taskIds.some((task) => task === id)),
          ),
        );
      return { world, tasks, reportsOf };
    });

    it.effect("gets both answers when one turn of a child ends two of its tasks", () =>
      Effect.gen(function* () {
        const { tasks, reportsOf } = yield* twoInOne("two-in-one");
        for (const task of yield* tasks) {
          assert.include(task.result, "Both are built.");
          assert.lengthOf(yield* reportsOf(task.id), 1);
        }
      }),
    );

    it.effect.each(["there", "stopped", "archived"] as const)(
      "hears at start of a task an older t3 left open that way, unless it was stopped or archived (%s)",
      (state) =>
        Effect.gen(function* () {
          const { world, tasks, reportsOf } = yield* twoInOne(`left-open-${state}`);
          // The parent has read what it was told and is done.
          yield* world.play(world.turn, "completed", "Asked Cat.");
          const reads = yield* world.nextStarted(world.turn);
          yield* world.play(reads, "running");
          yield* world.play(reads, "completed", "Good.");
          yield* world.until(
            "the reports are delivered",
            tasks.pipe(
              Effect.map((all) =>
                all.every((row) => row.completionDelivery?.state === "delivered"),
              ),
            ),
          );
          const command = (type: "thread.stop" | "thread.archive") =>
            world.orchestrator.dispatch({
              type,
              commandId: world.commandId(),
              threadId: world.parent,
            });
          if (state === "archived") yield* command("thread.archive");
          const { completedAt: _ended, ...task } = (yield* tasks)[1]!;
          const told = (yield* reportsOf(task.id)).length;
          yield* world.write([
            {
              type: "subagent.updated" as const,
              threadId: world.parent,
              occurredAt: task.updatedAt,
              payload: {
                ...task,
                status: "running",
                result: null,
                completedAt: null,
                completionDelivery: { state: "pending", observedByRunId: null },
              },
            },
          ]);
          if (state === "stopped") yield* command("thread.stop");
          const now = tasks.pipe(Effect.map((all) => all.find((row) => row.id === task.id)!));
          assert.equal((yield* now).status, "running");
          yield* world.orchestrator.recoverDelegatedTasks;
          assert.equal((yield* now).status, "completed");
          assert.include((yield* now).result, "Both are built.");
          const wakes = state === "there" ? 1 : 0;
          yield* world.until(
            "the parent is told",
            reportsOf(task.id).pipe(Effect.map((all) => all.length === told + wakes)),
          );
          if (wakes === 0) assert.equal((yield* now).completionDelivery?.state, "disposed");
          // Once only.
          yield* world.orchestrator.recoverDelegatedTasks;
          yield* world.deliver;
          assert.lengthOf(yield* reportsOf(task.id), told + wakes);
        }),
    );

    it.effect("gets what a child says of its own work that ended in a turn for others' mail", () =>
      Effect.gen(function* () {
        const world = yield* working("background", ["ann", "bob"]);
        for (const [index, { threadId }] of world.children.entries()) {
          const asked = yield* world.send(threadId, "parent", "Run the tests.");
          yield* world.play(asked, "running");
          yield* world.background(asked, true);
          // Mail starts its turn at once, or waits for the one that asks for the tests.
          const queued =
            index === 0
              ? undefined
              : yield* world.send(threadId, "quiet", "You have mail.", "queue_after_active");
          yield* world.play(asked, "completed", `Fixed ${index}. The tests are running.`);
          const mail =
            queued === undefined
              ? yield* world.send(threadId, "quiet", "You have mail.")
              : yield* world.nextStarted(asked);
          yield* world.play(mail, "running");
          yield* world.background(asked, false);
          yield* world.play(mail, "completed", `Answered Bob. Tests ${index} pass.`);
          yield* reported(world, `Tests ${index} pass.`);
          yield* reported(world, `Fixed ${index}.`);
          // It owes nothing now: the next mail is its own business again.
          const tasks = (yield* world.read(world.parent)).subagents.length;
          yield* turnOf(world, threadId, "quiet", `Mail ${index}.`);
          yield* turnOf(world, threadId, "parent", `More ${index}.`);
          yield* reported(world, `More ${index}.`);
          assert.lengthOf((yield* world.read(world.parent)).subagents, tasks + 1);
          assert.notInclude(
            (yield* world.waitingReports).map(({ message }) => message.text).join(),
            `Mail ${index}.`,
          );
        }
      }),
    );
  },
);

it.layer(layerReportQueue(SqlitePersistence.layerMemory), { excludeTestServices: true })(
  "without aiva.json",
  (it) => {
    it.effect("t3 reports every turn and keeps its own order", () =>
      Effect.gen(function* () {
        process.env.T3CODE_AIVA_SETTINGS = `${settings}.none`;
        const world = yield* working("off", ["ann"]);
        yield* turnOf(world, world.children[0]!.threadId, "quiet", "Read Bob's mail.");
        yield* reported(world, "Read Bob's mail.");
        yield* world.send(world.parent, "person", "Hello.", "queue_after_active");
        const report = (yield* world.waitingReports)[0]!.run;
        yield* world.play(world.turn, "completed", "Next.");
        assert.equal((yield* world.nextStarted(world.turn)).id, report.id);
      }).pipe(Effect.ensuring(Effect.sync(() => (process.env.T3CODE_AIVA_SETTINGS = settings)))),
    );
  },
);
