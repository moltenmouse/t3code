// @effect-diagnostics nodeBuiltinImport:off processEnvInEffect:off -- the tests write aiva.json and point t3 at it.
// P51 (AIV-991), end to end on t3's orchestrator and store: what a parent hears of its children's turns, in how many
// messages, and what comes first.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterAll, assert, beforeAll, it } from "@effect/vitest";
import { RunId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import { queuedRunsInDeliveryOrder } from "../orchestration-v2/QueuedRunOrder.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layerReportQueue, makeWorld } from "./reportQueue.testkit.ts";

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

    it.effect("wakes for a report when another is held since its turn failed, and hears both", () =>
      Effect.gen(function* () {
        const world = yield* working("held", ["ann", "bob"]);
        const [ann, bob] = world.children;
        const slow = yield* world.send(bob!.threadId, "parent", "Take your time.");
        yield* world.play(slow, "running");
        yield* world.play(world.turn, "completed", "Asked Bob.");
        const turn = yield* world.seedRun(world.parent, 3, "running");
        yield* turnOf(world, ann!.threadId, "parent", "Ann is done.");
        yield* reported(world, "Ann is done.");
        yield* world.play(turn, "failed", undefined, "provider");
        yield* world.until(
          "t3 holds the queue",
          world.waitingReports.pipe(Effect.map((all) => all[0]?.run.queueHeld === true)),
        );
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
            yield* world.until(
              "t3 holds the queue",
              world.waitingReports.pipe(Effect.map((all) => all[0]?.run.queueHeld === true)),
            );
            yield* world.play(slow, "completed", "Bob is done.");
            const bobs = yield* world.nextStarted(turn);
            yield* world.play(bobs, "running");
            yield* world.play(bobs, "completed", "Read.");
            const next = yield* world.nextStarted(bobs);
            assert.equal(next.id === person.id, stop !== "since", `Stop ${stop}`);
          }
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
