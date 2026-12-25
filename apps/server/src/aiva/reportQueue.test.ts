import { assert, describe, it } from "@effect/vitest";
import {
  type MessageId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import {
  aivaPersonFirst,
  aivaReportText,
  aivaResultText,
  aivaRunsBeforeQuiet,
  aivaWithdrawnWake,
  isAivaQuietSend,
} from "./reportQueue.ts";

const send = (key: string) => `message:mcp:sidecar:thread-send:${key}` as MessageId;

describe("a wake's id", () => {
  it("says it's mail from others than the parent, only as the sidecar sends it", () => {
    assert.isTrue(isAivaQuietSend(send("aiva-quiet-0a1b"), true));
    for (const id of [send("aiva-wake-0a1b"), send("my-aiva-quiet-1"), "message:1" as MessageId])
      assert.isFalse(isAivaQuietSend(id, true));
    assert.isFalse(isAivaQuietSend(send("aiva-quiet-0a1b"), false));
  });

  it("tells a wake Aiva took back from one that ran, and from somebody else's message", () => {
    const run = (status: string, startedAt: DateTime.Utc | null, id: MessageId) =>
      ({ status, startedAt, userMessageId: id }) as OrchestrationV2Run;
    const at = DateTime.makeUnsafe(0);
    assert.isTrue(aivaWithdrawnWake(run("cancelled", null, send("aiva-wake-1")), true));
    assert.isFalse(aivaWithdrawnWake(run("cancelled", at, send("aiva-wake-1")), true));
    assert.isFalse(aivaWithdrawnWake(run("completed", at, send("aiva-wake-1")), true));
    assert.isFalse(aivaWithdrawnWake(run("cancelled", null, send("a-request")), true));
  });
});

describe("the queue", () => {
  const messages = new Map<string, Partial<OrchestrationV2ConversationMessage>>([
    ["report", { createdBy: "agent", delegatedCompletion: {} as never }],
    ["notice", { createdBy: "agent", notification: {} as never }],
    ["loop", { createdBy: "user", scheduledTaskId: "task" as never }],
    [send("aiva-wake-ci"), { createdBy: "agent" }],
    ["agent", { createdBy: "agent" }],
    ["one", { createdBy: "user" }],
    ["two", { createdBy: "user" }],
  ]);
  const order = (...ids: ReadonlyArray<string>) =>
    aivaPersonFirst(
      ids.map((id) => ({ id, userMessageId: id }) as unknown as OrchestrationV2Run),
      [...messages].map(([id, message]) => ({ ...message, id }) as never),
      true,
    ).map((run) => String(run.id));

  it("puts what a person wrote before everything automatic, in the person's order", () => {
    const ci = send("aiva-wake-ci");
    assert.deepEqual(order("report", ci, "one", "loop", "two", "notice"), [
      "one",
      "two",
      "report",
      ci,
      "loop",
      "notice",
    ]);
  });

  it("leaves an agent's message where it is among a person's, and a queue without a person alone", () => {
    assert.deepEqual(order("report", "one", "agent", "two"), ["one", "agent", "two", "report"]);
    assert.deepEqual(order("report", "agent", "notice"), ["report", "agent", "notice"]);
  });
});

describe("a task that ended in a turn for others' mail", () => {
  const run = (ordinal: number, message: string, status = "completed") =>
    ({
      id: `r${ordinal}`,
      ordinal,
      status,
      startedAt: DateTime.makeUnsafe(ordinal),
      userMessageId: `message:mcp:test:thread-send:${message}`,
    }) as unknown as OrchestrationV2Run;
  const ids = (runs: ReadonlyArray<OrchestrationV2Run>) => runs.map((row) => String(row.id));

  it("still has what it said before, back to its last turn with another cause", () => {
    const runs = [
      run(1, "task"),
      run(2, "aiva-wake-ci"),
      run(3, "monitor"),
      run(4, "aiva-quiet-a", "failed"),
      run(5, "aiva-quiet-b"),
    ];
    const before = (last: OrchestrationV2Run, enabled = true) =>
      ids(aivaRunsBeforeQuiet(last, runs, new Set(["r3"]), enabled));
    assert.deepEqual(before(runs[4]!), ["r4", "r2"]);
    assert.deepEqual(before(runs[3]!), ["r2"]);
    assert.deepEqual(before(runs[1]!), []);
    assert.deepEqual(before(runs[4]!, false), []);
  });

  it("has the newest first, and nothing for a turn that said nothing", () => {
    const said = (text: string, messageId: string | null = "m") => ({
      text,
      messageId,
      turnItemId: null,
    });
    assert.equal(
      aivaResultText(said("Tests pass."), [said("No result.", null), said("Fixed it.")]),
      "Tests pass.\n\nBefore that, for the same task:\nFixed it.",
    );
    assert.equal(aivaResultText(said("Done."), []), "Done.");
  });
});

describe("a report's text", () => {
  const task = (
    id: string,
    child: string,
    minute: number,
    result: string,
    status = "completed",
    remote = false,
  ) =>
    ({
      id,
      title: child,
      status,
      result,
      childThreadId: remote ? null : `thread:${child}`,
      ...(remote ? { remoteChild: { threadId: `thread:${child}` } } : {}),
      completedAt: DateTime.makeUnsafe(minute * 60_000),
    }) as unknown as OrchestrationV2Subagent;
  const text = (...tasks: ReadonlyArray<OrchestrationV2Subagent>) =>
    aivaReportText(
      tasks.map((row) => row.id),
      tasks,
      true,
    )!;

  it("gives every child its newest result, sharing the room when they're too long", () => {
    const tasks = Array.from({ length: 60 }, (_, index) =>
      task(`t${index}`, `kid${index}`, index, `Result ${index}: ${"é".repeat(index * 60)}`),
    );
    const report = text(...tasks);
    for (const [index] of tasks.entries()) assert.include(report, `Result ${index}: `);
    assert.include(report, "child_read with child thread:kid59 shows all of it");
    assert.notInclude(report, "child_read with child thread:kid1 ");
    assert.notInclude(report, "\uFFFD");
    assert.isBelow(Buffer.byteLength(report), 16_000 + 60 * 200);
  });

  it("keeps one line for each earlier result: what a failure or a question said, and its status", () => {
    const report = text(
      task("t1", "ann", 1, "The build broke. Then more."),
      task("t2", "ann", 2, "Disk full.\nMore.", "failed"),
      task("t3", "ann", 3, "I'm stuck here. Should I use blue?"),
      task("t5", "bob", 5, "Bob, elsewhere.", "completed", true),
      task("t4", "ann", 4, "All done.\nReally."),
    );
    assert.include(report, "in child thread thread:ann [completed]:\nAll done.\nReally.");
    assert.include(report, "- t1 [completed]\n");
    assert.include(report, "- t2 [failed]: Disk full.");
    assert.include(report, "- t3 [completed]: I'm stuck here.");
    assert.include(report, "in child thread thread:bob [completed]:\nBob, elsewhere.");
  });

  it("has a child's newest completed result too when its newest one isn't, and says once where the rest is", () => {
    const tasks = [
      task("t1", "ann", 1, "An early try. It was wrong."),
      task("t2", "ann", 2, "The real result.\nAll of it."),
      task("t3", "ann", 3, "The provider failed.", "failed"),
      task("t4", "ann", 4, "Child task ended with status interrupted.", "interrupted"),
      task("t5", "bob", 5, "Bob's first."),
      task("t6", "bob", 6, "Bob's second."),
      task("t7", "cyd", 7, "Only failed.", "failed"),
    ];
    const report = text(...tasks);
    assert.include(report, "[interrupted]:\nChild task ended with status interrupted.");
    assert.include(report, "Its newest completed result, t2:\nThe real result.\nAll of it.");
    assert.include(report, "- t3 [failed]: The provider failed.");
    assert.include(report, "- t1 [completed]\n");
    assert.notInclude(report, "- t2 ");
    assert.lengthOf(report.split("full text").slice(1), 1);
    assert.include(report, "child_read");
    assert.notInclude(text(tasks[6]!), "full text");
    // Both in the same room.
    const long = text(
      task("t1", "ann", 1, `Real: ${"é".repeat(9_000)}`),
      task("t2", "ann", 2, `Broke: ${"é".repeat(9_000)}`, "failed"),
    );
    assert.include(long, "Real: ");
    assert.include(long, "Broke: ");
    assert.isBelow(Buffer.byteLength(long), 16_000 + 1_000);
  });

  it("leaves the text to t3 without aiva.json", () => {
    assert.isUndefined(aivaReportText(["t1"], [task("t1", "ann", 1, "Done.")], false));
  });
});
