import { assert, describe, it } from "@effect/vitest";
import {
  type MessageId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { delegatedTaskResultRun } from "../orchestration-v2/RestartBackgroundNote.ts";
import {
  aivaDecidingRun,
  aivaPersonFirst,
  aivaReportText,
  aivaResultText,
  aivaRunsHeard,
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

describe("a task with turns for others' mail", () => {
  const run = (ordinal: number, message: string, status = "completed", started = true) =>
    ({
      id: `r${ordinal}`,
      ordinal,
      status,
      startedAt: started ? DateTime.makeUnsafe(ordinal) : null,
      userMessageId: `message:mcp:test:thread-send:${message}`,
    }) as unknown as OrchestrationV2Run;

  it("ends as its own turn did, or as the mail's that answered it", () => {
    const ends = (runs: ReadonlyArray<OrchestrationV2Run>, answered: ReadonlyArray<string> = []) =>
      String(aivaDecidingRun(delegatedTaskResultRun(runs)!, runs, new Set(answered), true).id);
    const asked = run(1, "task");
    const failed = run(2, "aiva-quiet-a", "failed");
    assert.equal(ends([asked, failed]), "r1");
    // Written into it, but the task was there before.
    assert.equal(ends([asked, failed], ["r2"]), "r1");
    // The mail's turn was given the task: it took the message, or t3 sent that again as the next.
    const held = { ...run(3, "task", "queued", false), queueHeld: true };
    assert.equal(ends([failed], ["r2"]), "r2");
    assert.equal(ends([failed, held]), "r3");
    assert.equal(ends([failed, run(3, "task", "cancelled", false)]), "r3");
    assert.equal(ends([failed, run(3, "task", "cancelled", false)], ["r2"]), "r2");
    // Nothing else is left of it.
    assert.equal(ends([failed]), "r2");
    assert.equal(
      String(aivaDecidingRun(failed, [asked, failed], new Set<string>(), false).id),
      "r2",
    );
  });

  it("is told in its own turn's words, those since, and every answer", () => {
    const runs = [
      run(1, "aiva-quiet-a"),
      run(2, "aiva-quiet-b"),
      run(3, "task"),
      run(4, "aiva-quiet-c", "failed"),
      run(5, "monitor"),
      run(6, "aiva-quiet-d"),
    ];
    const heard = (answered: ReadonlyArray<string>, enabled = true) =>
      aivaRunsHeard(runs[2]!, runs, new Set(["r5"]), new Set(answered), enabled).map((row) =>
        String(row.id),
      );
    assert.deepEqual(heard([]), ["r6", "r3"]);
    assert.deepEqual(heard(["r1", "r4"]), ["r6", "r4", "r3", "r1"]);
    assert.deepEqual(heard(["r1"], false), ["r3"]);
  });

  it("has the newest first, and nothing for a turn that said nothing", () => {
    const said = (text: string, messageId: string | null = "m") => ({
      text,
      messageId,
      turnItemId: null,
    });
    const own = said("Fixed it.");
    assert.equal(
      aivaResultText(own, [said("Tests pass."), said("No result.", null), own]),
      "Tests pass.\n\nBefore that, for the same task:\nFixed it.",
    );
    const nothing = said("No result.", null);
    assert.equal(aivaResultText(nothing, [nothing]), "No result.");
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
