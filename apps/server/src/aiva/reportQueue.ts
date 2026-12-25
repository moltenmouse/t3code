/**
 * P51: a session with many sub-sessions hears what it asked for, and its person gets through. The Aiva sidecar
 * says what a wake is in the request id it sends it with, which t3 keeps in the message's id. Off without aiva.json.
 */
import type {
  MessageId,
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  OrchestrationV2Subagent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { loadAivaSettings } from "./settings.ts";

const enabledNow = () => loadAivaSettings() !== null;

/** Whether reports waiting for a session become one message. */
export const aivaReportsJoin = (enabled: boolean = enabledNow()): boolean => enabled;

/** The request id of an MCP `t3_thread_send`, from its message id (`message:mcp:<namespace>:thread-send:<key>`). */
function sendKey(id: MessageId | undefined): string | undefined {
  const parts = id?.split(":");
  return parts?.length === 5 && parts[1] === "mcp" && parts[3] === "thread-send"
    ? parts[4]
    : undefined;
}

/** A wake for mail none of which is from the session's parent: its turn isn't the parent's business. */
export const isAivaQuietSend = (
  id: MessageId | undefined,
  enabled: boolean = enabledNow(),
): boolean => enabled && sendKey(id)?.startsWith("aiva-quiet-") === true;

/**
 * What a task that ended in a turn others' mail started had said before: its runs back to the last one that had
 * another cause, newest first. `acknowledged` only took note of something and are passed over, as t3 does.
 */
export function aivaRunsBeforeQuiet(
  last: OrchestrationV2Run,
  taskRuns: ReadonlyArray<OrchestrationV2Run>,
  acknowledged: ReadonlySet<string>,
  enabled: boolean = enabledNow(),
): ReadonlyArray<OrchestrationV2Run> {
  if (!isAivaQuietSend(last.userMessageId, enabled)) return [];
  const earlier = taskRuns
    .filter(
      (run) =>
        run.ordinal < last.ordinal &&
        run.startedAt !== null &&
        run.status !== "rolled_back" &&
        !acknowledged.has(run.id),
    )
    .toSorted((a, b) => b.ordinal - a.ordinal);
  const end = earlier.findIndex((run) => !isAivaQuietSend(run.userMessageId, enabled));
  return end === -1 ? earlier : earlier.slice(0, end + 1);
}

type RunResult = {
  readonly text: string;
  readonly messageId: string | null;
  readonly turnItemId: string | null;
};

/** A task's result: its last turn's, then what it said in the turns before (`aivaRunsBeforeQuiet`), if anything. */
export const aivaResultText = (last: RunResult, before: ReadonlyArray<RunResult>): string =>
  [
    last.text,
    ...before
      .filter(
        (result) =>
          (result.messageId !== null || result.turnItemId !== null) && result.text !== last.text,
      )
      .map((result) => `Before that, for the same task:\n${result.text}`),
  ].join("\n\n");

/** Any wake the sidecar sends: mail, CI, a pull request, a decision… */
const isAivaWake = (id: MessageId | undefined): boolean =>
  /^aiva-(wake|quiet)-/.test(sendKey(id) ?? "");

/** A wake Aiva took back while it was queued: it sends another when the session can take it. */
export const aivaWithdrawnWake = (
  run: Pick<OrchestrationV2Run, "status" | "startedAt" | "userMessageId">,
  enabled: boolean = enabledNow(),
): boolean =>
  enabled && run.status === "cancelled" && run.startedAt === null && isAivaWake(run.userMessageId);

type QueuedMessage = Pick<
  OrchestrationV2ConversationMessage,
  "id" | "createdBy" | "notification" | "delegatedCompletion" | "scheduledTaskId"
>;

const isAutomatic = (message: QueuedMessage | undefined): boolean =>
  message !== undefined &&
  (message.notification !== undefined ||
    message.delegatedCompletion !== undefined ||
    message.scheduledTaskId !== undefined ||
    isAivaWake(message.id));

/** A message a person wrote, not one t3, Aiva or an agent sent. */
export const isAivaPersonMessage = (
  message: QueuedMessage | undefined,
  enabled: boolean = enabledNow(),
): boolean => enabled && message?.createdBy === "user" && !isAutomatic(message);

/** The queue with every automatic message behind the last one a person wrote; otherwise in the order it had. */
export function aivaPersonFirst(
  queued: ReadonlyArray<OrchestrationV2Run>,
  messages: ReadonlyArray<QueuedMessage>,
  enabled: boolean = enabledNow(),
): ReadonlyArray<OrchestrationV2Run> {
  if (!enabled || queued.length < 2) return queued;
  const ids = new Set(queued.map((run) => run.userMessageId));
  const byId = new Map(messages.flatMap((row) => (ids.has(row.id) ? [[row.id, row]] : [])));
  const messageOf = (run: OrchestrationV2Run) => byId.get(run.userMessageId);
  const last = queued.findLastIndex((run) => isAivaPersonMessage(messageOf(run), enabled));
  const ahead = queued.slice(0, last + 1);
  return [
    ...ahead.filter((run) => !isAutomatic(messageOf(run))),
    ...ahead.filter((run) => isAutomatic(messageOf(run))),
    ...queued.slice(last + 1),
  ];
}

const REPORT_BYTES = 16_000;
const SENTENCE_CHARS = 200;

type ReportedTask = Pick<
  OrchestrationV2Subagent,
  "id" | "title" | "status" | "result" | "childThreadId" | "remoteChild" | "completedAt"
>;

const endedAt = (task: ReportedTask) =>
  task.completedAt === null ? 0 : DateTime.toEpochMillis(task.completedAt);

/** The start of `text` that fits in `bytes`. */
function fitting(text: string, bytes: number): string {
  if (Buffer.byteLength(text) <= bytes) return text;
  return Buffer.from(text)
    .subarray(0, Math.max(0, bytes))
    .toString("utf8")
    .replace(/\uFFFD+$/, "");
}

/** An earlier result in one line: its status, and what a failure or a question said. */
function earlierLine(task: ReportedTask): string {
  const result = task.result?.trim() ?? "";
  const says = task.status !== "completed" || /\?["')*_\s]*(\n|$)/.test(result);
  const sentence = /^[^\n]*?[.!?](?=\s|$)|^[^\n]*/.exec(result)?.[0] ?? "";
  return `- ${task.id} [${task.status}]${says && sentence !== "" ? `: ${sentence.slice(0, SENTENCE_CHARS)}` : ""}`;
}

/**
 * A waiting report's text: each sub-session's newest result, and its newest completed one if that isn't it, all of
 * it while there's room and else its share; then a line for each earlier one. No result is left out: where one is
 * cut or has only a line, it says where the rest is.
 */
export function aivaReportText(
  taskIds: ReadonlyArray<string>,
  tasks: ReadonlyArray<ReportedTask>,
  enabled: boolean = enabledNow(),
): string | undefined {
  if (!enabled) return undefined;
  const wanted = new Set(taskIds);
  const reported = tasks.filter((task) => wanted.has(task.id));
  if (reported.length < wanted.size) return undefined;
  const children = new Map<string, Array<ReportedTask>>();
  for (const task of reported.toSorted((a, b) => endedAt(a) - endedAt(b))) {
    const thread = task.childThreadId ?? task.remoteChild?.threadId ?? task.id;
    children.set(thread, [task, ...(children.get(thread) ?? [])]);
  }
  const reports = [...children].map(([thread, results]) => {
    const completed = results.find((task) => task.status === "completed");
    const shown = results.filter((task, index) => index === 0 || task === completed);
    return { thread, shown, earlier: results.filter((task) => !shown.includes(task)) };
  });
  // Short results leave their room to the long ones.
  const sizes = reports
    .flatMap(({ shown }) => shown.map((task) => Buffer.byteLength(task.result ?? "")))
    .toSorted((a, b) => a - b);
  let room = REPORT_BYTES;
  let share = REPORT_BYTES;
  for (const [index, size] of sizes.entries()) {
    share = Math.floor(room / (sizes.length - index));
    if (size > share) break;
    room -= size;
    share = REPORT_BYTES;
  }
  const texts = reports.map(({ thread, shown, earlier }) =>
    [
      ...shown.map(({ id, title, status, result }, index) => {
        const label =
          index === 0
            ? `Delegated task ${id}${title === null ? "" : ` (${title})`} in child thread ${thread} [${status}]`
            : `Its newest completed result, ${id}`;
        const whole = result ?? "";
        const fits = fitting(whole, share);
        const cut =
          fits === whole ? "" : `\n(Cut. child_read with child ${thread} shows all of it.)`;
        return whole === "" ? `${label}.` : `${label}:\n${fits}${cut}`;
      }),
      ...(earlier.length === 0
        ? []
        : ["Earlier from the same child:", ...earlier.map(earlierLine)]),
    ].join("\n"),
  );
  return [
    ...texts,
    ...(reports.some(({ earlier }) => earlier.length > 0)
      ? ["(child_read with a child's thread shows the full text of its earlier results.)"]
      : []),
  ].join("\n\n");
}
