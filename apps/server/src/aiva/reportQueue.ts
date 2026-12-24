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
 * A waiting report's text: each sub-session's newest result, all of it while there's room and else its share, then a
 * line for each earlier one. No result is left out: the ones that didn't fit say where the rest is.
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
  // Short results leave their room to the long ones.
  const sizes = [...children.values()]
    .map(([newest]) => Buffer.byteLength(newest!.result ?? ""))
    .toSorted((a, b) => a - b);
  let room = REPORT_BYTES;
  let share = REPORT_BYTES;
  for (const [index, size] of sizes.entries()) {
    share = Math.floor(room / (sizes.length - index));
    if (size > share) break;
    room -= size;
    share = REPORT_BYTES;
  }
  return [...children]
    .map(([thread, [newest, ...earlier]]) => {
      const { id, title, status, result } = newest!;
      const label = `Delegated task ${id}${title === null ? "" : ` (${title})`} in child thread ${thread} [${status}]`;
      const whole = result ?? "";
      const shown = fitting(whole, share);
      const cut =
        shown === whole ? "" : `\n(Cut. child_read with child ${thread} shows all of it.)`;
      return [
        whole === "" ? `${label}.` : `${label}:\n${shown}${cut}`,
        ...(earlier.length === 0
          ? []
          : ["Earlier from the same child:", ...earlier.map(earlierLine)]),
      ].join("\n");
    })
    .join("\n\n");
}
