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

import { delegatedTaskResultRun } from "../orchestration-v2/RestartBackgroundNote.ts";
import { loadAivaSettings } from "./settings.ts";

const enabledNow = () => loadAivaSettings() !== null;

/** Whether reports waiting for a session become one message. */
export const aivaReportsJoin = (enabled: boolean = enabledNow()): boolean => enabled;

/** P57: a report the agent hadn't read when its turn was stopped waits, held, until another turn has run. */
export const aivaKeepsStoppedReport = (
  message: Pick<OrchestrationV2ConversationMessage, "delegatedCompletion">,
  enabled: boolean = enabledNow(),
): boolean => enabled && message.delegatedCompletion !== undefined;

/** AIV-1004: whether a turn's report still goes out: a Stop closes its books, but keeps what was finished. */
export const aivaStillReports = (
  cohort: OrchestrationV2Run["delegatedCompletion"],
  enabled: boolean = enabledNow(),
): boolean => cohort?.disposition === "open" || (enabled && cohort?.disposition === "stopped");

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

/** Whether others' mail started this turn, or the one it continues after a restart. */
export function aivaQuietRun(
  run: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
  enabled: boolean = enabledNow(),
): boolean {
  const seen = new Set<string>();
  for (let at: OrchestrationV2Run | undefined = run; at !== undefined && !seen.has(at.id);) {
    if (isAivaQuietSend(at.userMessageId, enabled)) return true;
    seen.add(at.id);
    const source: string | undefined = at.restartContinuationOfRunId;
    at = runs.find((candidate) => candidate.id === source);
  }
  return false;
}

/**
 * The run a task ends as. Others' mail doesn't decide it, only what the task itself was for: its own turns, or the
 * mail's turn that was given it, if that took the message (`answered`) rather than have it sent again.
 */
export function aivaDecidingRun(
  latest: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
  answered: ReadonlySet<string>,
  enabled: boolean = enabledNow(),
): OrchestrationV2Run {
  if (!enabled) return latest;
  const isQuiet = (run: OrchestrationV2Run) => aivaQuietRun(run, runs, enabled);
  const own = runs.filter((run) => !isQuiet(run));
  const deciding = runs.filter(
    (run) =>
      !isQuiet(run) ||
      (answered.has(run.id) &&
        !own.some((other) => other.startedAt !== null && other.ordinal < run.ordinal)),
  );
  if (deciding.some((run) => run.id === latest.id)) return latest;
  return delegatedTaskResultRun(deciding) ?? latest;
}

/**
 * The runs a task's result quotes, newest first: the one it ends as, what was said since in turns that others' mail
 * started, as the task's own work can end in one, and any such turn that answered somebody (`answered`).
 * `acknowledged` only took note of something and are passed over, as t3 does.
 */
export function aivaRunsHeard(
  deciding: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
  acknowledged: ReadonlySet<string>,
  answered: ReadonlySet<string>,
  enabled: boolean = enabledNow(),
): ReadonlyArray<OrchestrationV2Run> {
  if (!enabled) return [deciding];
  return [
    deciding,
    ...runs.filter(
      (run) =>
        run.id !== deciding.id &&
        run.startedAt !== null &&
        !acknowledged.has(run.id) &&
        (answered.has(run.id) ||
          (run.ordinal > deciding.ordinal &&
            run.status === "completed" &&
            aivaQuietRun(run, runs, enabled))),
    ),
  ].toSorted((a, b) => b.ordinal - a.ordinal);
}

type RunResult = {
  readonly text: string;
  readonly messageId: string | null;
  readonly turnItemId: string | null;
};

/** A task's result: what its turns said (`aivaRunsHeard`), newest first, or `result` when none said anything. */
export function aivaResultText(result: RunResult, heard: ReadonlyArray<RunResult>): string {
  const texts = new Set(
    heard
      .filter(({ messageId, turnItemId }) => messageId !== null || turnItemId !== null)
      .map(({ text }) => text),
  );
  const [newest = result.text, ...before] = texts;
  return [newest, ...before.map((text) => `Before that, for the same task:\n${text}`)].join("\n\n");
}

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
