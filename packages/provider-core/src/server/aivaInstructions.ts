// oxlint-disable effecttsgo/node-builtin-import -- read once while the instruction constants load.
/**
 * Drops the sentences of t3's agent instructions about tools hidden by `disabledTools` in
 * `aiva.json`, with the ones after that carry on about them, and bullets left empty; every other
 * word stays as upstream wrote it. Read once at load: changing the hidden tools needs a restart.
 * A family written as `preview_*` counts as hidden once all of its tools are (P41).
 */
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

const TOOL_NAME = /^[A-Za-z0-9_-]{1,128}$/;

export function aivaDisabledTools(env: NodeJS.ProcessEnv = process.env): ReadonlyArray<string> {
  const path =
    env.T3CODE_AIVA_SETTINGS?.trim() ||
    NodePath.join(env.T3CODE_HOME?.trim() || NodePath.join(NodeOS.homedir(), ".t3"), "aiva.json");
  try {
    const parsed: unknown = JSON.parse(NodeFS.readFileSync(path, "utf8"));
    const tools =
      typeof parsed === "object" && parsed !== null && "disabledTools" in parsed
        ? parsed.disabledTools
        : undefined;
    return Array.isArray(tools)
      ? tools.filter((tool): tool is string => typeof tool === "string" && TOOL_NAME.test(tool))
      : [];
  } catch {
    return [];
  }
}

/** Splits a section into blocks: each `- ` bullet with its wrapped lines, and everything else. */
function blocks(section: string): Array<string> {
  const result: Array<string> = [];
  for (const line of section.split("\n")) {
    const continuesBullet =
      result.length > 0 &&
      result[result.length - 1]!.startsWith("- ") &&
      line.trim() !== "" &&
      !line.startsWith("- ") &&
      !line.startsWith("#");
    if (continuesBullet) result[result.length - 1] += `\n${line}`;
    else result.push(line);
  }
  return result;
}

/**
 * Upstream sentences that mix a hidden tool with guidance that still applies,
 * and Aiva's version of each. Every key must still be in t3's text (a test
 * checks), so a rebase that rewords one fails instead of losing it.
 */
export const AIVA_SENTENCE_REWRITES: Readonly<Record<string, string>> = {
  "`t3_thread_launch` and `create_threads` make new top-level threads, only when the user asks for a new thread.":
    "`t3_thread_launch` makes new top-level threads, only when the user asks for a new thread.",
  // P41: with `html_preview` hidden, agents still show visuals with `html_render`.
  "Answer data with a trend or comparison with a chart and show any visual the user asks for here: pass an HTML file path or inline HTML to `html_preview`, then `html_render`.":
    "Answer data with a trend or comparison with a chart and show any visual the user asks for here: pass an HTML file path or inline HTML to `html_render`.",
};

/**
 * P41: the tool families t3's text names with a wildcard, and their tools. A family counts as hidden
 * only when every one of these is, so a tool upstream adds later brings the family's text back. A
 * test checks each list against t3's own toolkits.
 */
export const AIVA_TOOL_FAMILIES: Readonly<Record<string, ReadonlyArray<string>>> = {
  "preview_*": [
    "preview_status",
    "preview_open",
    "preview_dialog",
    "preview_navigate",
    "preview_resize",
    "preview_set_appearance",
    "preview_snapshot",
    "preview_act",
    "preview_evaluate",
    "preview_wait_for",
    "preview_recording_start",
    "preview_recording_stop",
  ],
  "device_*": ["device_list", "device_open", "device_screenshot", "device_close"],
};

/** P41: whether every tool of a wildcard family, or the one tool, is hidden. */
export function aivaHidden(name: string, disabledTools: ReadonlyArray<string>): boolean {
  const family = AIVA_TOOL_FAMILIES[name];
  return family === undefined
    ? disabledTools.includes(name)
    : family.every((tool) => disabledTools.includes(tool));
}

/** What names a hidden tool: its name, or a hidden family's wildcard. */
function mentionsOf(disabledTools: ReadonlyArray<string>): RegExp {
  const families = Object.keys(AIVA_TOOL_FAMILIES)
    .filter((family) => aivaHidden(family, disabledTools))
    .map((family) => family.replace("*", "\\*"));
  const names = [...disabledTools.map((tool) => tool.replaceAll("-", "\\-")), ...families];
  return new RegExp(`(^|[^A-Za-z0-9_])(${names.join("|")})(?![A-Za-z0-9_*])`);
}

/**
 * P41: a section about one family of tools (t3's browser or device guidance), or nothing once all
 * of the family is hidden.
 */
export function aivaToolSection(
  text: string,
  family: string,
  disabledTools: ReadonlyArray<string> = aivaDisabledTools(),
): string {
  return aivaHidden(family, disabledTools) ? "" : text;
}

/** P41: a list of backticked tool names without the hidden ones (`a`, `b`, `c` → `a`, `c`). */
export function aivaWithoutHiddenNames(
  text: string,
  disabledTools: ReadonlyArray<string> = aivaDisabledTools(),
): string {
  if (disabledTools.length === 0) return text;
  return text.replace(/`([a-z0-9_*]+)`, /g, (listed, name: string) =>
    aivaHidden(name, disabledTools) ? "" : listed,
  );
}

/** Upstream sentences kept even right after a dropped one: they stand on their own. */
export const AIVA_SENTENCES_KEPT: ReadonlyArray<string> = ["Workflow only when asked."];

/** A backticked tool-like name (`schedule_task`): where a bullet moves on to another tool. */
const NAMES_A_TOOL = /`[a-z][a-z0-9]*(?:_[a-z0-9]+)+`/;

/**
 * A bullet without the sentences about hidden tools, or null when nothing is left.
 * "- A secret: call `x` yourself. Pass its ref on. When asked only to schedule, `schedule_task`…"
 * with `x` hidden keeps "- When asked only to schedule, `schedule_task`…".
 */
function withoutHidden(bullet: string, mentions: RegExp): string | null {
  if (!mentions.test(bullet)) return bullet;
  const body = bullet.slice(2).replace(/\s+/g, " ").trim();
  const sentences = body.split(/(?<=[.!?])\s+(?=[A-Z`"(])/);
  const kept: Array<string> = [];
  let dropping = false;
  for (const raw of sentences) {
    // P41: a sentence is rewritten only when it names a hidden tool.
    const sentence = mentions.test(raw) ? (AIVA_SENTENCE_REWRITES[raw] ?? raw) : raw;
    if (mentions.test(sentence)) dropping = true;
    else if (NAMES_A_TOOL.test(sentence)) dropping = false;
    if (!dropping || AIVA_SENTENCES_KEPT.includes(sentence)) kept.push(sentence);
  }
  return kept.length === 0 ? null : `- ${kept.join(" ")}`;
}

export function aivaOrchestrationSections(
  sections: ReadonlyArray<string>,
  disabledTools: ReadonlyArray<string> = aivaDisabledTools(),
): ReadonlyArray<string> {
  if (disabledTools.length === 0) return sections;
  const mentions = mentionsOf(disabledTools);
  const isBullet = (block: string) => block.startsWith("- ");
  return sections.flatMap((section) => {
    const all = blocks(section);
    const kept = all.flatMap((block) => {
      if (!isBullet(block)) return [block];
      const left = withoutHidden(block, mentions);
      return left === null ? [] : [left];
    });
    // A section whose bullets all went is about hidden tools only; drop its heading too.
    if (all.some(isBullet) && !kept.some(isBullet)) return [];
    const text = kept.join("\n").replace(/\n{3,}/g, "\n\n");
    return text.trim() === "" ? [] : [text];
  });
}
