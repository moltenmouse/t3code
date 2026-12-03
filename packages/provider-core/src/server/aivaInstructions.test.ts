import { describe, expect, it } from "vite-plus/test";

import {
  AIVA_SENTENCE_REWRITES,
  AIVA_SENTENCES_KEPT,
  AIVA_TOOL_FAMILIES,
  aivaDisabledTools,
  aivaHidden,
  aivaOrchestrationSections,
  aivaToolSection,
  aivaWithoutHiddenNames,
} from "./aivaInstructions.ts";
import { T3_CODE_ORCHESTRATION_SECTIONS } from "./orchestrationInstructions.ts";

const HIDDEN = [
  "t3_thread_send",
  "t3_thread_send_attachments",
  "delegate_task",
  "task_status",
  "task_cancel",
  "create_threads",
  "t3_thread_wait",
  "t3_environment_link",
];

describe("aivaOrchestrationSections", () => {
  it("returns the sections unchanged with nothing hidden", () => {
    expect(aivaOrchestrationSections(T3_CODE_ORCHESTRATION_SECTIONS, [])).toBe(
      T3_CODE_ORCHESTRATION_SECTIONS,
    );
  });

  it("drops every bullet naming a hidden tool from t3's real sections, and nothing else", () => {
    const filtered = aivaOrchestrationSections(T3_CODE_ORCHESTRATION_SECTIONS, HIDDEN);
    const text = filtered.join("\n\n");
    for (const tool of HIDDEN) expect(text).not.toMatch(new RegExp(`\\b${tool}\\b`));
    // Unrelated guidance stays word for word.
    expect(text).toContain("Ordinary coding tasks need no T3 tools.");
    expect(text).toContain("call `request_secret`");
    expect(text).toContain("### Visuals and preview");
    expect(text).toContain("`html_preview`");
    expect(text).toContain("As a subagent or child, do the work yourself.");
    // Every kept sentence comes from upstream, word for word.
    const flat = (t: string) => t.replace(/\s+/g, " ");
    const upstream = flat(T3_CODE_ORCHESTRATION_SECTIONS.join("\n"));
    const rewritten = new Set(Object.values(AIVA_SENTENCE_REWRITES));
    for (const line of text.split("\n")) {
      for (const sentence of flat(line.replace(/^- /, "")).split(/(?<=[.!?])\s+(?=[A-Z`"(])/)) {
        if (!rewritten.has(sentence)) expect(upstream).toContain(sentence);
      }
    }
  });

  it("drops only the sentences about a hidden tool, keeping the rest of the bullet", () => {
    const text = aivaOrchestrationSections(T3_CODE_ORCHESTRATION_SECTIONS, [
      ...HIDDEN,
      "request_secret",
    ]).join("\n\n");
    expect(text).not.toContain("request_secret");
    // What followed it about the secret goes too (its sudo recipe needs the secret file)…
    expect(text).not.toContain("Not for access you have.");
    expect(text).not.toContain("sudo -S");
    // …but the bullet's advice about another tool stays.
    expect(text).toContain("- Asked only to schedule: `schedule_task` without running its prompt.");
  });

  it("keeps the guidance that still applies around hidden tools", () => {
    const text = aivaOrchestrationSections(T3_CODE_ORCHESTRATION_SECTIONS, [
      ...HIDDEN,
      "create_threads",
    ]).join("\n\n");
    expect(text).toContain("Workflow only when asked.");
    expect(text).toContain(
      "`t3_thread_launch` makes new top-level threads, only when the user asks for a new thread.",
    );
    expect(text).toContain("Worktree thread: set `workspaceStrategy`");
    expect(text).not.toContain("create_threads");
  });

  it("still finds every sentence it rewrites or keeps in t3's text", () => {
    const upstream = T3_CODE_ORCHESTRATION_SECTIONS.join("\n").replace(/\s+/g, " ");
    for (const sentence of [...Object.keys(AIVA_SENTENCE_REWRITES), ...AIVA_SENTENCES_KEPT])
      expect(upstream).toContain(sentence);
  });

  it("keeps a bullet's sentences after the hidden part once another tool comes up", () => {
    const sections = [
      "- First use `delegate_task`. It reports back. Then `html_preview` the result. Done.",
    ];
    expect(aivaOrchestrationSections(sections, HIDDEN)).toEqual([
      "- Then `html_preview` the result. Done.",
    ]);
  });

  it("drops a section whose bullets were all about hidden tools", () => {
    const sections = [
      "## Only hidden\n\n- use `delegate_task`\n- or `task_status`",
      "## Kept\n\n- `html_preview`",
    ];
    expect(aivaOrchestrationSections(sections, HIDDEN)).toEqual(["## Kept\n\n- `html_preview`"]);
  });

  it("matches whole tool names only", () => {
    const sections = ["- `t3_thread_send_attachments` here", "- `t3_thread_sender` here"];
    expect(aivaOrchestrationSections(sections, ["t3_thread_send"])).toEqual([
      "- `t3_thread_send_attachments` here",
      "- `t3_thread_sender` here",
    ]);
  });
});

// P41: what the Aiva sidecar hides of t3's app-only tools.
const APP_ONLY = [
  "html_preview",
  ...AIVA_TOOL_FAMILIES["preview_*"]!,
  "t3_preview_list",
  "t3_preview_close",
  ...AIVA_TOOL_FAMILIES["device_*"]!,
];

describe("app-only tools (P41)", () => {
  const visuals = (hidden: ReadonlyArray<string>) => {
    const text = aivaOrchestrationSections(T3_CODE_ORCHESTRATION_SECTIONS, hidden).join("\n\n");
    return text.slice(text.indexOf("### Visuals and preview"));
  };

  it("keeps html_render's guidance and drops the preview tools' from t3's real text", () => {
    const text = visuals([...HIDDEN, ...APP_ONLY]);
    expect(text).toBe(`### Visuals and preview

- Answer data with a trend or comparison with a chart and show any visual the user asks for here: pass an HTML file path or inline HTML to \`html_render\`. A screenshot on disk or a text description doesn't show it. Never start a server for it. Page tools write only on user request. Never use them to show results. Asked for an image to post, send or use elsewhere: a \`.png\` file and its path, never \`html_render\`.`);
  });

  it("leaves the visuals text as t3 wrote it while html_preview is shown", () => {
    const upstream = visuals([]);
    expect(visuals(HIDDEN)).toBe(upstream);
    expect(upstream).toContain("`html_preview`, then `html_render`");
    // Hiding only the browser keeps the html_preview sentence word for word.
    expect(visuals(AIVA_TOOL_FAMILIES["preview_*"]!)).toContain(
      "pass an HTML file path or inline HTML to `html_preview`, then `html_render`.",
    );
  });

  it("counts a family as hidden only when all of its tools are", () => {
    const preview = AIVA_TOOL_FAMILIES["preview_*"]!;
    expect(aivaHidden("preview_*", preview)).toBe(true);
    expect(aivaHidden("preview_*", preview.slice(1))).toBe(false);
    expect(aivaHidden("html_preview", ["html_preview"])).toBe(true);
    expect(aivaHidden("html_render", ["html_preview"])).toBe(false);
    const sections = [
      "- Never use `preview_*` unasked. Use them when asked.\n- Keep `schedule_task`.",
    ];
    expect(aivaOrchestrationSections(sections, preview.slice(1))).toEqual(sections);
    expect(aivaOrchestrationSections(sections, preview)).toEqual(["- Keep `schedule_task`."]);
  });

  it("drops a family's own section once the family is hidden", () => {
    expect(aivaToolSection("## Browser", "preview_*", APP_ONLY)).toBe("");
    expect(aivaToolSection("## Devices", "device_*", APP_ONLY)).toBe("");
    expect(aivaToolSection("## Devices", "device_*", ["device_list"])).toBe("## Devices");
    expect(aivaToolSection("## Browser", "preview_*", [])).toBe("## Browser");
  });

  it("lists only tools that are still there", () => {
    const text =
      "optional tools like `preview_*`, `device_*`, `html_preview`, `html_render`, `t3_thread_*`, pull requests, `schedule_task`, `request_secret`, etc.";
    expect(aivaWithoutHiddenNames(text, [...HIDDEN, ...APP_ONLY])).toBe(
      "optional tools like `html_render`, `t3_thread_*`, pull requests, `schedule_task`, `request_secret`, etc.",
    );
    expect(aivaWithoutHiddenNames(text, [])).toBe(text);
  });
});

describe("aivaDisabledTools", () => {
  it("is empty without a settings file", () => {
    expect(aivaDisabledTools({ T3CODE_AIVA_SETTINGS: "/nonexistent/aiva.json" })).toEqual([]);
  });
});
