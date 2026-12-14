// oxlint-disable effecttsgo/node-builtin-import -- tests write a stand-in Codex CLI and its catalog directly.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterAll, describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import type { ModelSelection, ServerProviderModel } from "@t3tools/contracts";

import {
  applyCodexContextWindows,
  codexContextWindowConfig,
  codexContextWindowDescriptor,
  CodexContextWindows,
  codexSelectionContextWindow,
  contextWindowTokens,
  parseCodexCatalogWindows,
  readCodexCatalogWindows,
  rememberCodexCatalogWindows,
} from "./codexContextWindow.ts";

// As `codex debug models` (Codex 0.177.3) gives them: Astra 272k up to 872k, Sol 500k up to 872k, and two with no room.
const CATALOG = {
  models: [
    { slug: "gpt-6.3-astra", context_window: 272_000, max_context_window: 872_000 },
    { slug: "gpt-6.2-sol", context_window: 500_000, max_context_window: 872_000 },
    { slug: "gpt-daybreak-red-latest", context_window: 372_000, max_context_window: 372_000 },
    { slug: "gpt-5.5", context_window: 272_000 },
    { slug: "", context_window: 1 },
    { slug: "no-window" },
  ],
};

const model = (slug: string): ServerProviderModel => ({
  slug,
  name: slug,
  isCustom: false,
  capabilities: {
    optionDescriptors: [
      {
        id: "reasoningEffort",
        label: "Reasoning",
        type: "select",
        options: [{ id: "medium", label: "Medium", isDefault: true }],
        currentValue: "medium",
      },
    ],
  },
});

const selection = (slug: string, window?: string): ModelSelection =>
  ({
    instanceId: "codex",
    model: slug,
    ...(window === undefined ? {} : { options: [{ id: "contextWindow", value: window }] }),
  }) as unknown as ModelSelection;

describe("P49 Codex context window", () => {
  const windows = parseCodexCatalogWindows(JSON.stringify(CATALOG));
  const models = applyCodexContextWindows(
    ["gpt-6.3-astra", "gpt-6.2-sol", "gpt-daybreak-red-latest", "gpt-5.5", "custom"].map(model),
    windows,
  );

  it("reads each model's default and maximum window from Codex's catalog", () => {
    expect([...windows]).toEqual([
      ["gpt-6.3-astra", { contextWindow: 272_000, maxContextWindow: 872_000 }],
      ["gpt-6.2-sol", { contextWindow: 500_000, maxContextWindow: 872_000 }],
      ["gpt-daybreak-red-latest", { contextWindow: 372_000, maxContextWindow: 372_000 }],
      ["gpt-5.5", { contextWindow: 272_000, maxContextWindow: 272_000 }],
    ]);
    expect(parseCodexCatalogWindows("not json").size).toBe(0);
    expect(parseCodexCatalogWindows(JSON.stringify({ data: [] })).size).toBe(0);
  });

  it("offers the default, then 500k, 800k and 1M up to the model's maximum", () => {
    expect(
      codexContextWindowDescriptor({ contextWindow: 272_000, maxContextWindow: 872_000 }),
    ).toEqual({
      id: "contextWindow",
      label: "Context Window",
      type: "select",
      options: [
        { id: "272k", label: "272k", isDefault: true },
        { id: "500k", label: "500k" },
        { id: "800k", label: "800k" },
      ],
      currentValue: "272k",
    });
    const sol = codexContextWindowDescriptor({
      contextWindow: 500_000,
      maxContextWindow: 2_000_000,
    });
    expect(sol?.type === "select" ? sol.options.map((o) => [o.id, o.label]) : []).toEqual([
      ["500k", "500k"],
      ["800k", "800k"],
      ["1m", "1M"],
    ]);
    expect(
      codexContextWindowDescriptor({ contextWindow: 372_000, maxContextWindow: 372_000 }),
    ).toBeUndefined();
  });

  it("adds the option beside the model's own, only where there's a choice", () => {
    const ids = (slug: string) =>
      models.find((m) => m.slug === slug)?.capabilities?.optionDescriptors?.map((d) => d.id);
    expect(ids("gpt-6.3-astra")).toEqual(["reasoningEffort", "contextWindow"]);
    expect(ids("gpt-6.2-sol")).toEqual(["reasoningEffort", "contextWindow"]);
    expect(ids("gpt-daybreak-red-latest")).toEqual(["reasoningEffort"]);
    expect(ids("gpt-5.5")).toEqual(["reasoningEffort"]);
    expect(ids("custom")).toEqual(["reasoningEffort"]);
    expect(applyCodexContextWindows(models, windows)).toEqual(models);
    expect(applyCodexContextWindows(models, undefined)).toBe(models);
  });

  it("sends the session's chosen window, its model's default included, and none before any choice", () => {
    expect(codexSelectionContextWindow(selection("gpt-6.3-astra", "800k"), models, windows)).toBe(
      800_000,
    );
    expect(codexSelectionContextWindow(selection("gpt-6.3-astra", "500k"), models, windows)).toBe(
      500_000,
    );
    // "272k (default)" chosen: sent as 272k, so a `model_context_window` in Codex's own config can't change it.
    expect(codexSelectionContextWindow(selection("gpt-6.3-astra", "272k"), models, windows)).toBe(
      272_000,
    );
    expect(codexSelectionContextWindow(selection("gpt-6.2-sol", "500k"), models, windows)).toBe(
      500_000,
    );
    // No choice yet: Codex's own.
    expect(
      codexSelectionContextWindow(selection("gpt-6.3-astra"), models, windows),
    ).toBeUndefined();
    // A model without the option, an unknown model, no selection.
    expect(
      codexSelectionContextWindow(selection("gpt-daybreak-red-latest", "800k"), models, windows),
    ).toBeUndefined();
    expect(
      codexSelectionContextWindow(selection("gpt-9", "800k"), models, windows),
    ).toBeUndefined();
    expect(codexSelectionContextWindow(undefined, models, windows)).toBeUndefined();
  });

  it("never sends more than the model's current maximum", () => {
    // A choice from an older, larger catalog (1M, when Astra's maximum was 1.2M) runs on today's 872k.
    expect(codexSelectionContextWindow(selection("gpt-6.3-astra", "1m"), models, windows)).toBe(
      872_000,
    );
    // Options made from the stale catalog still listed 1M; the current limits clamp it.
    const stale = applyCodexContextWindows(
      [model("gpt-6.3-astra")],
      new Map([["gpt-6.3-astra", { contextWindow: 272_000, maxContextWindow: 1_200_000 }]]),
    );
    expect(codexSelectionContextWindow(selection("gpt-6.3-astra", "1m"), stale, windows)).toBe(
      872_000,
    );
    // Without limits for the model: its largest option.
    expect(codexSelectionContextWindow(selection("gpt-6.3-astra", "1m"), models, new Map())).toBe(
      800_000,
    );
  });

  it("clamps to the limits of the catalog the probe read last", () => {
    rememberCodexCatalogWindows(
      new Map([["gpt-6.3-astra", { contextWindow: 272_000, maxContextWindow: 600_000 }]]),
    );
    expect(codexSelectionContextWindow(selection("gpt-6.3-astra", "800k"), models)).toBe(600_000);
    rememberCodexCatalogWindows(new Map());
    expect(codexSelectionContextWindow(selection("gpt-6.3-astra", "800k"), models)).toBe(600_000);
    rememberCodexCatalogWindows(windows);
    expect(codexSelectionContextWindow(selection("gpt-6.3-astra", "800k"), models)).toBe(800_000);
  });

  it("puts the window in the thread's own config, and nothing for Codex's own", () => {
    expect(codexContextWindowConfig(800_000)).toEqual({ model_context_window: 800_000 });
    expect(codexContextWindowConfig(undefined)).toEqual({});
    expect([
      contextWindowTokens("800k"),
      contextWindowTokens("1M"),
      contextWindowTokens("x"),
    ]).toEqual([800_000, 1_000_000, undefined]);
  });

  it("reloads a loaded thread only when its next turn wants another window", () => {
    const tracker = new CodexContextWindows(true);
    expect(tracker.wanted(selection("gpt-6.3-astra", "800k"), models)).toBe(800_000);
    // Never loaded with one: Codex's own, so only a chosen window reloads it.
    expect(tracker.needsReload("thread-a", undefined)).toBe(false);
    expect(tracker.needsReload("thread-a", 800_000)).toBe(true);
    tracker.started("thread-a", { model_context_window: 800_000, other: 1 });
    expect(tracker.needsReload("thread-a", 800_000)).toBe(false);
    expect(tracker.needsReload("thread-a", 500_000)).toBe(true);
    expect(tracker.needsReload("thread-a", undefined)).toBe(true);
    // Another thread on the same app-server is untouched.
    expect(tracker.needsReload("thread-b", undefined)).toBe(false);
  });

  it("knows a resume of a thread still loaded keeps the window it was loaded with", () => {
    const tracker = new CodexContextWindows(true);
    tracker.started("thread-a", { model_context_window: 800_000 });
    // t3 resumes a loaded thread in place when its selection changes; Codex ignores that resume's config.
    tracker.resumed("thread-a", { model_context_window: 500_000 });
    expect(tracker.needsReload("thread-a", 500_000)).toBe(true);
    // Unloaded first (the turn's reload, or Codex closing it), the resume loads it with the new window.
    tracker.unloaded("thread-a");
    tracker.resumed("thread-a", { model_context_window: 500_000 });
    expect(tracker.needsReload("thread-a", 500_000)).toBe(false);
    tracker.unloaded("thread-a");
    tracker.resumed("thread-a", {});
    expect(tracker.needsReload("thread-a", undefined)).toBe(false);
    expect(tracker.needsReload("thread-a", 800_000)).toBe(true);
  });

  it("does nothing without aiva.json", () => {
    const off = new CodexContextWindows(false);
    expect(off.wanted(selection("gpt-6.3-astra", "800k"), models)).toBeUndefined();
    off.started("thread-a", { model_context_window: 800_000 });
    expect(off.needsReload("thread-a", undefined)).toBe(false);
  });
});

describe("P49 reading Codex's catalog", () => {
  const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-p49-"));
  afterAll(() => NodeFS.rmSync(root, { recursive: true, force: true }));
  const home = NodePath.join(root, "codex-home");
  NodeFS.mkdirSync(home);
  // The login's catalog from the backend: newer Astra numbers, and a model the CLI doesn't know yet.
  NodeFS.writeFileSync(
    NodePath.join(home, "models_cache.json"),
    JSON.stringify({
      fetched_at: "2026-12-13T21:00:00Z",
      models: [
        { slug: "gpt-6.3-astra", context_window: 300_000, max_context_window: 900_000 },
        { slug: "gpt-reserve", context_window: 272_000, max_context_window: 872_000 },
      ],
    }),
  );
  const cli = NodePath.join(root, "codex");
  const args = NodePath.join(root, "args.txt");
  NodeFS.writeFileSync(
    cli,
    `#!/bin/sh\necho "$@" > ${JSON.stringify(args)}\ncat ${JSON.stringify(NodePath.join(root, "bundled.json"))}\n`,
    { mode: 0o755 },
  );
  NodeFS.writeFileSync(NodePath.join(root, "bundled.json"), JSON.stringify(CATALOG));
  const read = (enabled: boolean, codexHome: string | undefined = home) =>
    readCodexCatalogWindows({
      codexHome,
      binaryPath: cli,
      cwd: root,
      environment: { PATH: process.env.PATH ?? "" },
      enabled,
    }).pipe(Effect.provide(NodeServices.layer));

  it.effect("takes the login's cached catalog first, then the CLI's built-in one", () =>
    Effect.gen(function* () {
      const windows = yield* read(true);
      expect(windows.get("gpt-6.3-astra")).toEqual({
        contextWindow: 300_000,
        maxContextWindow: 900_000,
      });
      expect(windows.get("gpt-reserve")).toEqual({
        contextWindow: 272_000,
        maxContextWindow: 872_000,
      });
      expect(windows.get("gpt-6.2-sol")).toEqual({
        contextWindow: 500_000,
        maxContextWindow: 872_000,
      });
      expect(NodeFS.readFileSync(args, "utf8").trim()).toBe("debug models --bundled");
    }),
  );

  it.effect("reads only the CLI's when the home has no cache, and nothing when off", () =>
    Effect.gen(function* () {
      const bundledOnly = yield* read(true, NodePath.join(root, "missing"));
      expect(bundledOnly.get("gpt-6.3-astra")).toEqual({
        contextWindow: 272_000,
        maxContextWindow: 872_000,
      });
      expect((yield* read(false)).size).toBe(0);
    }),
  );
});
