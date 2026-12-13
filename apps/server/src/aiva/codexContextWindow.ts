/**
 * P49 (AIV-868): a context window option per Codex model, from Codex's catalog, sent as that thread's own
 * `model_context_window` (Codex's setting is global). A loaded thread ignores a resume's config, so a change
 * applies by unloading the thread and resuming it before the next turn. Off without `aiva.json`.
 */
import type {
  ModelSelection,
  ProviderOptionDescriptor,
  ServerProviderModel,
} from "@t3tools/contracts";
import { spawnAndCollect } from "@t3tools/provider-core/server/snapshotProbe";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as ChildProcess from "effect/process/ChildProcess";

import { loadAivaSettings } from "./settings.ts";

const CODEX_CONTEXT_WINDOW_OPTION = "contextWindow";

/** The windows offered above a model's default, up to its maximum. */
const CONTEXT_WINDOW_STEPS: ReadonlyArray<number> = [500_000, 800_000, 1_000_000];

export interface CodexCatalogWindow {
  readonly contextWindow: number;
  readonly maxContextWindow: number;
}

export type CodexCatalogWindows = ReadonlyMap<string, CodexCatalogWindow>;

const positive = (value: unknown): number | undefined =>
  typeof value === "number" && Number.isSafeInteger(value) && value > 0 ? value : undefined;

/** The windows in a Codex catalog's JSON (`models_cache.json`, `codex debug models`): by model slug. */
export function parseCodexCatalogWindows(
  text: string | null | undefined,
): Map<string, CodexCatalogWindow> {
  const windows = new Map<string, CodexCatalogWindow>();
  if (!text) return windows;
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return windows;
  }
  const models = (parsed as { readonly models?: unknown } | null)?.models;
  if (!Array.isArray(models)) return windows;
  for (const model of models) {
    const slug = (model as { readonly slug?: unknown })?.slug;
    const contextWindow = positive(
      (model as { readonly context_window?: unknown })?.context_window,
    );
    if (typeof slug !== "string" || slug.length === 0 || contextWindow === undefined) continue;
    const max = positive((model as { readonly max_context_window?: unknown })?.max_context_window);
    windows.set(slug, {
      contextWindow,
      maxContextWindow: Math.max(max ?? contextWindow, contextWindow),
    });
  }
  return windows;
}

/** A window as t3's other context window options name it: "272k", "1m" (id) and "272k", "1M" (label). */
function contextWindowId(tokens: number): string {
  return tokens % 1_000_000 === 0 ? `${tokens / 1_000_000}m` : `${Math.round(tokens / 1_000)}k`;
}

function contextWindowLabel(tokens: number): string {
  return contextWindowId(tokens).replace(/m$/, "M");
}

/** "800k" → 800000, "1m" → 1000000; anything else none. */
export function contextWindowTokens(id: string | undefined): number | undefined {
  const match = /^(\d+)([km])$/i.exec(id?.trim() ?? "");
  if (match === null) return undefined;
  const tokens = Number(match[1]) * (match[2]?.toLowerCase() === "m" ? 1_000_000 : 1_000);
  return Number.isSafeInteger(tokens) && tokens > 0 ? tokens : undefined;
}

/** A model's context window option: its default, then the steps up to its maximum; none when it has no choice. */
export function codexContextWindowDescriptor(
  window: CodexCatalogWindow,
): ProviderOptionDescriptor | undefined {
  const larger = CONTEXT_WINDOW_STEPS.filter(
    (tokens) => tokens > window.contextWindow && tokens <= window.maxContextWindow,
  );
  if (larger.length === 0) return undefined;
  const defaultId = contextWindowId(window.contextWindow);
  return {
    id: CODEX_CONTEXT_WINDOW_OPTION,
    label: "Context Window",
    type: "select",
    options: [
      { id: defaultId, label: contextWindowLabel(window.contextWindow), isDefault: true },
      ...larger.map((tokens) => ({
        id: contextWindowId(tokens),
        label: contextWindowLabel(tokens),
      })),
    ],
    currentValue: defaultId,
  };
}

/** Each listed model the catalog has a choice for gets its context window option. */
export function applyCodexContextWindows(
  models: ReadonlyArray<ServerProviderModel>,
  windows: CodexCatalogWindows | undefined,
): ReadonlyArray<ServerProviderModel> {
  if (windows === undefined || windows.size === 0) return models;
  return models.map((model) => {
    const window = windows.get(model.slug);
    const descriptors = model.capabilities?.optionDescriptors ?? [];
    if (window === undefined || descriptors.some((d) => d.id === CODEX_CONTEXT_WINDOW_OPTION)) {
      return model;
    }
    const descriptor = codexContextWindowDescriptor(window);
    if (descriptor === undefined) return model;
    return {
      ...model,
      capabilities: {
        ...model.capabilities,
        optionDescriptors: [...descriptors, descriptor],
      },
    };
  });
}

// The latest catalog windows the probe read, by model: what a value sent is clamped to.
let latestWindows: CodexCatalogWindows = new Map();

/** Keeps the windows of the catalog the probe just read (each probe replaces the last). */
export function rememberCodexCatalogWindows(windows: CodexCatalogWindows): void {
  if (windows.size > 0) latestWindows = new Map(windows);
}

/**
 * The `model_context_window` a thread on this selection runs with: once the session has chosen a window, that window,
 * its model's default included (so the window shown is the one used, whatever Codex's own config says), never more
 * than the model's current maximum; none before any choice (Codex's own).
 */
export function codexSelectionContextWindow(
  modelSelection: ModelSelection | undefined,
  models: ReadonlyArray<ServerProviderModel>,
  windows: CodexCatalogWindows = latestWindows,
): number | undefined {
  if (modelSelection === undefined) return undefined;
  const chosen = contextWindowTokens(
    getModelSelectionStringOptionValue(modelSelection, CODEX_CONTEXT_WINDOW_OPTION),
  );
  if (chosen === undefined) return undefined;
  const descriptor = models
    .find((model) => model.slug === modelSelection.model)
    ?.capabilities?.optionDescriptors?.find((d) => d.id === CODEX_CONTEXT_WINDOW_OPTION);
  if (descriptor?.type !== "select") return undefined;
  const offered = descriptor.options.flatMap((option) => contextWindowTokens(option.id) ?? []);
  if (offered.length === 0) return undefined;
  const max = windows.get(modelSelection.model)?.maxContextWindow ?? Math.max(...offered);
  return Math.min(chosen, max);
}

/** A thread config's `model_context_window` entry for a window (none: no entry, so Codex's own applies). */
export function codexContextWindowConfig(tokens: number | undefined): Record<string, number> {
  return tokens === undefined ? {} : { model_context_window: tokens };
}

/**
 * The window each loaded native thread runs with, as this app-server was told at its `thread/start` or last
 * `thread/resume` (none: Codex's own). A turn whose selection wants another reloads the thread first.
 */
export class CodexContextWindows {
  private readonly applied = new Map<string, number | undefined>();

  readonly enabled: boolean;

  constructor(enabled: boolean = loadAivaSettings() !== null) {
    this.enabled = enabled;
  }

  /** The window for a selection, or none when the patch is off. */
  wanted(
    modelSelection: ModelSelection | undefined,
    models: ReadonlyArray<ServerProviderModel>,
  ): number | undefined {
    return this.enabled ? codexSelectionContextWindow(modelSelection, models) : undefined;
  }

  /** Records what a `thread/start` or `thread/fork` config gave the new thread. */
  started(nativeThreadId: string, config: Readonly<Record<string, unknown>> | undefined): void {
    this.applied.set(nativeThreadId, positive(config?.model_context_window));
  }

  /**
   * Records a `thread/resume`: its config applies only when it loads the thread. A thread still loaded keeps the
   * config it was loaded with (t3 resumes in place on a selection change), so its next turn reloads it.
   */
  resumed(nativeThreadId: string, config: Readonly<Record<string, unknown>> | undefined): void {
    if (this.applied.has(nativeThreadId)) return;
    this.started(nativeThreadId, config);
  }

  /** The thread has been unloaded (`thread/unsubscribe`, `thread/closed`): its next load sets it again. */
  unloaded(nativeThreadId: string): void {
    this.applied.delete(nativeThreadId);
  }

  /** Whether the thread must be reloaded for its next turn to run with `wanted`. */
  needsReload(nativeThreadId: string, wanted: number | undefined): boolean {
    if (!this.enabled) return false;
    // A thread this app-server never loaded with a window runs with Codex's own.
    return (this.applied.get(nativeThreadId) ?? undefined) !== wanted;
  }
}

/**
 * The windows of every model the Codex at `codexHome` knows: its cached catalog's, then its built-in catalog's for
 * any it lacks. Empty when the patch is off or neither can be read.
 */
export const readCodexCatalogWindows = Effect.fn("aiva.readCodexCatalogWindows")(function* (input: {
  readonly codexHome: string | undefined;
  readonly binaryPath: string;
  readonly cwd: string;
  readonly environment: NodeJS.ProcessEnv;
  readonly enabled?: boolean;
}) {
  const windows = new Map<string, CodexCatalogWindow>();
  if (!(input.enabled ?? loadAivaSettings() !== null)) return windows;
  if (input.codexHome) {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const cached = yield* fileSystem
      .readFileString(path.join(input.codexHome, "models_cache.json"))
      .pipe(Effect.orElseSucceed(() => null));
    for (const [slug, window] of parseCodexCatalogWindows(cached)) windows.set(slug, window);
  }
  const args = ["debug", "models", "--bundled"];
  const bundled = yield* Effect.gen(function* () {
    const spawnCommand = yield* resolveSpawnCommand(input.binaryPath, args, {
      env: input.environment,
      extendEnv: true,
    });
    const result = yield* spawnAndCollect(
      input.binaryPath,
      ChildProcess.make(spawnCommand.command, spawnCommand.args, {
        cwd: input.cwd,
        env: input.environment,
        extendEnv: true,
        shell: spawnCommand.shell,
        stdin: "ignore",
      }),
    );
    return result.code === 0 ? result.stdout : null;
  }).pipe(
    Effect.timeoutOption("10 seconds"),
    Effect.map((result) => (result._tag === "Some" ? result.value : null)),
    Effect.catch((cause) =>
      Effect.logDebug("Codex's built-in model catalog couldn't be read.", { cause }).pipe(
        Effect.as(null),
      ),
    ),
  );
  for (const [slug, window] of parseCodexCatalogWindows(bundled)) {
    if (!windows.has(slug)) windows.set(slug, window);
  }
  rememberCodexCatalogWindows(windows);
  return windows;
});
