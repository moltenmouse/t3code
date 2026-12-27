/**
 * P59 (AIV-1008): a server given a higher heap limit by its service (`NODE_OPTIONS=--max-old-space-size=…`) keeps it to
 * itself. Node has read it by the time this runs; left in the environment, every agent, terminal and script the server
 * starts would get it too, and each of their Node programs could grow as large. The service launcher isn't a server and
 * keeps it, so the next one it starts has it again.
 */
import { aivaSettingsPath, loadAivaSettings } from "./settings.ts";

/** One option as NODE_OPTIONS separates them: quotes hold spaces. */
const OPTION = /(?:"(?:\\.|[^"\\])*"|[^\s"])+/g;
const HEAP_LIMIT = /^--max[-_]old[-_]space[-_]size=/;

/** NODE_OPTIONS without the heap limit, or null when it has none. */
export function withoutHeapOption(options: string): string | null {
  const all = options.match(OPTION) ?? [];
  const kept = all.filter((option) => !HEAP_LIMIT.test(option.replaceAll('"', "")));
  return kept.length === all.length ? null : kept.join(" ");
}

/** Takes the heap limit out of a starting server's environment. Off without aiva.json. */
export function dropHeapOption(env: NodeJS.ProcessEnv): void {
  const left = withoutHeapOption(env.NODE_OPTIONS ?? "");
  if (left === null || loadAivaSettings(aivaSettingsPath(env)) === null) return;
  if (left === "") delete env.NODE_OPTIONS;
  else env.NODE_OPTIONS = left;
}
