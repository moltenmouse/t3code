/**
 * P47: a short note for the agent at the start of each turn, from the Aiva sidecar (`turnNote` in `aiva.json`):
 * what's still open in the session (tasks, decisions, comments not acted on). It goes with the turn's message as
 * inline context, as handed-over history does, so the person's message stays as they sent it. Without settings, or
 * when the sidecar has nothing to say, doesn't answer in time or fails, there's no note and the turn starts as before.
 */
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { type AivaSettings, fillThreadTemplate, loadAivaSettings } from "./settings.ts";

/** A turn never waits longer than this for its note. */
const AIVA_TURN_NOTE_TIMEOUT_MS = 2_000;
/** A longer answer isn't a note. */
const MAX_NOTE_CHARS = 4_000;

class AivaTurnNoteError extends Schema.TaggedError<AivaTurnNoteError>()("AivaTurnNoteError", {
  message: Schema.String,
}) {}

/** The note the sidecar answers (`{ "text": "…" }`), or "" for none. */
export function aivaTurnNoteText(body: unknown): string {
  if (typeof body !== "object" || body === null) return "";
  const text = (body as Record<string, unknown>).text;
  return typeof text === "string" ? text.trim().slice(0, MAX_NOTE_CHARS) : "";
}

/** The thread's note for the turn starting now; "" for none. Never fails. */
export const aivaTurnNote = (
  threadId: string,
  settings: AivaSettings | null = loadAivaSettings(),
  fetchImpl: typeof fetch = fetch,
): Effect.Effect<string> => {
  const endpoint = settings?.turnNote ?? null;
  if (settings === null || endpoint === null) return Effect.succeed("");
  const url = fillThreadTemplate(settings, threadId, endpoint.url, { url: true });
  const headers: Record<string, string> = {};
  for (const [key, value] of Object.entries(endpoint.headers)) {
    const filled = fillThreadTemplate(settings, threadId, value);
    if (filled === null) return Effect.succeed("");
    headers[key] = filled;
  }
  if (url === null) return Effect.succeed("");
  return Effect.tryPromise({
    try: async (signal) => {
      const response = await fetchImpl(url, {
        headers,
        signal: AbortSignal.any([signal, AbortSignal.timeout(AIVA_TURN_NOTE_TIMEOUT_MS)]),
      });
      if (!response.ok) throw new Error(`the sidecar answered ${response.status}`);
      return aivaTurnNoteText(await response.json());
    },
    catch: (cause) =>
      new AivaTurnNoteError({ message: cause instanceof Error ? cause.message : String(cause) }),
  }).pipe(
    Effect.catch((cause) =>
      Effect.logWarning("aiva.turn-note.failed", { threadId, cause: cause.message }).pipe(
        Effect.as(""),
      ),
    ),
  );
};
