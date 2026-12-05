/**
 * P45 (AIV-737): a capped git command that asks to stop does so at its cap instead of running to
 * the end. The diff preview keeps 120 KB of `git diff --patch`; on Dav Impact git wrote ~20 MB.
 */
import * as Effect from "effect/Effect";
import type * as PlatformError from "effect/PlatformError";
import { ChildProcessSpawner } from "effect/process";

/** Set by the output reader the moment it stops at the cap (before its stream is closed). */
export interface GitOutputStop {
  reached: boolean;
}

/** Only for a command that asks to stop and keeps its output to a cap, with no line callbacks after it. */
export const gitOutputStop = (input: {
  readonly appendTruncationMarker?: boolean | undefined;
  readonly keepLineCallbacksAfterTruncation?: boolean | undefined;
  readonly stopAtOutputLimit?: boolean | undefined;
}): GitOutputStop | undefined =>
  input.stopAtOutputLimit === true &&
  input.appendTruncationMarker === true &&
  input.keepLineCallbacksAfterTruncation !== true
    ? { reached: false }
    : undefined;

/** Ends git once its stdout reached the cap: nothing after it is read. */
export const killAtOutputLimit = (
  stop: GitOutputStop | undefined,
  kill: Effect.Effect<void, PlatformError.PlatformError>,
): Effect.Effect<void> => (stop?.reached ? Effect.ignore(kill) : Effect.void);

/**
 * A git stopped at the cap ends by a signal or a broken pipe, never with its own exit code; the
 * command counts as succeeded, its result being the output up to the cap (marked truncated).
 */
export const exitCodeAfterOutputLimit = <E>(
  stop: GitOutputStop | undefined,
  exitCode: Effect.Effect<ChildProcessSpawner.ExitCode, E>,
): Effect.Effect<ChildProcessSpawner.ExitCode, E> =>
  stop === undefined
    ? exitCode
    : Effect.exit(exitCode).pipe(
        Effect.flatMap((exit) =>
          stop.reached ? Effect.succeed(ChildProcessSpawner.ExitCode(0)) : exit,
        ),
      );
