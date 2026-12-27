// @effect-diagnostics nodeBuiltinImport:off globalDate:off -- reads t3's settings file for the agents' folders.
/** P56 (AIV-1002): `t3 aiva-images`, the clean-up of pictures kept as text. Reports unless `--apply`. */
import * as NodeFS from "node:fs";

import type { ServerSettings } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { Command, Flag, GlobalFlag } from "effect/cli";

import packageJson from "../../package.json" with { type: "json" };
import { projectLocationFlags, resolveCliAuthConfig } from "../cli/config.ts";
import { isProcessAlive, readPersistedServerRuntimeState } from "../serverRuntimeState.ts";
import { claudeProjectFolders, cleanUpClaudeRecords } from "./claudeRecordCleanup.ts";
import { cleanUpImages, freeBytes } from "./imageCleanup.ts";
import { agentHomes } from "./purge.ts";

class OlderServerRunningError extends Schema.TaggedError<OlderServerRunningError>()(
  "OlderServerRunningError",
  { running: Schema.String, needed: Schema.String },
) {
  override get message(): string {
    return `The running server is ${this.running}, not ${this.needed}: it may not know pictures kept as files. Restart it on this version first.`;
  }
}

class NoDatabaseError extends Schema.TaggedError<NoDatabaseError>()("NoDatabaseError", {
  path: Schema.String,
}) {
  override get message(): string {
    return `There is no T3 database at ${this.path}. Name T3's folder with --base-dir.`;
  }
}

/** Runs a clean-up that Ctrl+C or SIGTERM stops between two records, so that it still reports. */
const stoppable = <Report>(run: (signal: AbortSignal) => Promise<Report>) =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const controller = new AbortController();
      const stop = () => controller.abort();
      process.on("SIGINT", stop).on("SIGTERM", stop);
      return { stop, signal: controller.signal };
    }),
    ({ signal }) => Effect.promise(() => run(signal)),
    ({ stop }) => Effect.sync(() => process.off("SIGINT", stop).off("SIGTERM", stop)),
  );

const gb = (bytes: number) => `${(bytes / 1e9).toFixed(2)} GB`;

/** A line every few seconds, for a run that takes minutes. */
function everyFewSeconds<Report>(line: (report: Report) => string) {
  let next = Date.now() + 5_000;
  return (report: Report) => {
    if (Date.now() < next) return;
    next = Date.now() + 5_000;
    process.stderr.write(`${line(report)}\n`);
  };
}

const providerInstances = (settingsPath: string): ServerSettings["providerInstances"] => {
  try {
    const settings = JSON.parse(NodeFS.readFileSync(settingsPath, "utf8")) as {
      providerInstances?: ServerSettings["providerInstances"];
    };
    return settings.providerInstances ?? {};
  } catch {
    return {};
  }
};

export const imagesCommand = Command.make("aiva-images", {
  ...projectLocationFlags,
  apply: Flag.Boolean("apply").pipe(
    Flag.withDescription("Do it. Without this, only report what would be done."),
    Flag.withDefault(false),
  ),
  claudeRecords: Flag.Boolean("claude-records").pipe(
    Flag.withDescription(
      "Swap pictures for a note in Claude Code's session records, instead of T3's own records.",
    ),
    Flag.withDefault(false),
  ),
  idleDays: Flag.Int("idle-days").pipe(
    Flag.withDescription("With --claude-records: only sessions with no turn in this many days."),
    Flag.withDefault(7),
  ),
  keepFreeGb: Flag.Int("keep-free-gb").pipe(
    Flag.withDescription("Stop before the disk has less than this left."),
    Flag.withDefault(5),
  ),
}).pipe(
  Command.withDescription(
    "Move the pictures in old tool records out of T3's database into files. Safe while T3 runs, and to stop and run again.",
  ),
  Command.withHandler((flags) =>
    // Uninterruptible: the signal that would end the command is the one that stops the clean-up.
    Effect.gen(function* () {
      const config = yield* resolveCliAuthConfig(flags, yield* GlobalFlag.LogLevel, {
        prepareDirectories: false,
      });
      const common = {
        dbPath: config.dbPath,
        apply: flags.apply,
        keepFreeBytes: flags.keepFreeGb * 1e9,
      };
      if (!NodeFS.existsSync(config.dbPath))
        return yield* new NoDatabaseError({ path: config.dbPath });
      yield* Console.log(`T3's database: ${config.dbPath}`);
      const ending = (report: { readonly diskFull?: true; readonly stopped?: true }) =>
        report.stopped
          ? "Stopped when asked. Run it again to carry on."
          : report.diskFull
            ? "Stopped: the disk is nearly full. Free some space and run it again to carry on."
            : flags.apply
              ? "Done."
              : "Nothing was changed. Run it with --apply to do it.";

      if (flags.claudeRecords) {
        const homes = agentHomes(
          providerInstances(config.settingsPath),
          process.env,
          yield* HostProcess.HomeDirectory,
        );
        const folders = claudeProjectFolders(homes);
        yield* Console.log(`Claude's records: ${folders.join(", ") || "none found"}`);
        const report = yield* stoppable((signal) =>
          cleanUpClaudeRecords({
            ...common,
            homes,
            idleDays: flags.idleDays,
            signal,
            onProgress: everyFewSeconds(
              (r) => `${r.files} files read, ${r.images} pictures, ${gb(r.bytesSaved)} saved`,
            ),
          }),
        );
        yield* Console.log(`Claude's session records: ${report.files} files, ${gb(report.bytes)}.`);
        yield* Console.log(
          `Pictures ${flags.apply ? "swapped" : "to swap"} for a note: ${report.images} in ${report.withImages} files, ${gb(report.bytesSaved)} freed.`,
        );
        for (const [why, { files, bytes }] of Object.entries(report.left))
          if (files > 0) yield* Console.log(`Left alone, ${why}: ${files} files, ${gb(bytes)}.`);
        if (report.goneMeanwhile > 0)
          yield* Console.log(`Gone meanwhile: ${report.goneMeanwhile} files.`);
        yield* Console.log(ending(report));
        return;
      }

      const server = yield* readPersistedServerRuntimeState(config.serverRuntimeStatePath).pipe(
        Effect.map(Option.filter((state) => isProcessAlive(state.pid))),
        Effect.orElseSucceed(() => Option.none()),
      );
      if (
        flags.apply &&
        Option.isSome(server) &&
        server.value.serverVersion !== packageJson.version
      )
        return yield* new OlderServerRunningError({
          running: server.value.serverVersion ?? "older",
          needed: packageJson.version,
        });
      const report = yield* stoppable((signal) =>
        cleanUpImages({
          ...common,
          attachmentsDir: config.attachmentsDir,
          signal,
          onProgress: everyFewSeconds(
            (r) =>
              `${r.records} records read, ${r.images} pictures, ${gb(r.bytesBefore - r.bytesAfter)} out`,
          ),
        }),
      );
      yield* Console.log(
        `Tool records with pictures: ${report.withImages} of ${report.records}, ${gb(report.bytesBefore)} in the database; ${gb(report.bytesAfter)} ${flags.apply ? "now" : "afterwards"}.`,
      );
      yield* Console.log(
        `Pictures: ${report.images}, ${report.files} different within their session, ${gb(report.fileBytes)} as files in ${config.attachmentsDir} (${gb(freeBytes(config.stateDir))} free there).`,
      );
      if (report.deletedThreads > 0)
        yield* Console.log(`Left to T3: ${report.deletedThreads} records of deleted sessions.`);
      if (report.changedMeanwhile > 0)
        yield* Console.log(
          `Changed meanwhile: ${report.changedMeanwhile} records, for another run.`,
        );
      if (report.unreadable > 0)
        yield* Console.log(`Left alone, can't be read: ${report.unreadable} records.`);
      if (flags.apply)
        yield* Console.log(`Longest single write: ${report.longestWriteMs.toFixed(0)} ms.`);
      yield* Console.log(
        `${ending(report)} The database file keeps its size; T3 fills the freed space with new records.`,
      );
    }).pipe(Effect.uninterruptible),
  ),
);
