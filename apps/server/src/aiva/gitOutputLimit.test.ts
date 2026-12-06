import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import { PATCH_RENDER_PREFIX_ARGS } from "../vcs/GitVcsDriverCore.ts";

const layer = GitVcsDriver.layer.pipe(
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-aiva-git-limit-" })),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

const git = (cwd: string, args: ReadonlyArray<string>) =>
  Effect.gen(function* () {
    const driver = yield* GitVcsDriver.GitVcsDriver;
    return yield* driver.execute({ operation: "test.git", cwd, args, timeoutMs: 30_000 });
  });

const makeRepo = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const cwd = yield* fileSystem.realPath(
    yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-aiva-git-limit-" }),
  );
  yield* git(cwd, ["init", "--initial-branch=main"]);
  yield* git(cwd, ["config", "user.email", "test@test.com"]);
  yield* git(cwd, ["config", "user.name", "Test"]);
  return cwd;
});

// ~0.5 MB of patch per diff: the preview keeps 120 KB of it.
const writeLargeFiles = (cwd: string, word: string) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    for (let file = 0; file < 20; file++) {
      const lines = Array.from({ length: 1000 }, (_, line) => `${word} ${file}:${line}\n`).join("");
      yield* fileSystem.writeFileString(path.join(cwd, `file-${file}.txt`), lines);
    }
  });

describe("aiva P45: a capped git command stops at its cap", () => {
  it.layer(layer)((it) => {
    it.effect("gives the output that reading git to the end and keeping the cap gave", () =>
      Effect.gen(function* () {
        const cwd = yield* makeRepo;
        const driver = yield* GitVcsDriver.GitVcsDriver;
        const blob = yield* driver.execute({
          operation: "test.hashObject",
          cwd,
          args: ["hash-object", "-w", "--stdin"],
          stdin: "a line of the blob, café\n".repeat(100_000),
        });
        const read = (stopAtOutputLimit: boolean) =>
          driver.execute({
            operation: "test.catFile",
            cwd,
            args: ["cat-file", "-p", blob.stdout.trim()],
            maxOutputBytes: 100_001,
            appendTruncationMarker: true,
            stopAtOutputLimit,
          });
        const whole = yield* read(false);
        const stopped = yield* read(true);
        assert.isTrue(whole.stdoutTruncated);
        assert.deepStrictEqual(stopped, whole);
      }),
    );

    it.effect("ends a git that would write forever and counts it as succeeded", () =>
      Effect.gen(function* () {
        const cwd = yield* makeRepo;
        const driver = yield* GitVcsDriver.GitVcsDriver;
        // Without the stop this never returns: `yes` writes until it is killed.
        const result = yield* driver.execute({
          operation: "test.flood",
          cwd,
          args: ["-c", "alias.flood=!yes", "flood"],
          maxOutputBytes: 64 * 1024,
          appendTruncationMarker: true,
          stopAtOutputLimit: true,
        });
        assert.strictEqual(result.exitCode, 0);
        assert.isTrue(result.stdoutTruncated);
        assert.strictEqual(result.stdout, "y\n".repeat(32 * 1024));
      }),
    );

    it.effect("leaves a command under its cap, and one without the stop, as they were", () =>
      Effect.gen(function* () {
        const cwd = yield* makeRepo;
        const driver = yield* GitVcsDriver.GitVcsDriver;
        const under = yield* driver.execute({
          operation: "test.version",
          cwd,
          args: ["rev-parse", "--is-inside-work-tree"],
          maxOutputBytes: 1024,
          appendTruncationMarker: true,
          stopAtOutputLimit: true,
        });
        assert.strictEqual(under.stdout, "true\n");
        assert.isFalse(under.stdoutTruncated);
        // A failing git still fails when it stopped short of the cap.
        const failed = yield* driver.execute({
          operation: "test.badRevision",
          cwd,
          args: ["rev-parse", "--verify", "no-such-ref"],
          allowNonZeroExit: true,
          maxOutputBytes: 1024,
          appendTruncationMarker: true,
          stopAtOutputLimit: true,
        });
        assert.notStrictEqual(failed.exitCode, 0);
      }),
    );

    it.effect("keeps the diff preview's patches as git writes them, up to the cap", () =>
      Effect.gen(function* () {
        const cwd = yield* makeRepo;
        const driver = yield* GitVcsDriver.GitVcsDriver;
        yield* writeLargeFiles(cwd, "base");
        yield* git(cwd, ["add", "."]);
        yield* git(cwd, ["commit", "-m", "base"]);
        yield* git(cwd, ["checkout", "-b", "feature"]);
        yield* writeLargeFiles(cwd, "branch");
        yield* git(cwd, ["commit", "-am", "branch"]);
        yield* writeLargeFiles(cwd, "dirty");

        const preview = yield* driver.getReviewDiffPreview({ cwd, baseRef: "main" });
        const fullPatch = (ref: string) =>
          git(cwd, [
            "-c",
            "diff.suppressBlankEmpty=false",
            "diff",
            "--find-renames",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "--submodule=short",
            ...PATCH_RENDER_PREFIX_ARGS,
            "--patch",
            ref,
            "--",
          ]).pipe(Effect.map((result) => result.stdout));
        const mergeBase = (yield* git(cwd, ["merge-base", "main", "HEAD"])).stdout.trim();
        for (const [kind, ref] of [
          ["working-tree", "HEAD"],
          ["branch-range", mergeBase],
        ] as const) {
          const source = preview.sources.find((candidate) => candidate.kind === kind)!;
          const whole = yield* fullPatch(ref);
          assert.isAbove(whole.length, 400_000);
          assert.isTrue(source.truncated);
          assert.strictEqual(source.diff, whole.slice(0, 120_000));
          assert.strictEqual(source.files?.length, 20);
        }
      }),
    );
  });
});
