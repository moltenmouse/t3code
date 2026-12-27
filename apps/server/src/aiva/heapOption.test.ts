// @effect-diagnostics nodeBuiltinImport:off -- the tests write aiva.json and point t3 at it.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterEach, assert, beforeEach, describe, it } from "@effect/vitest";

import { dropHeapOption, withoutHeapOption } from "./heapOption.ts";

describe("withoutHeapOption", () => {
  it("takes out the heap limit, however it's written, and keeps the rest as it was", () => {
    for (const [options, left] of [
      ["--max-old-space-size=8192", ""],
      ["--max_old_space_size=8192", ""],
      ['"--max-old-space-size=8192"', ""],
      ["  --max-old-space-size=4096   --max-old-space-size=8192 ", ""],
      ["--max-old-space-size=8192 --enable-source-maps", "--enable-source-maps"],
      [
        '--require "/a folder/hook.js" --max-old-space-size=8192 --trace-warnings',
        '--require "/a folder/hook.js" --trace-warnings',
      ],
      // Not the limit itself, though it's named in there.
      ['--require "/x --max-old-space-size=1/hook.js"', null],
      ["--max-old-space-size-percentage=50", null],
      ["--max-semi-space-size=64", null],
      ["", null],
    ] as const)
      assert.equal(withoutHeapOption(options), left, options);
  });
});

describe("dropHeapOption", () => {
  let settings: string;
  beforeEach(() => {
    settings = NodePath.join(
      NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-heap-option-")),
      "aiva.json",
    );
    NodeFS.writeFileSync(settings, "{}");
  });
  afterEach(() => NodeFS.rmSync(NodePath.dirname(settings), { recursive: true, force: true }));
  const dropped = (options: string | undefined, file = settings) => {
    const env: NodeJS.ProcessEnv = { PATH: "/bin", T3CODE_AIVA_SETTINGS: file };
    if (options !== undefined) env.NODE_OPTIONS = options;
    dropHeapOption(env);
    assert.equal(env.PATH, "/bin");
    return "NODE_OPTIONS" in env ? env.NODE_OPTIONS : null;
  };

  it("leaves nothing for what the server starts, or only the other options", () => {
    assert.isNull(dropped("--max-old-space-size=8192"));
    assert.equal(dropped("--trace-warnings --max-old-space-size=8192"), "--trace-warnings");
    assert.isNull(dropped(undefined));
  });

  it("leaves options without a heap limit exactly as they are", () => {
    assert.equal(
      dropped(" --trace-warnings  --enable-source-maps"),
      " --trace-warnings  --enable-source-maps",
    );
    assert.equal(dropped(""), "");
  });

  it("does nothing without aiva.json", () => {
    assert.equal(
      dropped("--max-old-space-size=8192", `${settings}.none`),
      "--max-old-space-size=8192",
    );
  });
});
