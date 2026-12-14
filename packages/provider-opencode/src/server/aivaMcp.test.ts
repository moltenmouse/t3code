import { assert, describe, it } from "@effect/vitest";

import { openCodeSessionEnvironment } from "./aivaMcp.ts";

describe("Aiva P42: OpenCode 1.x gets the host's thread environment", () => {
  it("adds the host's thread environment to a session's server", () => {
    const base = { PATH: "/bin", TMPDIR: "/tmp" };
    assert.strictEqual(openCodeSessionEnvironment(base, undefined), base);
    assert.deepEqual(
      openCodeSessionEnvironment(base, { extraEnvironment: { TMPDIR: "/t/thread" } }),
      {
        PATH: "/bin",
        TMPDIR: "/t/thread",
      },
    );
  });
});
