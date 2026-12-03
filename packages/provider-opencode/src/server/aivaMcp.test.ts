import { assert, describe, it } from "@effect/vitest";

import { openCodeMcpServers, openCodeSessionEnvironment } from "./aivaMcp.ts";

describe("Aiva P41: OpenCode gets the host's own MCP servers", () => {
  const aiva = {
    name: "aiva",
    url: "http://127.0.0.1:7000/mcp",
    headers: { Authorization: "Bearer aiva" },
  };

  it("adds them after the user's, as HTTP servers, and a host server wins a shared name", () => {
    const servers = openCodeMcpServers({
      extraHttpServers: [aiva],
      tools: {
        servers: [
          { name: "aiva", transport: { type: "stdio", command: "old", args: [], env: [] } },
          {
            name: "docs",
            transport: { type: "http", url: "https://docs.example/mcp", headers: [] },
          },
        ],
        disabledSkills: [],
        fingerprint: "",
      },
    });
    assert.deepEqual(
      servers.map((server) => [server.name, server.transport.type]),
      [
        ["docs", "http"],
        ["aiva", "http"],
      ],
    );
    assert.deepEqual(servers[1]!.transport, {
      type: "http",
      url: "http://127.0.0.1:7000/mcp",
      headers: [{ name: "Authorization", value: "Bearer aiva", sensitive: false }],
    });
  });

  it("is the user's servers alone without a host's", () => {
    assert.deepEqual(openCodeMcpServers(undefined), []);
    assert.deepEqual(openCodeMcpServers({ extraHttpServers: [aiva] }).length, 1);
  });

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
