import type { McpServerName, ResolvedMcpServer } from "@t3tools/contracts";
import type { McpProviderSessionConfig } from "@t3tools/provider-core/server/mcpSession";

type AivaSession = Pick<
  McpProviderSessionConfig,
  "extraHttpServers" | "extraEnvironment" | "tools"
>;

/**
 * Aiva P41: the servers an OpenCode session gets beside T3's own: the user's, then the host's own
 * (`aiva.json`, which P38 puts on the thread's MCP session as `extraHttpServers`). OpenCode takes
 * both kinds the same way, so the host's become HTTP servers of the user's shape. A user server of
 * the same name gives way, as a host server replaces it for Claude and Codex.
 */
export function openCodeMcpServers(
  session: AivaSession | undefined,
): ReadonlyArray<ResolvedMcpServer> {
  const host = (session?.extraHttpServers ?? []).map((server): ResolvedMcpServer => ({
    name: server.name as McpServerName,
    transport: {
      type: "http",
      url: server.url,
      headers: Object.entries(server.headers).map(([name, value]) => ({
        name,
        value,
        sensitive: false,
      })),
    },
  }));
  const hostNames = new Set(host.map((server) => server.name));
  return [
    ...(session?.tools?.servers ?? []).filter((server) => !hostNames.has(server.name)),
    ...host,
  ];
}

/**
 * Aiva P41: the environment for an OpenCode server T3 starts for one session (1.x), with what the
 * host adds for that thread (`aiva.json` threadEnv: its own temp folder), as Antigravity gets it.
 */
export function openCodeSessionEnvironment(
  base: NodeJS.ProcessEnv,
  session: AivaSession | undefined,
): NodeJS.ProcessEnv {
  const extra = session?.extraEnvironment;
  return extra === undefined || Object.keys(extra).length === 0 ? base : { ...base, ...extra };
}
