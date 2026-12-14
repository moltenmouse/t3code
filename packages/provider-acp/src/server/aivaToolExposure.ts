import type { ResolvedMcpServer } from "@t3tools/contracts";
import * as McpProviderSession from "@t3tools/provider-core/server/mcpSession";

/**
 * Aiva P43: an agent with a tool budget (Antigravity) gets T3's tools through a core set and a
 * search-and-call pair (`t3-tool-exposure`). The host's own servers (`aiva.json`, named in
 * `aivaServerNames`) get the same mark, so they can declare theirs the same way. Other servers,
 * and every server for an agent T3 doesn't defer tools for, are unchanged.
 */
export function aivaToolExposureServers(
  session: Pick<McpProviderSession.McpProviderSessionConfig, "tools" | "aivaServerNames">,
  exposure: string | undefined,
): ReadonlyArray<ResolvedMcpServer> {
  const servers = session.tools?.servers ?? [];
  const names = session.aivaServerNames ?? [];
  if (exposure === undefined || names.length === 0) return servers;
  return servers.map((server) =>
    server.transport.type !== "http" || !names.includes(server.name)
      ? server
      : {
          ...server,
          transport: {
            ...server.transport,
            headers: [
              ...server.transport.headers.filter(
                (header) => header.name !== McpProviderSession.MCP_TOOL_EXPOSURE_HEADER,
              ),
              {
                name: McpProviderSession.MCP_TOOL_EXPOSURE_HEADER,
                value: exposure,
                sensitive: false,
              },
            ],
          },
        },
  );
}
