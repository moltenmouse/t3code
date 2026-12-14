import type { McpProviderSessionConfig } from "@t3tools/provider-core/server/mcpSession";

/**
 * Aiva P42: the environment for an OpenCode server T3 starts for one session (1.x), with what the
 * host adds for that thread (`aiva.json` threadEnv: its own temp folder), as Antigravity gets it.
 * The host's MCP servers need nothing here: they are in the thread's `tools.servers` (P1).
 */
export function openCodeSessionEnvironment(
  base: NodeJS.ProcessEnv,
  session: Pick<McpProviderSessionConfig, "extraEnvironment"> | undefined,
): NodeJS.ProcessEnv {
  const extra = session?.extraEnvironment;
  return extra === undefined || Object.keys(extra).length === 0 ? base : { ...base, ...extra };
}
