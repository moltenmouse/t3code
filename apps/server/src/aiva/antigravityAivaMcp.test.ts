import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { EnvironmentId, ProviderInstanceId, ProviderSessionId, ThreadId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as McpProviderSession from "@t3tools/provider-core/server/mcpSession";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { makeAntigravityAdapterV2 } from "../orchestration-v2/Adapters/AntigravityAdapterV2.ts";
import { makeAntigravityAcpRuntime } from "../provider/acp/AntigravityAcpSupport.ts";
import { fillThreadTemplate, parseAivaSettings } from "./settings.ts";
import { aivaThreadMcp } from "./threadConfig.ts";

// Aiva P1/P43: aiva.json's servers reach an Antigravity session through upstream's per-thread
// server list, against t3's real ACP mock agent (scripts/acp-mock-agent.ts).
const layerSession = Layer.mergeAll(
  IdAllocator.layer,
  McpProviderSessions.layer,
  TestProviderHost.layer(),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

// What the Aiva sidecar writes (sidecar/src/agents.rs), with a test secret.
const aivaTestSettings = () =>
  parseAivaSettings({
    mcpServers: {
      aiva: {
        url: "http://127.0.0.1:7433/mcp/{threadId}",
        headers: {
          Authorization: "Bearer {threadToken}",
          "X-T3-Mcp-Url": "{t3McpUrl}",
          "X-T3-Mcp-Authorization": "{t3McpAuthorization}",
        },
      },
    },
    threadEnv: { AIVA_SESSION_TMPDIR: "/scratch/{threadId}" },
    threadTokenSecret: "s".repeat(40),
  });

/** Opens an Antigravity session on t3's ACP mock agent with aiva.json's servers; returns its session/new. */
const aivaSessionNew = (agentAdvertisesHttpMcp: boolean) =>
  Effect.gen(function* () {
    const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const crypto = yield* SecureRandom.SecureRandom;
    const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
    const mockAgentPath = yield* path.fromFileUrl(
      new URL("../../scripts/acp-mock-agent.ts", import.meta.url),
    );
    const logs = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-antigravity-aiva-" });
    const requestLog = path.join(logs, "requests.ndjson");
    const instanceId = ProviderInstanceId.make("antigravity-aiva-mcp-test");
    const threadId = ThreadId.make("thread:antigravity-aiva");
    const t3Mcp = {
      endpoint: "http://127.0.0.1:43123/mcp",
      authorizationHeader: "Bearer t3-thread-token",
    };
    const settings = aivaTestSettings();
    // As ProviderSessionManager stores a thread's MCP session.
    yield* mcpSessions.set({
      environmentId: EnvironmentId.make("environment-antigravity-aiva"),
      threadId,
      providerSessionId: "mcp-session-antigravity-aiva",
      providerInstanceId: instanceId,
      browserToolsAvailable: false,
      ...t3Mcp,
      ...aivaThreadMcp(
        threadId,
        t3Mcp,
        McpProviderSession.EMPTY_MCP_PROVIDER_SESSION_TOOLS,
        settings,
      ),
    });
    const threadEnvironments: Array<unknown> = [];
    const selfInvocation = yield* resolveSelfInvocation();
    const adapter = yield* makeAntigravityAdapterV2({
      instanceId,
      selfInvocation,
      makeRuntime: (input) => {
        threadEnvironments.push(input.processEnvironment?.AIVA_SESSION_TMPDIR);
        const { processEnvironment: _processEnvironment, ...runtimeInput } = input;
        return makeAntigravityAcpRuntime({
          ...runtimeInput,
          childProcessSpawner,
          spawn: {
            command: process.execPath,
            args: [mockAgentPath],
            cwd: input.cwd,
            env: {
              T3_ACP_ANTIGRAVITY: "1",
              // agy 1.5.22 advertises no MCP transport at all; P38's stand-in advertised HTTP.
              ...(agentAdvertisesHttpMcp ? { T3_ACP_MCP_HTTP: "1" } : {}),
              T3_ACP_REQUEST_LOG_PATH: requestLog,
            },
          },
        }).pipe(Effect.provideService(SecureRandom.SecureRandom, crypto));
      },
      withProcess: (_stop, task) => task,
      defaultModel: Effect.undefined,
    });
    const modelSelection = { instanceId, model: "gemini-test-low" } as const;
    const runtimePolicy = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
      runtimeMode: "full-access",
      interactionMode: "default",
      cwd: process.cwd(),
    });
    const session = yield* adapter.openSession({
      threadId,
      providerSessionId: ProviderSessionId.make("provider-session-antigravity-aiva"),
      modelSelection,
      runtimePolicy,
    });
    yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
    const sessionNew = (yield* fileSystem.readFileString(requestLog))
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line) as { method?: string; params?: { mcpServers?: unknown } })
      .find((request) => request.method === "session/new");
    return {
      servers: (sessionNew?.params?.mcpServers ?? []) as ReadonlyArray<Record<string, unknown>>,
      threadToken: fillThreadTemplate(settings, threadId, "{threadToken}"),
      t3Mcp,
      selfInvocation,
      threadEnvironments,
    };
  });

describe("AntigravityAdapterV2 aiva.json MCP servers (aiva P1, P43)", () => {
  it.effect("puts aiva.json's servers, filled in for the thread, in session/new", () =>
    Effect.gen(function* () {
      const { servers, threadToken, t3Mcp, threadEnvironments } = yield* aivaSessionNew(true);
      // t3's own server comes first, with whatever tool-exposure header upstream adds.
      assert.deepEqual(
        servers.map((server) => server.name),
        ["t3-code", "aiva"],
      );
      assert.deepEqual(servers[1], {
        type: "http",
        name: "aiva",
        url: "http://127.0.0.1:7433/mcp/thread%3Aantigravity-aiva",
        headers: [
          { name: "Authorization", value: `Bearer ${threadToken}` },
          { name: "X-T3-Mcp-Url", value: t3Mcp.endpoint },
          { name: "X-T3-Mcp-Authorization", value: t3Mcp.authorizationHeader },
          // P43 (AIV-673): marked as t3-code is, so Aiva declares a core set and a search-and-call pair.
          { name: "t3-tool-exposure", value: "deferred-proxy" },
        ],
      });
      // The driver adds the thread's environment to the agent's (Antigravity keeps its own TMPDIR).
      assert.deepEqual(threadEnvironments, ["/scratch/thread:antigravity-aiva"]);
    }).pipe(Effect.provide(layerSession), Effect.scoped),
  );

  // AIV-673: the real agy 1.5.22 advertises no `mcpCapabilities`. Upstream now sends an agent like
  // that the user's HTTP servers in its stdio list (Antigravity opens them itself), so P40's stdio
  // bridge is gone and Aiva's server arrives as it does for an agent that advertises HTTP.
  it.effect("reaches an agent that advertises no MCP transport (agy 1.5) over HTTP", () =>
    Effect.gen(function* () {
      const { servers, threadToken, t3Mcp } = yield* aivaSessionNew(false);
      assert.deepEqual(
        servers.map((server) => server.name),
        ["t3-code", "aiva"],
      );
      assert.deepEqual(servers[1], {
        type: "http",
        name: "aiva",
        url: "http://127.0.0.1:7433/mcp/thread%3Aantigravity-aiva",
        headers: [
          { name: "Authorization", value: `Bearer ${threadToken}` },
          { name: "X-T3-Mcp-Url", value: t3Mcp.endpoint },
          { name: "X-T3-Mcp-Authorization", value: t3Mcp.authorizationHeader },
          // P43 (AIV-673): agy shows its model about 45 KB of tool declarations and drops the rest.
          { name: "t3-tool-exposure", value: "deferred-proxy" },
        ],
      });
    }).pipe(Effect.provide(layerSession), Effect.scoped),
  );
});
