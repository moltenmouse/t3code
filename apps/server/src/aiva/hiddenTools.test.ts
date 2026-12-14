// oxlint-disable effecttsgo/node-builtin-import -- the test writes its own aiva.json.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { NodeHttpServer } from "@effect/platform-node";
import {
  EnvironmentId,
  OrchestratorMcpFailure,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import { afterAll, beforeAll } from "vite-plus/test";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { Tool, Toolkit } from "effect/ai";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";

import * as ServerConfig from "../config.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import type * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import { aivaHiddenTool } from "./hiddenTools.ts";
import { parseAivaSettings } from "./settings.ts";

// P41: what the Aiva sidecar hides, as it writes it (a short list of the real names).
const HIDDEN = ["html_preview", "preview_open", "delegate_task"];

// The server reads aiva.json where T3CODE_AIVA_SETTINGS says, as on an Aiva machine.
let dir = "";
let before: string | undefined;
beforeAll(() => {
  dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-aiva-hidden-"));
  NodeFS.writeFileSync(NodePath.join(dir, "aiva.json"), JSON.stringify({ disabledTools: HIDDEN }));
  before = process.env.T3CODE_AIVA_SETTINGS;
  process.env.T3CODE_AIVA_SETTINGS = NodePath.join(dir, "aiva.json");
});
afterAll(() => {
  if (before === undefined) delete process.env.T3CODE_AIVA_SETTINGS;
  else process.env.T3CODE_AIVA_SETTINGS = before;
  NodeFS.rmSync(dir, { recursive: true, force: true });
});

it("knows a tool aiva.json hides, and nothing without aiva.json", () => {
  expect(aivaHiddenTool("preview_open", parseAivaSettings({ disabledTools: HIDDEN }))).toBe(true);
  expect(aivaHiddenTool("html_render", parseAivaSettings({ disabledTools: HIDDEN }))).toBe(false);
  expect(aivaHiddenTool("preview_open", null)).toBe(false);
});

it.effect(
  "hides aiva.json's tools from tool_search, tool_call and an agent's tool list, and leaves calls by name to the sidecar",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const scopeFor = (token: string): McpInvocationContext.McpThreadInvocationScope => ({
          environmentId: EnvironmentId.make("environment-aiva-hidden"),
          requestNamespace: token,
          thread: {
            threadId: ThreadId.make(`thread-${token}`),
            providerSessionId: token,
            providerInstanceId: ProviderInstanceId.make("antigravity"),
          },
          client: undefined,
          capabilities: new Set(["orchestration"]),
          issuedAt: 1,
        });
        const scopes = new Map([
          ["proxyToken", scopeFor("proxyToken")],
          ["plainToken", scopeFor("plainToken")],
        ]);
        const tool = (name: string, description: string) =>
          Tool.make(name, {
            description,
            parameters: Schema.Struct({ url: Schema.optional(Schema.String) }),
            success: Schema.Struct({ ok: Schema.Boolean }),
            failure: OrchestratorMcpFailure,
            failureMode: "return",
          });
        const Tools = Toolkit.make(
          tool("delegate_task", "Delegates a task."),
          tool("preview_open", "Opens a browser preview."),
          tool("html_preview", "Checks an HTML page in a browser."),
          tool("html_render", "Shows an HTML page in the thread."),
          tool("schedule_task", "Schedules a task."),
        );
        const reads = McpToolAccess.reads(() => Effect.succeed({ ok: true }));
        const serverLayer = McpHttpServer.layerMcpTransport(
          Layer.mergeAll(
            McpHttpServer.toolkitRegistration(
              Tools,
              McpToolAccess.toLayer(Tools, {
                delegate_task: reads,
                preview_open: reads,
                html_preview: reads,
                html_render: reads,
                schedule_task: reads,
              }),
            ),
            McpHttpServer.layerToolSearch,
          ),
        ).pipe(
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
          Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
          Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-aiva-hidden-test-" })),
          Layer.provide(
            Layer.mock(McpSessionRegistry.McpSessionRegistry)({
              resolve: (token) => Effect.succeed(scopes.get(token)),
            }),
          ),
        );
        yield* HttpRouter.serve(serverLayer, { disableListenLog: true, disableLogger: true }).pipe(
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;
        const session = (token: string, exposure?: "deferred-proxy") =>
          Effect.gen(function* () {
            const headers = {
              accept: "application/json, text/event-stream",
              authorization: `Bearer ${token}`,
              ...(exposure === undefined ? {} : { "t3-tool-exposure": exposure }),
            };
            const initialize = yield* httpClient.post("/mcp", {
              headers,
              body: HttpBody.text(
                `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
                "application/json",
              ),
            });
            const rpc = (method: string, params: object) =>
              httpClient
                .post("/mcp", {
                  headers: {
                    ...headers,
                    "mcp-session-id": initialize.headers["mcp-session-id"]!,
                    "mcp-protocol-version": "2025-06-18",
                  },
                  body: HttpBody.text(
                    JSON.stringify({ jsonrpc: "2.0", id: 2, method, params }),
                    "application/json",
                  ),
                })
                .pipe(
                  Effect.flatMap((response) => response.text),
                  Effect.map((text) =>
                    text
                      .split("\n")
                      .filter((line) => line.startsWith("data: ") || line.startsWith("{"))
                      .map(
                        (line) =>
                          JSON.parse(line.replace(/^data: /u, "")) as {
                            id?: number;
                            result?: {
                              tools?: ReadonlyArray<{ name: string }>;
                              structuredContent?: unknown;
                            };
                            error?: { message: string };
                          },
                      )
                      .find((message) => message.id === 2)!,
                  ),
                );
            return {
              listed: rpc("tools/list", {}).pipe(
                Effect.map((body) => (body.result?.tools ?? []).map((t) => t.name).toSorted()),
              ),
              call: (name: string, args: object) => rpc("tools/call", { name, arguments: args }),
            };
          });

        // Antigravity's proxy: the hidden tools are neither listed, found nor callable through it.
        const proxying = yield* session("proxyToken", "deferred-proxy");
        expect(yield* proxying.listed).toEqual(["tool_call", "tool_search"]);
        const found = (yield* proxying.call("tool_search", { query: "browser html preview" }))
          .result?.structuredContent as { tools: ReadonlyArray<{ name: string }> };
        expect(found.tools.map((t) => t.name)).toEqual(["html_render"]);
        expect(
          (yield* proxying.call("tool_search", { query: "delegate_task" })).result
            ?.structuredContent,
        ).toEqual({ tools: [] });
        for (const name of HIDDEN) {
          const refused = yield* proxying.call("tool_call", { name, arguments: {} });
          expect(refused.error?.message).toContain(`Tool '${name}' not found`);
        }
        expect(
          (yield* proxying.call("tool_call", { name: "html_render", arguments: {} })).result
            ?.structuredContent,
        ).toEqual({ ok: true });

        // An agent that lists t3's tools as they are (other ACP agents) doesn't see them either.
        const plain = yield* session("plainToken");
        expect(yield* plain.listed).toEqual(["html_render", "schedule_task"]);
        // A call by name still works: the sidecar calls delegate_task as the thread (child_create).
        expect((yield* plain.call("delegate_task", {})).result?.structuredContent).toEqual({
          ok: true,
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
