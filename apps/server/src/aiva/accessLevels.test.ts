// @effect-diagnostics nodeBuiltinImport:off -- the test writes its own aiva.json.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { assert, describe, it } from "@effect/vitest";
import * as CodexSchema from "effect-codex-app-server/schema";
import * as Schema from "effect/Schema";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";

import * as ClaudeAdapterV2 from "../orchestration-v2/Adapters/ClaudeAdapterV2.ts";
import { AIVA_ASK_POLICY, aivaAskOnly, aivaServerAllowRules } from "./accessLevels.ts";
import { parseAivaSettings } from "./settings.ts";

const decodeSandbox = Schema.decodeUnknownSync(CodexSchema.V2TurnStartParams__SandboxPolicy);
const decodeApproval = Schema.decodeUnknownSync(CodexSchema.V2TurnStartParams__AskForApproval);

describe("Aiva's Ask level (P50)", () => {
  it("is a thread tagged access:ask, with aiva.json", () => {
    assert.isTrue(aivaAskOnly(["type:team_assistant", "access:ask"], true));
    assert.isFalse(aivaAskOnly(["access:ask"], false), "off without aiva.json");
    assert.isFalse(aivaAskOnly(["access:suggest"], true));
    assert.isFalse(aivaAskOnly(["access:build"], true));
    assert.isFalse(aivaAskOnly(undefined, true));
  });

  it("runs Claude in dontAsk with only its read-only tools, in any runtime mode", () => {
    for (const runtimeMode of [
      "full-access",
      "auto",
      "auto-accept-edits",
      "approval-required",
    ] as const) {
      const policy = ClaudeAdapterV2.claudeRuntimeQueryPolicyForRuntimePolicy(
        ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
          runtimeMode,
          interactionMode: "default",
          cwd: "/workspace",
          ...AIVA_ASK_POLICY,
        }),
      );
      assert.deepEqual(
        policy,
        {
          permissionMode: "dontAsk",
          tools: ClaudeAdapterV2.CLAUDE_READ_ONLY_ALLOWED_TOOLS,
          allowedTools: ClaudeAdapterV2.CLAUDE_READ_ONLY_ALLOWED_TOOLS,
          installPermissionCallback: false,
        },
        runtimeMode,
      );
    }
  });

  it("gives Codex a read-only sandbox, no network, never asking", () => {
    const sandbox = decodeSandbox(AIVA_ASK_POLICY.sandboxPolicy);
    assert.deepEqual(sandbox, { type: "readOnly", networkAccess: false });
    assert.equal(decodeApproval(AIVA_ASK_POLICY.approvalPolicy), "never");
  });

  it("pre-approves Aiva's own MCP servers in a read-only sandbox, never others", () => {
    const settings = parseAivaSettings({
      mcpServers: { aiva: { url: "http://127.0.0.1:1/mcp/{threadId}" } },
    });
    assert.deepEqual(aivaServerAllowRules(settings), ["mcp__aiva"]);
    assert.deepEqual(aivaServerAllowRules(null), []);

    const previous = process.env.T3CODE_AIVA_SETTINGS;
    const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "aiva-access-"));
    const file = NodePath.join(dir, "aiva.json");
    NodeFS.writeFileSync(
      file,
      JSON.stringify({ mcpServers: { aiva: { url: "http://127.0.0.1:1/mcp/{threadId}" } } }),
    );
    process.env.T3CODE_AIVA_SETTINGS = file;
    try {
      const session = {
        endpoint: "http://127.0.0.1:2/mcp",
        authorizationHeader: "Bearer x",
      } as never;
      const readOnly = ClaudeAdapterV2.claudeMcpQueryOverrides({
        mcpSession: session,
        readOnlySandbox: true,
      });
      assert.include(readOnly.allowedTools ?? [], "mcp__aiva");
      assert.notInclude(readOnly.allowedTools ?? [], "mcp__t3-code");
      const full = ClaudeAdapterV2.claudeMcpQueryOverrides({
        mcpSession: session,
        readOnlySandbox: false,
      });
      assert.notInclude(
        full.allowedTools ?? [],
        "mcp__aiva",
        "full access skips the prompt anyway",
      );
    } finally {
      if (previous === undefined) delete process.env.T3CODE_AIVA_SETTINGS;
      else process.env.T3CODE_AIVA_SETTINGS = previous;
    }
  });
});
