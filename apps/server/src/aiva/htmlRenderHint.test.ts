import { AIVA_TOOL_FAMILIES } from "@t3tools/provider-core/server/aivaInstructions";
import { describe, expect, it } from "vite-plus/test";

import { DeviceToolkit } from "../mcp/toolkits/device/tools.ts";
import { PreviewToolkit } from "../mcp/toolkits/preview/tools.ts";
import { parseAivaSettings } from "./settings.ts";
import {
  AIVA_HTML_RENDER_HEIGHT_HINT,
  HTML_PREVIEW_HEIGHT_HINT,
  aivaHtmlRenderHeightHint,
} from "./htmlRenderHint.ts";

describe("app-only tools (P41)", () => {
  it("names every tool of t3's preview and device toolkits in the instruction families", () => {
    expect([...AIVA_TOOL_FAMILIES["preview_*"]!].toSorted()).toEqual(
      Object.keys(PreviewToolkit.tools).toSorted(),
    );
    expect([...AIVA_TOOL_FAMILIES["device_*"]!].toSorted()).toEqual(
      Object.keys(DeviceToolkit.tools).toSorted(),
    );
  });

  it("stops html_render's height hint naming html_preview once it's hidden", () => {
    const upstream = `Frame height in CSS pixels, 80 to 2000.${HTML_PREVIEW_HEIGHT_HINT}`;
    expect(aivaHtmlRenderHeightHint(upstream, null)).toBe(upstream);
    expect(
      aivaHtmlRenderHeightHint(upstream, parseAivaSettings({ disabledTools: ["preview_open"] })),
    ).toBe(upstream);
    expect(
      aivaHtmlRenderHeightHint(upstream, parseAivaSettings({ disabledTools: ["html_preview"] })),
    ).toBe(`Frame height in CSS pixels, 80 to 2000.${AIVA_HTML_RENDER_HEIGHT_HINT}`);
  });
});
