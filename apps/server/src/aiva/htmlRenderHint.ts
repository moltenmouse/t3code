/**
 * P41: `html_render`'s height hint names `html_preview`. With that tool hidden by `aiva.json`
 * (`disabledTools`), the hint stops sending agents to it; Aiva's apps fit the frame to the page
 * as t3's do. Read once at load, like the tool's other text.
 */
import { type AivaSettings, loadAivaSettings } from "./settings.ts";

export const HTML_PREVIEW_HEIGHT_HINT = " Use the contentHeight from html_preview.";

export const AIVA_HTML_RENDER_HEIGHT_HINT = " About as tall as the page; the frame fits it.";

/** The height hint, without `html_preview` once `aiva.json` hides it. */
export function aivaHtmlRenderHeightHint(
  upstream: string,
  settings: AivaSettings | null = loadAivaSettings(),
): string {
  return settings?.disabledTools.includes("html_preview") === true
    ? upstream.replace(HTML_PREVIEW_HEIGHT_HINT, AIVA_HTML_RENDER_HEIGHT_HINT)
    : upstream;
}
