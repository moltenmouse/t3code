/**
 * AIV-672: Antigravity limits come from `agy usage` now, whose group names differ from what Aiva showed
 * ("Gemini Models" for "Gemini", another name for the shared Claude and GPT bucket). The Limits cards on the web
 * and the phones build their names from these labels, so a bucket keeps the family it had: by its id, as the
 * reader of Google's quota API named it before (fork P39).
 */
export function aivaAntigravityFamily(bucketId: string, groupName: string | undefined): string {
  if (bucketId.startsWith("gemini-argon-")) return "Gemini Argon";
  if (bucketId.startsWith("gemini-carbon-")) return "Gemini Carbon";
  if (bucketId.startsWith("gemini-")) return "Gemini";
  if (bucketId.startsWith("3p-")) return "Claude & GPT (shared)";
  return groupName?.trim() || "Antigravity";
}
