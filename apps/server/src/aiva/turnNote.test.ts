import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { fillThreadTemplate, parseAivaSettings } from "./settings.ts";
import { aivaTurnNote, aivaTurnNoteText } from "./turnNote.ts";

const SECRET = "ab".repeat(32);
const settings = parseAivaSettings({
  threadTokenSecret: SECRET,
  turnNote: {
    url: "http://127.0.0.1:47732/mcp/{threadId}/turn-note",
    headers: { Authorization: "Bearer {threadToken}" },
  },
});

interface Seen {
  url?: string;
  authorization?: string | null;
}

const answering = (seen: Seen, answer: () => Promise<Response>): typeof fetch =>
  (async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
    seen.url = String(input);
    seen.authorization = new Headers(init?.headers).get("authorization");
    return answer();
  }) as typeof fetch;

describe("aiva turn note (P47)", () => {
  it.effect("asks the sidecar for the thread's note, as the thread", () =>
    Effect.gen(function* () {
      const seen: Seen = {};
      const note = yield* aivaTurnNote(
        "thread:t1",
        settings,
        answering(seen, async () =>
          Response.json({ text: "<aiva_open>\n- Open tasks: task1\n</aiva_open>\n" }),
        ),
      );
      assert.strictEqual(note, "<aiva_open>\n- Open tasks: task1\n</aiva_open>");
      assert.strictEqual(seen.url, "http://127.0.0.1:47732/mcp/thread%3At1/turn-note");
      const token = fillThreadTemplate(settings, "thread:t1", "{threadToken}");
      assert.match(token ?? "", /^[0-9a-f]{64}$/);
      assert.strictEqual(seen.authorization, `Bearer ${token}`);
    }),
  );

  it.effect("no note when nothing is open, without settings, or when the sidecar fails", () =>
    Effect.gen(function* () {
      const seen: Seen = {};
      assert.strictEqual(
        yield* aivaTurnNote(
          "t",
          settings,
          answering(seen, async () => Response.json({ text: null })),
        ),
        "",
      );
      assert.strictEqual(
        yield* aivaTurnNote(
          "t",
          null,
          answering(seen, async () => Response.json({ text: "x" })),
        ),
        "",
      );
      assert.strictEqual(
        yield* aivaTurnNote(
          "t",
          parseAivaSettings({ threadTokenSecret: SECRET }),
          answering(seen, async () => Response.json({ text: "x" })),
        ),
        "",
        "an aiva.json without turnNote",
      );
      assert.strictEqual(
        yield* aivaTurnNote(
          "t",
          settings,
          answering(seen, async () => new Response("no", { status: 401 })),
        ),
        "",
      );
      assert.strictEqual(
        yield* aivaTurnNote(
          "t",
          settings,
          answering(seen, async () => {
            throw new TypeError("fetch failed");
          }),
        ),
        "",
      );
      assert.strictEqual(
        yield* aivaTurnNote(
          "t",
          parseAivaSettings({ turnNote: settings.turnNote }),
          answering(seen, async () => Response.json({ text: "x" })),
        ),
        "",
        "a token template with no secret to fill it",
      );
    }),
  );

  it("reads only a text answer, and caps it", () => {
    assert.strictEqual(aivaTurnNoteText({ text: "  a  " }), "a");
    assert.strictEqual(aivaTurnNoteText({ text: 3 }), "");
    assert.strictEqual(aivaTurnNoteText(null), "");
    assert.strictEqual(aivaTurnNoteText({ text: "x".repeat(5_000) }).length, 4_000);
  });

  it("parses turnNote leniently", () => {
    assert.deepStrictEqual(parseAivaSettings({}).turnNote, null);
    assert.deepStrictEqual(parseAivaSettings({ turnNote: { url: "ftp://x" } }).turnNote, null);
    assert.deepStrictEqual(
      parseAivaSettings({ turnNote: { url: "http://h/n", headers: { "Bad Key": "v", Ok: 1 } } })
        .turnNote,
      {
        url: "http://h/n",
        headers: {},
      },
    );
  });
});
