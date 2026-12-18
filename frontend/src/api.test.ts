import { describe, expect, test } from "bun:test";
import { type FetchLike, readNdjsonLines, streamBuild, validateConfig } from "./api";

function streamFromChunks(chunks: string[]): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder();
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(encoder.encode(chunk));
      }
      controller.close();
    },
  });
}

describe("Web UI NDJSON & request handling", () => {
  test("readNdjsonLines buffers split chunks and flushes trailing remainder on done", async () => {
    const body = streamFromChunks([
      '{"event":"star',
      'ted","graph":"graph.yaml"}\n{"event":"pro',
      'gress"}\n{"event":"done"}',
    ]);
    const lines: string[] = [];
    await readNdjsonLines(body, (line) => lines.push(line));
    expect(lines).toEqual([
      '{"event":"started","graph":"graph.yaml"}',
      '{"event":"progress"}',
      '{"event":"done"}',
    ]);
  });

  test("validateConfig surfaces non-2xx, invalid JSON, and network failures", async () => {
    const okFetch: FetchLike = async () =>
      new Response(JSON.stringify({ valid: true, errors: [], table_yaml: "t", graph_yaml: "g" }), { status: 200 });
    expect(await validateConfig({}, okFetch)).toEqual({
      data: { valid: true, errors: [], table_yaml: "t", graph_yaml: "g" },
    });

    const httpErrFetch: FetchLike = async () =>
      new Response(JSON.stringify({ detail: "Internal server error" }), { status: 500, statusText: "Error" });
    expect(await validateConfig({}, httpErrFetch)).toEqual({
      error: "Validation request failed: Internal server error",
    });

    const badJsonFetch: FetchLike = async () => new Response("not-json", { status: 200 });
    expect(await validateConfig({}, badJsonFetch)).toEqual({
      error: "Invalid JSON response from validation server.",
    });

    const netErrFetch: FetchLike = async () => {
      throw new Error("connection refused");
    };
    expect(await validateConfig({}, netErrFetch)).toEqual({
      error: "Validation request failed: connection refused",
    });
  });

  test("streamBuild handles split chunks, 400/409 NDJSON errors, worker errors, and network failures", async () => {
    const splitOkFetch: FetchLike = async () =>
      new Response(streamFromChunks(['{"event":"star', 'ted"}\n{"event":"done"}\n']), { status: 200 });
    const lines1: string[] = [];
    const errors1: string[] = [];
    await streamBuild({}, { onLine: (l) => lines1.push(l), onError: (e) => errors1.push(e) }, splitOkFetch);
    expect(lines1).toEqual(['{"event":"started"}', '{"event":"done"}']);
    expect(errors1).toEqual([]);

    const conflictFetch: FetchLike = async () =>
      new Response(streamFromChunks(['{"event":"error","detail":"A build is already in progress."}\n']), {
        status: 409,
        statusText: "Conflict",
      });
    const lines2: string[] = [];
    const errors2: string[] = [];
    await streamBuild({}, { onLine: (l) => lines2.push(l), onError: (e) => errors2.push(e) }, conflictFetch);
    expect(errors2).toEqual(["A build is already in progress."]);

    const validation400Fetch: FetchLike = async () =>
      new Response(streamFromChunks(['{"event":"error","errors":["bad infores"]}\n']), { status: 400 });
    const errors3: string[] = [];
    await streamBuild({}, { onLine: () => {}, onError: (e) => errors3.push(e) }, validation400Fetch);
    expect(errors3).toEqual(["bad infores"]);

    const workerErrFetch: FetchLike = async () =>
      new Response(streamFromChunks(['{"event":"started"}\n{"event":"error","detail":"boom"}\n']), { status: 200 });
    const errors4: string[] = [];
    await streamBuild({}, { onLine: () => {}, onError: (e) => errors4.push(e) }, workerErrFetch);
    expect(errors4).toEqual(["boom"]);

    const netErrFetch: FetchLike = async () => {
      throw new Error("offline");
    };
    const errors5: string[] = [];
    await streamBuild({}, { onLine: () => {}, onError: (e) => errors5.push(e) }, netErrFetch);
    expect(errors5).toEqual(["Build request failed: offline"]);
  });
});
