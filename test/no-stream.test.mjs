// 非流式兜底聚合的回归测试：不需要真账号 / 真上游。
//   node test/no-stream.test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import { pathToFileURL, fileURLToPath } from "node:url";
import path from "node:path";

process.env.DEVECO_LOG_LEVEL = "error";
const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const mod = await import(pathToFileURL(path.join(ROOT, "lib/no-stream.mjs")).href);

const sse = (chunks) =>
  new Response(chunks.join(""), {
    status: 200,
    headers: { "content-type": "text/event-stream; charset=utf-8" },
  });

const chunk = (obj) => `data: ${JSON.stringify(obj)}\n\n`;

test("looksNonStreamUnavailable: 406 is unavailable", () => {
  assert.equal(mod.looksNonStreamUnavailable(new Response("x", { status: 406 })), true);
});

test("looksNonStreamUnavailable: 200 + event-stream is unavailable", () => {
  assert.equal(mod.looksNonStreamUnavailable(sse([": keepalive\n\n"])), true);
});

test("looksNonStreamUnavailable: 200 + json is fine", () => {
  const res = new Response("{}", { status: 200, headers: { "content-type": "application/json" } });
  assert.equal(mod.looksNonStreamUnavailable(res), false);
});

test("looksNonStreamUnavailable: other 4xx/5xx are left to the caller", () => {
  assert.equal(mod.looksNonStreamUnavailable(new Response("x", { status: 400 })), false);
  assert.equal(mod.looksNonStreamUnavailable(new Response("x", { status: 500 })), false);
});

test("shouldFallbackToStream: a streamed request never falls back", () => {
  assert.equal(
    mod.shouldFallbackToStream({ streamBody: true, response: new Response("x", { status: 406 }) }),
    false,
  );
});

test("shouldFallbackToStream: a non-streamed 406 does", () => {
  assert.equal(
    mod.shouldFallbackToStream({ streamBody: false, response: new Response("x", { status: 406 }) }),
    true,
  );
});

test("aggregateSse: content chunks become one message", async () => {
  const res = sse([
    chunk({
      id: "chatcmpl-1",
      object: "chat.completion.chunk",
      created: 111,
      model: "m",
      choices: [{ index: 0, delta: { role: "assistant", content: "Hel" } }],
    }),
    chunk({
      id: "chatcmpl-1",
      choices: [{ index: 0, delta: { content: "lo!" }, finish_reason: "stop" }],
      usage: { prompt_tokens: 3, completion_tokens: 2, total_tokens: 5 },
    }),
    "data: [DONE]\n\n",
  ]);
  const out = await mod.aggregateSse(res);
  assert.equal(out.object, "chat.completion");
  assert.equal(out.id, "chatcmpl-1");
  assert.equal(out.created, 111);
  assert.equal(out.model, "m");
  assert.equal(out.choices[0].message.role, "assistant");
  assert.equal(out.choices[0].message.content, "Hello!");
  assert.equal(out.choices[0].finish_reason, "stop");
  assert.deepEqual(out.usage, { prompt_tokens: 3, completion_tokens: 2, total_tokens: 5 });
});

test("aggregateSse: reasoning_content is kept separately", async () => {
  const res = sse([
    chunk({ choices: [{ index: 0, delta: { reasoning_content: "think " } }] }),
    chunk({ choices: [{ index: 0, delta: { reasoning_content: "more" } }] }),
    chunk({ choices: [{ index: 0, delta: { content: "answer" }, finish_reason: "stop" }] }),
  ]);
  const out = await mod.aggregateSse(res);
  assert.equal(out.choices[0].message.reasoning_content, "think more");
  assert.equal(out.choices[0].message.content, "answer");
});

test("aggregateSse: tool_calls are joined per index", async () => {
  const res = sse([
    chunk({
      choices: [
        { index: 0, delta: { tool_calls: [{ index: 0, id: "call_1", type: "function", function: { name: "get_", arguments: "{\"a\":" } }] } },
      ],
    }),
    chunk({
      choices: [
        { index: 0, delta: { tool_calls: [{ index: 0, function: { name: "weather", arguments: "1}" } }] } },
      ],
    }),
    chunk({ choices: [{ index: 0, delta: {}, finish_reason: "tool_calls" }] }),
  ]);
  const out = await mod.aggregateSse(res);
  const tc = out.choices[0].message.tool_calls;
  assert.equal(tc.length, 1);
  assert.equal(tc[0].id, "call_1");
  assert.equal(tc[0].type, "function");
  assert.equal(tc[0].function.name, "get_weather");
  assert.equal(tc[0].function.arguments, '{"a":1}');
  assert.equal(out.choices[0].finish_reason, "tool_calls");
});

test("aggregateSse: id/created/model default when the upstream omits them", async () => {
  const res = sse([chunk({ choices: [{ index: 0, delta: { content: "x" }, finish_reason: "stop" }] })]);
  const out = await mod.aggregateSse(res);
  assert.match(out.id, /^chatcmpl-/);
  assert.ok(Number.isInteger(out.created) && out.created > 0);
  assert.equal(out.model, "");
});

test("aggregateSse: keepalive comments and blank lines are ignored", async () => {
  const res = sse([
    ": keepalive\n\n",
    "\n",
    chunk({ choices: [{ index: 0, delta: { content: "ok" }, finish_reason: "stop" }] }),
    "data: [DONE]\n\n",
  ]);
  const out = await mod.aggregateSse(res);
  assert.equal(out.choices[0].message.content, "ok");
});

test("aggregateSse: a single line split across reads is reassembled", async () => {
  const payload = chunk({ choices: [{ index: 0, delta: { content: "split" }, finish_reason: "stop" }] });
  const cut = Math.floor(payload.length / 2);
  const body = new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(payload.slice(0, cut)));
      controller.enqueue(new TextEncoder().encode(payload.slice(cut)));
      controller.close();
    },
  });
  const out = await mod.aggregateSse(new Response(body, { status: 200, headers: { "content-type": "text/event-stream" } }));
  assert.equal(out.choices[0].message.content, "split");
});

test("aggregateSse: a stream with no data chunks returns null", async () => {
  const out = await mod.aggregateSse(sse([": keepalive\n\n", "data: [DONE]\n\n"]));
  assert.equal(out, null);
});

test("aggregateSse: system_fingerprint and usage from the final chunk survive", async () => {
  const res = sse([
    chunk({ choices: [{ index: 0, delta: { content: "a" } }] }),
    chunk({
      choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
      system_fingerprint: "vllm-1",
      usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2, prompt_tokens_details: { cached_tokens: 1 } },
    }),
  ]);
  const out = await mod.aggregateSse(res);
  assert.equal(out.system_fingerprint, "vllm-1");
  assert.equal(out.usage.prompt_tokens_details.cached_tokens, 1);
});

test("aggregateSseResponse: 200 json Response from an SSE body", async () => {
  const res = sse([chunk({ choices: [{ index: 0, delta: { content: "hi" }, finish_reason: "stop" }] })]);
  const out = await mod.aggregateSseResponse(res);
  assert.equal(out.status, 200);
  assert.equal(out.headers.get("content-type"), "application/json");
  const j = await out.json();
  assert.equal(j.choices[0].message.content, "hi");
});

test("aggregateSseResponse: returns the original response when nothing parsed", async () => {
  const res = sse([": keepalive\n\n"]);
  const out = await mod.aggregateSseResponse(res);
  assert.equal(out, res);
});

/* ---- fetch-level fallback wiring ---- */

const { createAuthedFetch } = await import(pathToFileURL(path.join(ROOT, "lib/fetch.mjs")).href);

const makeFetch = (handler) => {
  const calls = [];
  const f = createAuthedFetch({
    getAuth: async () => ({ type: "oauth", access: "TOKEN", expires: Date.now() + 9e6 }),
    persistAuth: async () => {},
    refresh: async () => null,
    loadJwt: async () => null,
    fetchImpl: async (input, init) => {
      calls.push({ input: String(input), body: init?.body });
      return handler(input, init);
    },
    baseUrl: "x",
  });
  return { f, calls };
};

const ask = async (f, stream) => {
  const body = JSON.stringify({
    model: "GLM-5.3-DevEco",
    stream,
    messages: [{ role: "user", content: "hi" }],
  });
  return f("https://cn.devecostudio.huawei.com/sse/codeGenie/maas/v2/chat/completions", {
    method: "POST",
    body,
    headers: { "content-type": "application/json" },
  });
};

test("fetch: /no-stream 406 → retry as stream → aggregate to JSON", async () => {
  const { f, calls } = makeFetch((input) => {
    const u = String(input);
    if (u.includes("/no-stream/")) return new Response("{\"message\":\"Accept application/json is not supported\"}", { status: 406, headers: { "content-type": "application/json" } });
    return new Response(
      [
        `data: ${JSON.stringify({ id: "c1", object: "chat.completion.chunk", created: 5, model: "m", choices: [{ index: 0, delta: { role: "assistant", content: "Hi" } }] })}\n\n`,
        `data: ${JSON.stringify({ id: "c1", choices: [{ index: 0, delta: {}, finish_reason: "stop" }], usage: { total_tokens: 7 } })}\n\n`,
        "data: [DONE]\n\n",
      ].join(""),
      { status: 200, headers: { "content-type": "text/event-stream" } },
    );
  });
  const res = await ask(f, false);
  assert.equal(res.status, 200);
  assert.equal(res.headers.get("content-type"), "application/json");
  const j = await res.json();
  assert.equal(j.object, "chat.completion");
  assert.equal(j.choices[0].message.content, "Hi");
  assert.equal(j.usage.total_tokens, 7);

  const chats = calls.filter((c) => c.input.includes("chat/completions"));
  assert.equal(chats.length, 2);
  assert.ok(chats[0].input.includes("/no-stream/"));
  assert.ok(chats[1].input.endsWith("/maas/v2/chat/completions"));
  assert.equal(JSON.parse(chats[1].body).stream, true);
});

test("fetch: /no-stream returning SSE directly → aggregate without a retry", async () => {
  const { f, calls } = makeFetch(() =>
    new Response(
      [`data: ${JSON.stringify({ id: "c2", choices: [{ index: 0, delta: { content: "yo" }, finish_reason: "stop" }] })}\n\n`, "data: [DONE]\n\n"].join(""),
      { status: 200, headers: { "content-type": "text/event-stream" } },
    ),
  );
  const res = await ask(f, false);
  assert.equal(res.headers.get("content-type"), "application/json");
  assert.equal((await res.json()).choices[0].message.content, "yo");
  assert.equal(calls.filter((c) => c.input.includes("chat/completions")).length, 1);
});

test("fetch: a working /no-stream JSON answer is untouched", async () => {
  const json = '{"id":"x","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"fine"},"finish_reason":"stop"}]}';
  const { f, calls } = makeFetch(() => new Response(json, { status: 200, headers: { "content-type": "application/json" } }));
  const res = await ask(f, false);
  assert.equal(res.status, 200);
  assert.equal(await res.text(), json);
  assert.equal(calls.filter((c) => c.input.includes("chat/completions")).length, 1);
});

test("fetch: a streamed request is left alone (no /no-stream, no aggregation)", async () => {
  const { f, calls } = makeFetch(() =>
    new Response(`data: ${JSON.stringify({ choices: [{ index: 0, delta: { content: "s" }, finish_reason: "stop" }] })}\n\ndata: [DONE]\n\n`, {
      status: 200,
      headers: { "content-type": "text/event-stream" },
    }),
  );
  const res = await ask(f, true);
  assert.equal(res.headers.get("content-type"), "text/event-stream");
  const chats = calls.filter((c) => c.input.includes("chat/completions"));
  assert.equal(chats.length, 1);
  assert.ok(!chats[0].input.includes("/no-stream/"));
});

test("fetch: a non-406 error from /no-stream is passed through, not retried", async () => {
  const { f, calls } = makeFetch(() => new Response('{"error":"boom"}', { status: 400, headers: { "content-type": "application/json" } }));
  const res = await ask(f, false);
  assert.equal(res.status, 400);
  assert.equal(calls.filter((c) => c.input.includes("chat/completions")).length, 1);
});
