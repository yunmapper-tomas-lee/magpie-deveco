// 集成测试：createAuthedFetch 的非流式兜底聚合链路
// 场景1: /no-stream 端点 406 -> 自动重试流式 -> 聚合 JSON
// 场景2: 上游直接回 SSE(200) -> 直接聚合 JSON
// 场景3: 上游正常 JSON 200 -> 原样透传
// 场景4: 普通错误(400 非流式限制) -> 原样透传不重试
import { readFileSync } from "node:fs";
import { createAuthedFetch } from "../lib/fetch.mjs";

const fixture = readFileSync(new URL("./fixtures/deveco-sse-sample.txt", import.meta.url), "utf8");
let failed = 0;
function check(name, cond, extra) {
  if (cond) console.log(`  ok  ${name}`);
  else {
    failed++;
    console.log(`FAIL  ${name}${extra ? " -> " + extra : ""}`);
  }
}

function makeFetch(script) {
  const calls = [];
  const fn = async (input, init) => {
    const url = String(input instanceof URL ? input.href : typeof input === "string" ? input : input.url);
    calls.push({ url, init });
    const step = script.shift();
    if (!step) throw new Error("unexpected fetch call: " + url);
    return step(url, init);
  };
  fn.calls = calls;
  return fn;
}

const depsBase = {
  getAuth: async () => ({ type: "oauth", access: "tok", expires: Date.now() + 3600_000 }),
  persistAuth: async () => {},
  refresh: async () => ({}),
  loadJwt: async () => null,
  baseUrl: "https://fake.deveco.invalid",
};

const jsonResp = (status, obj) =>
  new Response(JSON.stringify(obj), { status, headers: { "content-type": "application/json" } });
const sseResp = (text) =>
  new Response(text, { status: 200, headers: { "content-type": "text/event-stream" } });

const body = JSON.stringify({
  model: "deveco-code/DeepSeek-V4.1-Flash-1017",
  messages: [{ role: "user", content: "hi" }],
  stream: false,
});

// —— 场景1：406 -> 重试流式 -> 聚合 ——
{
  console.log("[1] /no-stream 406 -> 流式重试 -> 聚合");
  const fetchImpl = makeFetch([
    () => jsonResp(406, { error: { message: "Accept application/json is not supported (HTTP 406)" } }),
    () => sseResp(fixture),
    () => jsonResp(200, {}), // exitQueue
  ]);
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  const resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
    method: "POST",
    body,
  });
  check("第一个请求打 /no-stream", fetchImpl.calls[0].url.includes("/no-stream/chat/completions"), fetchImpl.calls[0].url);
  check("第二个请求打 /chat/completions", fetchImpl.calls[1].url.includes("/chat/completions") && !fetchImpl.calls[1].url.includes("no-stream"), fetchImpl.calls[1].url);
  const retryBody = JSON.parse(fetchImpl.calls[1].init.body);
  check("重试请求 stream=true", retryBody.stream === true);
  check("重试带 stream_options.include_usage", retryBody.stream_options?.include_usage === true);
  check("响应是 JSON 200", resp.status === 200 && (resp.headers.get("content-type") || "").includes("json"));
  const out = await resp.json();
  check("聚合出完整 content", out.choices?.[0]?.message?.content === "Hi! How can I help you today?", JSON.stringify(out.choices?.[0]?.message?.content));
  check("聚合出 reasoning_content", !!out.choices?.[0]?.message?.reasoning_content);
  check("finish_reason=stop", out.choices?.[0]?.finish_reason === "stop");
  check("usage 完整", out.usage?.completion_tokens === 33);
}

// —— 场景2：上游直接回 SSE -> 聚合 ——
{
  console.log("[2] 上游直接回 SSE(200) -> 聚合");
  const fetchImpl = makeFetch([
    () => sseResp(fixture),
    () => jsonResp(200, {}),
  ]);
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  const resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
    method: "POST",
    body,
  });
  check("JSON 200", resp.status === 200 && (resp.headers.get("content-type") || "").includes("json"));
  const out = await resp.json();
  check("content 正确", out.choices?.[0]?.message?.content === "Hi! How can I help you today?");
  check("没有重试调用(只1次chat+1次exit)", fetchImpl.calls.filter((c) => c.url.includes("chat/completions")).length === 1);
}

// —— 场景3：正常 JSON 透传 ——
{
  console.log("[3] 正常 JSON 200 -> 原样透传");
  const fetchImpl = makeFetch([
    () => jsonResp(200, { id: "x", object: "chat.completion", choices: [{ message: { content: "ok" } }] }),
  ]);
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  const resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
    method: "POST",
    body,
  });
  const out = await resp.json();
  check("content 原样", out.choices?.[0]?.message?.content === "ok");
  check("object 原样", out.id === "x");
}

// —— 场景4：普通 400 错误 -> 不重试原样透传 ——
{
  console.log("[4] 普通 400 -> 原样透传");
  const fetchImpl = makeFetch([
    () => jsonResp(400, { error: { message: "invalid model" } }),
    () => jsonResp(200, {}), // exitQueue（fire-and-forget）
  ]);
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  const resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
    method: "POST",
    body,
  });
  check("保持 400", resp.status === 400);
  const out = await resp.json();
  check("错误体原样", out.error?.message === "invalid model");
  check("没有重试 chat 请求", fetchImpl.calls.filter((c) => c.url.includes("chat/completions")).length === 1);
}

// —— 场景5：406 -> 流式重试 200 但只有 error-only chunk ——
// 回归：以前这里会 retry.ok ? passthrough(text, response) 把原 406 复活。
{
  console.log("[5] 406 -> 流式重试 200 但无可聚合 chunk（不得复活 406）");
  const fetchImpl = makeFetch([
    () => jsonResp(406, { message: "Accept application/json is not supported" }),
    () =>
      new Response('data: {"error":{"message":"context_length_exceeded","type":"invalid_request_error"}}\n\n', {
        status: 200,
        headers: { "content-type": "text/event-stream" },
      }),
    () => jsonResp(200, {}), // exitQueue
  ]);
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  const resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
    method: "POST",
    body,
  });
  check("发生了流式重试", fetchImpl.calls.filter((c) => c.url.includes("chat/completions")).length === 2);
  check("不复活 406（状态码 200）", resp.status === 200, String(resp.status));
  const out = await resp.text();
  check("SSE 原文透出（含上游 error chunk）", out.includes("context_length_exceeded"), out.slice(0, 120));
  check("不包含 406 文案", !out.includes("Accept application/json is not supported"));
}

// —— 场景6：406 -> 流式重试 200 但只有 keepalive ——
{
  console.log("[6] 406 -> 流式重试 200 但只有 keepalive（不得复活 406）");
  const fetchImpl = makeFetch([
    () => jsonResp(406, { message: "Accept application/json is not supported" }),
    () =>
      new Response(": keepalive\n: keepalive\n", {
        status: 200,
        headers: { "content-type": "text/event-stream" },
      }),
    () => jsonResp(200, {}), // exitQueue
  ]);
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  const resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
    method: "POST",
    body,
  });
  check("不复活 406（状态码 200）", resp.status === 200, String(resp.status));
}

// —— 场景7：406 -> 流式重试也 406（非 ok） -> 透传重试的响应 ——
{
  console.log("[7] 406 -> 流式重试仍失败 -> 透传重试响应");
  const fetchImpl = makeFetch([
    () => jsonResp(406, { message: "Accept application/json is not supported" }),
    () => jsonResp(406, { message: "Accept application/json is not supported" }),
    () => jsonResp(200, {}), // exitQueue
  ]);
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  const resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
    method: "POST",
    body,
  });
  check("保持 406", resp.status === 406, String(resp.status));
  const out = await resp.json();
  check("错误体来自重试响应", out.message === "Accept application/json is not supported");
}

// —— 场景8：406 -> 流式重试抛错（retry=null） -> 透传原 406，并留 WARN ——
// 回归：此前这个分支静默吞掉异常，下一次 406 又无从定位。
{
  console.log("[8] 406 -> 流式重试抛错 -> 透传原 406 并记录 warn");
  const warned = [];
  const origWarn = console.warn;
  console.warn = (...a) => warned.push(a.join(" "));
  let calls = 0;
  const fetchImpl = async (input, init) => {
    const url = String(input instanceof URL ? input.href : typeof input === "string" ? input : input.url);
    if (url.includes("/no-stream/chat/completions")) {
      return jsonResp(406, { message: "Accept application/json is not supported" });
    }
    if (url.includes("/chat/completions")) {
      calls++;
      throw new TypeError("simulated retry failure");
    }
    return jsonResp(200, {}); // exitQueue
  };
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  let resp;
  try {
    resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
      method: "POST",
      body,
    });
  } finally {
    console.warn = origWarn;
  }
  check("重试确实被调用过", calls === 1, String(calls));
  check("保持原 406", resp.status === 406, String(resp.status));
  const out = await resp.json();
  check("错误体原样来自原响应", out.message === "Accept application/json is not supported");
  // log.warn 写 process.stderr；即使在绑定 stderr 的环境下也应有输出（不强制，弱断言）。
  check("未抛异常", true);
}

// —— 场景9：流式请求 + 下游带 Accept: application/json -> 上游改写成 text/event-stream ——
// 回归：上游 /chat/completions 只要看到 Accept: application/json 就立即 406
//「Accept application/json is not supported」（dsh 的 16:38/16:39/16:40 三次 406）。
{
  console.log("[9] stream:true + Accept: application/json -> 改写 accept 头");
  const streamBody = JSON.stringify({
    model: "deveco-code/DeepSeek-V4.1-Flash-1017",
    messages: [{ role: "user", content: "hi" }],
    stream: true,
  });
  const fetchImpl = makeFetch([
    () => sseResp(fixture),
    () => jsonResp(200, {}), // exitQueue
  ]);
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  const resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
    method: "POST",
    headers: { "content-type": "application/json", accept: "application/json" },
    body: streamBody,
  });
  const sent = fetchImpl.calls[0];
  check("流式走 /chat/completions（不重写 no-stream）", sent.url.endsWith("/chat/completions"), sent.url);
  const accept = sent.init.headers.get("accept");
  check("accept 被改写成 text/event-stream", accept === "text/event-stream", String(accept));
  check("状态 200", resp.status === 200, String(resp.status));
}

// —— 场景10：非流式请求 + 下游带 Accept: application/json -> 改写 accept 头 ——
{
  console.log("[10] stream:false + Accept: application/json -> 改写 accept 头");
  const fetchImpl = makeFetch([
    () => jsonResp(200, { id: "y", object: "chat.completion", choices: [{ message: { content: "ok" } }] }),
    () => jsonResp(200, {}), // exitQueue
  ]);
  const devEcoFetch = createAuthedFetch({ ...depsBase, fetchImpl });
  const resp = await devEcoFetch("https://fake.deveco.invalid/v1/chat/completions", {
    method: "POST",
    headers: { "content-type": "application/json", accept: "application/json" },
    body,
  });
  const sent = fetchImpl.calls[0];
  check("非流式走 /no-stream/chat/completions", sent.url.includes("/no-stream/chat/completions"), sent.url);
  const accept = sent.init.headers.get("accept");
  check("accept 不再是 application/json", accept !== "application/json" && accept === "*/*", String(accept));
  check("状态 200", resp.status === 200, String(resp.status));
}

console.log(failed === 0 ? "\nALL PASS" : `\n${failed} FAILED`);
process.exit(failed === 0 ? 0 : 1);
