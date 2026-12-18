// 非流式兜底聚合：/no-stream/chat/completions 用不了时的兜底路径。
//
// DevEco 的非流式路径是 `/no-stream/chat/completions`，但这条路径有两个缺口：
//   1. 有些模型/端点对它回 406 `Accept application/json is not supported`；
//   2. 它有时直接回 SSE（text/event-stream），而不是一个整包 chat.completion。
//
// 这里提供两件事：
//   - `looksNonStreamUnavailable(res)`：判断响应是不是"非流式走不通"
//     （406 / 任何非 2xx 的 Accept 报错 / 2xx 却回了 event-stream）。
//   - `aggregateSseToCompletion(res)`：把一条 SSE 流拼成一个 OpenAI 风格的
//     chat.completion JSON（content / reasoning_content / tool_calls / usage）。
//
// 聚合原则：上游给什么就拼什么，不发明字段；用量取最后一个带 usage 的 chunk；
// finish_reason 取最后一个非空的；id/created/model/system_fingerprint 取首个 chunk，
// 缺失时给 PI 可用的占位（id 用 "chatcmpl-<随机>"）。

const encoder = new TextEncoder();

/** 响应是不是"非流式走不通"。 */
export function looksNonStreamUnavailable(res) {
  if (!res) return false;
  if (res.status === 406) return true;
  if (!res.ok) {
    // 其他错误不动：让上游的真实错误透出去（后续由溢出重写等处理）。
    return false;
  }
  const ct = (res.headers?.get?.("content-type") || "").toLowerCase();
  return ct.includes("text/event-stream");
}

/** 把一条 SSE 流拼成 chat.completion 对象（返回对象，不返回 Response）。 */
export async function aggregateSse(res) {
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let pending = "";

  let id = "";
  let created = 0;
  let model = "";
  let systemFingerprint;
  let finishReason = null;
  let usage;
  let role = "assistant";

  let content = "";
  let reasoning = "";
  /** index -> {id, type, function:{name, arguments}} */
  const toolCalls = new Map();
  let sawAnything = false;

  const handleLine = (line) => {
    const trimmed = line.trimStart();
    if (!trimmed.startsWith("data:")) return;
    const data = trimmed.slice(5).trim();
    if (!data || data === "[DONE]") return;
    let chunk;
    try {
      chunk = JSON.parse(data);
    } catch {
      return;
    }
    if (!chunk || typeof chunk !== "object") return;
    sawAnything = true;

    if (chunk.id && !id) id = String(chunk.id);
    if (chunk.created && !created) created = Number(chunk.created) || 0;
    if (chunk.model && !model) model = String(chunk.model);
    if (chunk.system_fingerprint !== undefined) systemFingerprint = chunk.system_fingerprint;
    if (chunk.usage && typeof chunk.usage === "object") usage = chunk.usage;

    const choice = Array.isArray(chunk.choices) ? chunk.choices[0] : undefined;
    if (!choice) return;
    if (choice.finish_reason) finishReason = choice.finish_reason;
    const delta = choice.delta;
    if (!delta || typeof delta !== "object") return;
    if (typeof delta.role === "string" && delta.role) role = delta.role;
    if (typeof delta.content === "string") content += delta.content;
    if (typeof delta.reasoning_content === "string") reasoning += delta.reasoning_content;

    if (Array.isArray(delta.tool_calls)) {
      for (const tc of delta.tool_calls) {
        if (!tc || typeof tc !== "object") continue;
        const index = Number.isInteger(tc.index) ? tc.index : 0;
        let slot = toolCalls.get(index);
        if (!slot) {
          slot = { id: "", type: "function", function: { name: "", arguments: "" } };
          toolCalls.set(index, slot);
        }
        if (tc.id) slot.id = String(tc.id);
        if (tc.type) slot.type = String(tc.type);
        const fn = tc.function;
        if (fn && typeof fn === "object") {
          if (typeof fn.name === "string" && fn.name) slot.function.name += fn.name;
          if (typeof fn.arguments === "string") slot.function.arguments += fn.arguments;
        }
      }
    }
  };

  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    pending += decoder.decode(value, { stream: true });
    const lines = pending.split("\n");
    pending = lines.pop() ?? "";
    for (const line of lines) handleLine(line);
  }
  if (pending) handleLine(pending);

  if (!sawAnything) return null;

  const message = { role, content };
  if (reasoning) message.reasoning_content = reasoning;
  if (toolCalls.size > 0) {
    message.tool_calls = [...toolCalls.entries()]
      .sort((a, b) => a[0] - b[0])
      .map(([, tc]) => tc);
  }

  const completion = {
    id: id || `chatcmpl-${crypto.randomUUID().replace(/-/g, "")}`,
    object: "chat.completion",
    created: created || Math.floor(Date.now() / 1000),
    model: model || "",
    choices: [
      {
        index: 0,
        message,
        finish_reason: finishReason ?? (toolCalls.size > 0 ? "tool_calls" : "stop"),
      },
    ],
  };
  if (systemFingerprint !== undefined) completion.system_fingerprint = systemFingerprint;
  if (usage !== undefined) completion.usage = usage;
  return completion;
}

/** 把聚合结果包成 Response（application/json）。 */
export function completionResponse(completion) {
  const body = JSON.stringify(completion);
  return new Response(body, {
    status: 200,
    statusText: "OK",
    headers: {
      "content-type": "application/json",
      "content-length": String(encoder.encode(body).length),
    },
  });
}

/** 一条 SSE 响应 → 一个 chat.completion Response。 */
export async function aggregateSseResponse(res) {
  const completion = await aggregateSse(res);
  if (!completion) return res;
  return completionResponse(completion);
}

/**
 * 决定是否要从"非流式"降级到"流式 + 聚合"。
 * 只有请求原本是非流式的才需要兜底：已经要流的，本来就该走流式。
 */
export function shouldFallbackToStream({ streamBody, response }) {
  if (streamBody) return false;
  return looksNonStreamUnavailable(response);
}
