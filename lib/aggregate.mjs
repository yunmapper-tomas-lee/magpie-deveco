// SSE (chat.completion.chunk 流) → 完整 chat.completion JSON 聚合。
//
// 用于非流式兜底：上游 /no-stream 端点拒绝（406）或上游直接回 SSE 时，
// 把流式响应收齐后合成一段标准非流式 JSON 交给调用方。
//
// 聚合规则（与 OpenAI 非流式形态对齐）：
//   - content / reasoning_content 逐段拼接
//   - tool_calls 按 index 归并，function.arguments 分片拼接
//   - finish_reason 取最后一个非空
//   - usage 取最后一个携带 usage 的 chunk（通常是末尾最全）
//   - id / model / created / system_fingerprint 取见到的最后一个非空值
import { log } from "./vendor/config.js";

/** 从一段完整 SSE 文本解析并聚合；没有有效 chunk 时返回 null。 */
export function aggregateChatSse(sseText) {
  if (typeof sseText !== "string" || !sseText) return null;

  let id = null;
  let model = null;
  let created = null;
  let fingerprint = null;
  let role = "assistant";
  let content = "";
  let reasoning = "";
  const toolCallsByIndex = new Map();
  let finishReason = null;
  let usage = null;
  let sawChunk = false;

  for (const rawLine of sseText.split(/\r?\n/)) {
    const line = rawLine.trimStart();
    if (!line.startsWith("data:")) continue;
    const payload = line.slice(5).trim();
    if (!payload || payload === "[DONE]") continue;

    let chunk;
    try {
      chunk = JSON.parse(payload);
    } catch {
      continue;
    }
    if (!chunk || typeof chunk !== "object") continue;

    if (chunk.error) {
      // 流中途的错误事件：没有内容可聚合时由调用方判定失败。
      continue;
    }

    sawChunk = true;
    if (typeof chunk.id === "string" && chunk.id) id = chunk.id;
    if (typeof chunk.model === "string" && chunk.model) model = chunk.model;
    if (typeof chunk.created === "number") created = chunk.created;
    if (typeof chunk.system_fingerprint === "string" && chunk.system_fingerprint) {
      fingerprint = chunk.system_fingerprint;
    }
    if (chunk.usage && typeof chunk.usage === "object") usage = chunk.usage;

    const choices = Array.isArray(chunk.choices) ? chunk.choices : [];
    const choice = choices.find((c) => c && typeof c === "object") || null;
    if (!choice) continue;

    const delta = choice.delta || {};
    if (typeof delta.role === "string" && delta.role) role = delta.role;
    if (typeof delta.content === "string") content += delta.content;
    if (typeof delta.reasoning_content === "string") reasoning += delta.reasoning_content;
    // 个别上游用 reasoning 字段承载思考内容
    if (!reasoning && typeof delta.reasoning === "string") reasoning += delta.reasoning;

    if (Array.isArray(delta.tool_calls)) {
      for (const tc of delta.tool_calls) {
        if (!tc || typeof tc !== "object") continue;
        const idx = typeof tc.index === "number" ? tc.index : 0;
        let acc = toolCallsByIndex.get(idx);
        if (!acc) {
          acc = { id: "", type: "function", function: { name: "", arguments: "" } };
          toolCallsByIndex.set(idx, acc);
        }
        if (typeof tc.id === "string" && tc.id) acc.id = tc.id;
        if (typeof tc.type === "string" && tc.type) acc.type = tc.type;
        const fn = tc.function || {};
        if (typeof fn.name === "string" && fn.name) acc.function.name = fn.name;
        if (typeof fn.arguments === "string") acc.function.arguments += fn.arguments;
      }
    }

    if (typeof choice.finish_reason === "string" && choice.finish_reason) {
      finishReason = choice.finish_reason;
    }
  }

  if (!sawChunk) return null;

  const message = { role, content };
  if (reasoning) message.reasoning_content = reasoning;
  if (toolCallsByIndex.size > 0) {
    message.tool_calls = [...toolCallsByIndex.entries()]
      .sort((a, b) => a[0] - b[0])
      .map(([idx, tc], i) => ({
        index: idx,
        id: tc.id || `call_${i}`,
        type: tc.type,
        function: tc.function,
      }));
  }

  return {
    id: id || `chatcmpl-aggregated-${Date.now()}`,
    object: "chat.completion",
    created: created ?? Math.floor(Date.now() / 1000),
    model: model || "",
    choices: [
      {
        index: 0,
        message,
        finish_reason: finishReason || (message.tool_calls ? "tool_calls" : "stop"),
      },
    ],
    ...(usage ? { usage } : {}),
    ...(fingerprint ? { system_fingerprint: fingerprint } : {}),
  };
}

/** 判定一段错误文本是否是「只支持流式 / Accept 头被拒」类错误。 */
export function isStreamOnlyError(status, bodyText) {
  if (status === 406) return true;
  if (status !== 400 && status !== 415 && status !== 422) return false;
  const text = typeof bodyText === "string" ? bodyText : "";
  return /accept|text\/event-?stream|only\s+support.*stream|stream(ing)?\s+(only|required|not\s+support)|\bstream\b.*(must|not\s+support)|not\s+support.*stream/i.test(
    text,
  );
}

function jsonResponse(obj) {
  return new Response(JSON.stringify(obj), {
    status: 200,
    headers: { "content-type": "application/json" },
  });
}

function passthrough(text, response) {
  return new Response(text, {
    status: response.status,
    statusText: response.statusText,
    headers: response.headers,
  });
}

function looksLikeSse(text) {
  const t = text.trimStart();
  return t.startsWith("data:") || t.startsWith("event:");
}

/**
 * 非流式请求的兜底聚合：
 *   1) 上游直接回了 SSE（2xx）          → 读完整流，聚合成 chat.completion JSON
 *   2) 上游拒绝并提示「只支持流式」(406 等) → retryStream() 改走流式，SSE 聚合成 JSON
 *   3) 其他情况                          → 原样透传
 *
 * @param {Response} response 上游响应（body 未被消费）
 * @param {() => Promise<Response>} retryStream 以 stream:true 重发同一请求
 * @returns {Promise<Response>}
 */
export async function ensureNonStreamJson(response, retryStream) {
  const ct = String(response.headers?.get?.("content-type") || "").toLowerCase();

  if (response.ok) {
    if (ct.includes("text/event-stream")) {
      const text = await response.text();
      const agg = aggregateChatSse(text);
      return agg ? jsonResponse(agg) : passthrough(text, response);
    }
    if (ct.includes("json")) return response;
    const text = await response.text();
    if (looksLikeSse(text)) {
      const agg = aggregateChatSse(text);
      if (agg) return jsonResponse(agg);
    }
    return passthrough(text, response);
  }

  // 错误响应：只对「流式限制」类错误做重试，其余原样透传。
  let text = "";
  try {
    text = await response.text();
  } catch {
    /* ignore */
  }
  if (!isStreamOnlyError(response.status, text)) {
    return passthrough(text, response);
  }

  let retry = null;
  let retryErr = null;
  try {
    retry = await retryStream();
  } catch (e) {
    retry = null;
    retryErr = e;
  }
  if (!retry) {
    // 重试根本没发出去（或抛错被吞）时，这里把原 406 透传回去 —— 上层只会看到
    // 「Accept application/json is not supported」，看不出重试为何失败。
    // 把异常原文带出去，便于在下一次 406 时直接定位（AbortError / TypeError 等）。
    if (typeof log?.warn === "function") {
      log.warn("non-stream retry failed; passing the original response through", {
        status: response.status,
        error: String(retryErr?.message ?? retryErr),
      });
    }
    return passthrough(text, response);
  }

  let sseText = "";
  try {
    sseText = await retry.text();
  } catch {
    /* ignore */
  }
  const agg = aggregateChatSse(sseText);
  if (agg) return jsonResponse(agg);

  // 流式重试也没拿到可聚合的内容。
  // 注意：即使 retry.ok（200 + SSE），也不能回头透传原来的 406 —— 那会让上游的
  // 「Accept application/json is not supported」在重试已经成功的情况下复活，
  // 并且丢掉 SSE 里的真实信息。一律以重试响应为准：
  //   - 重试失败（非 2xx）：透传 sseText（或原 text）与 retry 的状态码
  //   - 重试成功但没有可聚合 chunk（error-only / keepalive-only）：退化为把
  //     原始 SSE 文本作为响应体返回，状态码仍是 200，让上层看到真实内容。
  if (retry.ok) {
    if (sseText) {
      return new Response(sseText, {
        status: retry.status,
        statusText: retry.statusText,
        headers: retry.headers,
      });
    }
    return passthrough(sseText || text, retry);
  }
  return passthrough(sseText || text, retry);
}
