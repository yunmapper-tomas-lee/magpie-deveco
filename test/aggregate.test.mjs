// 聚合逻辑测试：真实 SSE 样本 + tool_calls 分片 + 错误判定
import { readFileSync } from "node:fs";
import { aggregateChatSse, isStreamOnlyError } from "../lib/aggregate.mjs";

let failed = 0;
function check(name, cond, extra) {
  if (cond) console.log(`  ok  ${name}`);
  else {
    failed++;
    console.log(`FAIL  ${name}${extra ? " -> " + extra : ""}`);
  }
}

// 1) 真实样本（用户 curl deveco 的原样输出）
const fixture = readFileSync(new URL("./fixtures/deveco-sse-sample.txt", import.meta.url), "utf8");
const agg = aggregateChatSse(fixture);
console.log("[1] 真实 SSE 样本聚合");
check("对象生成", !!agg);
check("content 完整", agg?.choices?.[0]?.message?.content === "Hi! How can I help you today?", JSON.stringify(agg?.choices?.[0]?.message?.content));
check(
  "reasoning_content 完整拼接",
  agg?.choices?.[0]?.message?.reasoning_content === 'We need answer to "hi". Probably greeting. Need be nice. Could ask how can help. Simple.',
  JSON.stringify(agg?.choices?.[0]?.message?.reasoning_content),
);
check("finish_reason=stop", agg?.choices?.[0]?.finish_reason === "stop");
check("usage 取最全末块(含 cached_tokens)", agg?.usage?.prompt_tokens_details?.cached_tokens === 30, JSON.stringify(agg?.usage));
check("usage completion_tokens=33", agg?.usage?.completion_tokens === 33);
check("system_fingerprint 保留", agg?.system_fingerprint === "vllm-0.30.0-tp2-dp8-ep-845fc01f");
check("id/model/created 保留", agg?.model === "deveco-code/DeepSeek-V4.1-Flash-1017" && agg?.created === 1797600244 && typeof agg?.id === "string");
check("object=chat.completion", agg?.object === "chat.completion");
check("message.role=assistant", agg?.choices?.[0]?.message?.role === "assistant");

// 2) tool_calls 分片聚合
console.log("[2] tool_calls 分片聚合");
const toolSse = [
  'data: {"id":"t1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"fs_write","arguments":"{\\"path\\""}}]}}]}',
  'data: {"id":"t1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":": \\"a.txt\\"}"}}]}}]}',
  'data: {"id":"t1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call_b","type":"function","function":{"name":"shell","arguments":"{\\"cmd\\":\\"ls\\"}"}}]}}]}',
  'data: {"id":"t1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}',
  "data: [DONE]",
].join("\n");
const agg2 = aggregateChatSse(toolSse);
const tcs = agg2?.choices?.[0]?.message?.tool_calls;
check("两个 tool_calls", tcs?.length === 2, JSON.stringify(tcs));
check("index 0 参数拼接完整", tcs?.[0]?.function?.arguments === '{"path": "a.txt"}', JSON.stringify(tcs?.[0]?.function?.arguments));
check("index 0 name", tcs?.[0]?.function?.name === "fs_write" && tcs?.[0]?.id === "call_a");
check("index 1 完整", tcs?.[1]?.function?.arguments === '{"cmd":"ls"}' && tcs?.[1]?.function?.name === "shell");
check("finish_reason=tool_calls", agg2?.choices?.[0]?.finish_reason === "tool_calls");

// 3) 无 chunk / 空输入
console.log("[3] 边界情况");
check("空文本 -> null", aggregateChatSse("") === null);
check("只有 [DONE] -> null", aggregateChatSse("data: [DONE]\n") === null);
check("纯 keepalive -> null", aggregateChatSse(": keepalive\n") === null);

// 4) isStreamOnlyError
console.log("[4] 流式限制错误判定");
check("406 -> true", isStreamOnlyError(406, "") === true);
check("400+Accept 文案 -> true", isStreamOnlyError(400, '{"error":{"message":"Accept application/json is not supported (HTTP 406)"}}') === true);
check("400+stream must -> true", isStreamOnlyError(400, "stream must be true for this endpoint") === true);
check("400+其他 -> false", isStreamOnlyError(400, '{"error":{"message":"invalid model"}}') === false);
check("429 -> false", isStreamOnlyError(429, "Accept ... stream") === false);
check("500 -> false", isStreamOnlyError(500, "stream") === false);

console.log(failed === 0 ? "\nALL PASS" : `\n${failed} FAILED`);
process.exit(failed === 0 ? 0 : 1);
