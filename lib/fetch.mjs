// Direct-to-upstream authed fetch for the magpie DevEco provider.
//
// 这是 vendor `dist/plugin.js` 里 buildAuthedFetch 的「路线 B」版本：
//   - 剥掉本地代理分支（isProxyUrl / PROXY_BASE_URL / startProxy）——
//     magpie 是唯一网关，插件直连 DEVECO_API_BASE。
//   - 会话亲和优先用 magpie 传入的 input.sessionID（若有），否则退回
//     从 body 推断 conversationKey（与 vendor 行为一致）。
//   - 保留全部 DevEco 私有怪癖修复与队列槽释放：
//       normalizeOpenAIChatBody / applyVisionRouting /
//       Chat-Id、Session-Id、x-deveco-* 头 / exitSessionQueue。
//   - token 刷新沿用 vendor 的手写分支（首版与 magpie auth.refresh 并存无害）。
//
// 通过依赖注入拿到 getAuth / persistAuth / fetchImpl / baseUrl，便于测试，
// 也让「用宿主 fetch 还是 envFetch」成为一个可切换的开关。
import {
  ACCESS_TOKEN_EXPIRES_MS,
  DEVECO_EXIT_QUEUE_URL,
  PLUGIN_VERSION,
  log,
  normalizeAffinityId,
  upstreamModelId,
} from "./vendor/config.js";
import { normalizeOpenAIChatBody } from "./vendor/openai-normalize.js";
import { applyVisionRouting } from "./vendor/vision-routing.js";
import { getDevecoProviderConfig } from "./vendor/models.js";
import { conversationKey } from "./conversation-key.mjs";
import {
  rewriteOverflowResponseAsync,
  wrapOverflowStreaming,
} from "./overflow.mjs";
import { aggregateSseResponse, shouldFallbackToStream } from "./no-stream.mjs";
import { isEuropeanTimezone, localTimezone } from "./region.mjs";

/** 判定一个值是否 oauth 形态（与 vendor 保持一致）。 */
function isOAuthLike(v) {
  return !!v && typeof v === "object" && v.type === "oauth";
}

/** 释放上游服务端队列槽（与 vendor exitQueue 语义一致：一次重试）。 */
function makeExitQueue(fetchImpl) {
  return function exitQueue(key, chatId, model, token, taskId) {
    const url = `${DEVECO_EXIT_QUEUE_URL}?modelId=${encodeURIComponent(model)}`;
    const attempt = (retriesLeft) => {
      fetchImpl(url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "Session-Id": key,
          "Chat-Id": chatId,
          "x-deveco-session": key,
          "x-deveco-task": taskId,
          Authorization: `Bearer ${token}`,
        },
        signal: AbortSignal.timeout(5_000),
      })
        .then((r) => {
          if (r.ok) log.debug(`exitSessionQueue -> ${r.status}`);
          else if (retriesLeft > 0) {
            log.warn(`exitSessionQueue -> HTTP ${r.status}, retrying`);
            setTimeout(() => attempt(retriesLeft - 1), 500);
          } else log.warn(`exitSessionQueue -> HTTP ${r.status}`);
        })
        .catch((err) => {
          if (retriesLeft > 0) {
            log.warn("exitSessionQueue failed, retrying", { error: String(err) });
            setTimeout(() => attempt(retriesLeft - 1), 500);
          } else log.warn("exitSessionQueue failed", { error: String(err) });
        });
    };
    attempt(1);
  };
}

/**
 * 构造直连上游的 fetch。
 * @param {object} deps
 * @param {() => Promise<any>} deps.getAuth        magpie auth.loader 注入的 getAuth
 * @param {(a,r,e)=>Promise<void>} deps.persistAuth 刷新后写回 magpie 账号存储
 * @param {(token)=>Promise<any>} deps.refresh      刷新 access token（vendor loginService.refreshToken）
 * @param {(jwt)=>Promise<any>|any} deps.loadJwt     读取长效 jwtToken（vendor tokenStore.load）
 * @param {Function} deps.fetchImpl                 实际发请求的 fetch（宿主/Bun fetch 或 envFetch）
 * @param {string} deps.baseUrl                     上游 base（DEVECO_API_BASE）
 */
export function createAuthedFetch(deps) {
  const {
    getAuth,
    persistAuth,
    refresh,
    loadJwt,
    fetchImpl,
    baseUrl,
  } = deps;
  const exitQueue = makeExitQueue(fetchImpl);
  // 每个会话的 Chat-Id（与 vendor 一样带 500 上限）。
  const sessionChatIdMap = new Map();

  return async function devEcoFetch(requestInput, init) {
    // 欧洲时区拦截（与官方客户端一致：返回 451）。
    if (isEuropeanTimezone(localTimezone())) {
      return new Response(
        JSON.stringify({
          error: {
            message:
              "DevEco Code 仅面向中国大陆地区提供服务，不支持欧洲时区发起请求。",
            type: "invalid_request_error",
          },
        }),
        {
          status: 451,
          statusText: "Unavailable For Legal Reasons",
          headers: { "content-type": "application/json", "X-Magpie-Sign-In": "kept" },
        },
      );
    }

    if (init?.headers) {
      if (init.headers instanceof Headers) {
        init.headers.delete("authorization");
        init.headers.delete("Authorization");
      } else if (Array.isArray(init.headers)) {
        init.headers = init.headers.filter(([k]) => k.toLowerCase() !== "authorization");
      } else {
        const h = { ...init.headers };
        delete h["authorization"];
        delete h["Authorization"];
        init.headers = h;
      }
    }

    const current = await getAuth();
    if (!isOAuthLike(current)) {
      // 未登录：原样透传（magpie 会给用户「需要登录」的提示）。
      return fetchImpl(requestInput, init);
    }

    // —— token 续期（vendor 手写分支，与 magpie auth.refresh 并存无害）——
    if (!current.access || (current.expires ?? 0) < Date.now()) {
      const jwtToken = await loadJwt();
      if (jwtToken) {
        const refreshed = await refresh(jwtToken);
        if (refreshed?.accessToken) {
          const exp = Date.now() + ACCESS_TOKEN_EXPIRES_MS;
          await persistAuth(refreshed.accessToken, refreshed.refreshToken, exp);
          current.access = refreshed.accessToken;
          if (current.refresh !== undefined) current.refresh = refreshed.refreshToken;
          current.expires = exp;
        } else {
          return new Response(
            JSON.stringify({ error: "Token refresh failed. Please re-login." }),
            { status: 401, headers: { "Content-Type": "application/json" } },
          );
        }
      } else {
        return new Response(
          JSON.stringify({ error: "DevEco login expired. Please re-login." }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        );
      }
    }

    const headers = new Headers();
    if (init?.headers) {
      if (init.headers instanceof Headers) {
        init.headers.forEach((v, k) => headers.set(k, v));
      } else if (Array.isArray(init.headers)) {
        for (const [k, v] of init.headers) if (v !== undefined) headers.set(k, String(v));
      } else {
        for (const [k, v] of Object.entries(init.headers))
          if (v !== undefined) headers.set(k, String(v));
      }
    }
    if (current.access) headers.set("authorization", `Bearer ${current.access}`);
    headers.set("lang", "en");

    let finalInput = requestInput;
    // 非流式请求的原始 URL：/no-stream 走不通时要退回它并改成流式重试。
    let streamInput = requestInput;
    let convKey = crypto.randomUUID().replace(/-/g, "");
    let upstreamModel = "";
    let streamBody = false;
    let bodyForFetch;

    if (typeof init?.body === "string") {
      try {
        const parsed = JSON.parse(init.body);
        let modelRewritten = false;
        if (typeof parsed.model === "string") {
          upstreamModel = parsed.model;
          const upstream = upstreamModelId(upstreamModel);
          if (upstream !== upstreamModel) {
            parsed.model = upstream;
            upstreamModel = upstream;
            modelRewritten = true;
          }
        }
        if (parsed.stream === true) streamBody = true;

        // 会话亲和：优先 magpie 给的 input.sessionID，其次退回头/body 推断。
        const explicit =
          headers.get("x-deveco-session") ||
          headers.get("x-session-affinity") ||
          headers.get("x-session-id") ||
          (init && init.__magpieSessionId) ||
          "";
        convKey = (explicit && normalizeAffinityId(explicit)) || conversationKey(parsed);

        const normalized = normalizeOpenAIChatBody(parsed);
        const routing = applyVisionRouting(normalized.body);
        if (routing) {
          upstreamModel = routing.upstreamModel;
          if (routing.rerouted || routing.imagesStripped || normalized.changed || modelRewritten) {
            bodyForFetch = JSON.stringify(routing.body);
          }
        }
        if (!streamBody) {
          const makeUrl = (input) =>
            input instanceof URL
              ? new URL(input.toString())
              : new URL(typeof input === "string" ? input : input.url);
          const streamUrl = makeUrl(requestInput);
          streamInput = streamUrl;
          const url = makeUrl(requestInput);
          url.pathname = url.pathname
            .replace(/\/$/, "")
            .replace(/\/chat\/completions$/, "/no-stream/chat/completions");
          finalInput = url;
        }
      } catch {
        /* ignore */
      }
    }

    let chatId = sessionChatIdMap.get(convKey);
    if (!chatId) {
      if (sessionChatIdMap.size >= 500) {
        sessionChatIdMap.delete(sessionChatIdMap.keys().next().value);
      }
      chatId = crypto.randomUUID().replace(/-/g, "");
      sessionChatIdMap.set(convKey, chatId);
    }
    const incomingTask = headers.get("x-deveco-task");
    const taskId =
      (incomingTask && normalizeAffinityId(incomingTask)) ||
      crypto.randomUUID().replace(/-/g, "");
    headers.set("Chat-Id", chatId);
    headers.set("Session-Id", convKey);
    headers.set("x-deveco-session", convKey);
    headers.set("x-deveco-task", taskId);
    headers.set("x-deveco-client", `deveco-code@${PLUGIN_VERSION}`);

    const initForFetch = { ...init, headers };
    if (bodyForFetch !== undefined) initForFetch.body = bodyForFetch;
    // 流式重试要用的 body：把 stream 置 true（原 body 是字符串才有得改）。
    const streamBodyForRetry = () => {
      if (typeof init?.body !== "string") return undefined;
      try {
        const parsed = JSON.parse(init.body);
        parsed.stream = true;
        return JSON.stringify(parsed);
      } catch {
        return undefined;
      }
    };

    // 顺带触发一次模型清单拉取/缓存（与 vendor 一致，best-effort）。
    void getDevecoProviderConfig(current.access ?? "").catch(() => {});

    const token = current.access ?? "";
    const release = () => exitQueue(convKey, chatId, upstreamModel, token, taskId);

    let response;
    try {
      response = await fetchImpl(finalInput, initForFetch);
    } catch (err) {
      if (upstreamModel) release();
      throw err;
    }

    // 非流式兜底：/no-stream 用不了（406 等 Accept 报错）就退回流式端点重试一次；
    // 若 /no-stream 自己就回了 SSE，那条流直接聚合，不必再重试。
    // 两种情况下调用方都拿到一个整包 chat.completion JSON，而不是被强制流式。
    let aggregated = false;
    if (!streamBody && response.ok) {
      const ct0 = (response.headers?.get?.("content-type") || "").toLowerCase();
      if (ct0.includes("text/event-stream")) {
        response = await aggregateSseResponse(response);
        aggregated = true;
      }
    }
    if (!aggregated && shouldFallbackToStream({ streamBody, response })) {
      const retryBody = streamBodyForRetry();
      if (retryBody !== undefined) {
        try {
          const retryRes = await fetchImpl(streamInput, {
            ...initForFetch,
            body: retryBody,
          });
          if (retryRes.ok && retryRes.body) {
            const ct = (retryRes.headers?.get?.("content-type") || "").toLowerCase();
            if (ct.includes("text/event-stream")) {
              response = await aggregateSseResponse(retryRes);
            } else {
              response = retryRes;
            }
            aggregated = true;
          } else if (retryRes.ok) {
            response = retryRes;
            aggregated = true;
          }
        } catch (err) {
          log.warn("stream fallback failed, keeping non-stream response", {
            error: String(err),
          });
        }
      }
    }

    // 聚合后的整包 JSON 与上游本来就是一整包的回复一样，走非流式收尾；
    // 只有“本来就要流”且响应确实是 SSE 的，才做逐行重写和延迟释放。
    const responseIsSse = (() => {
      const ct = (response.headers?.get?.("content-type") || "").toLowerCase();
      return ct.includes("text/event-stream");
    })();
    const streaming = responseIsSse && (streamBody || aggregated);

    // 上下文溢出报错重写（OverLimitRequestBody → context_length_exceeded）。
    // 非 2xx JSON：改写响应体；流式 2xx：逐行重写 SSE 里的溢出 error 事件。
    try {
      response = await rewriteOverflowResponseAsync(response);
      if (streaming && response.ok && response.body) {
        response = wrapOverflowStreaming(response);
      }
    } catch (err) {
      log.warn("overflow rewrite failed, passing response through", { error: String(err) });
    }

    if (!upstreamModel) return response;

    // 流式：等 body 被完全消费（或客户端断开）后再释放队列槽。
    if (streaming && response.body) {
      const wrapped = response.body.pipeThrough(
        new TransformStream({
          flush() {
            release();
          },
        }),
      );
      return new Response(wrapped, {
        status: response.status,
        statusText: response.statusText,
        headers: response.headers,
      });
    }
    release();
    return response;
  };
}
