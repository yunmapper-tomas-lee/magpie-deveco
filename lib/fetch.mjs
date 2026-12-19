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
import { ensureNonStreamJson } from "./aggregate.mjs";
import {
  rewriteOverflowResponseAsync,
  wrapOverflowStreaming,
} from "./overflow.mjs";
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
    let convKey = crypto.randomUUID().replace(/-/g, "");
    let upstreamModel = "";
    let streamBody = false;
    let bodyForFetch;
    let finalBodyObj = null;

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
        finalBodyObj =
          (routing && routing.body) || (normalized && normalized.body) || parsed;
        if (!streamBody) {
          const url =
            requestInput instanceof URL
              ? new URL(requestInput.toString())
              : new URL(typeof requestInput === "string" ? requestInput : requestInput.url);
          url.pathname = url.pathname
            .replace(/\/$/, "")
            .replace(/\/chat\/completions$/, "/no-stream/chat/completions");
          finalInput = url;
        }
      } catch {
        /* ignore */
      }
    }

    // 上游 /chat/completions（流式端点）只要看到 Accept: application/json 就立刻 406
    // 「Accept application/json is not supported」（约 200ms，正文仅 54 字节），
    // /no-stream 端点则不限 Accept。下游客户端（如 dsh）会给流式请求带这份 Accept，
    // 原样转发会让请求在还没拿到任何数据前就被拒。这里统一改成上游能接受的值。
    headers.delete("accept");
    headers.set("accept", streamBody ? "text/event-stream" : "*/*");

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

    // 非流式兜底聚合：上游 /no-stream 端点拒绝（406「只支持流式」）或上游直接
    // 回 SSE 时，自动改走流式并把 SSE 聚合成标准非流式 JSON，调用方无感。
    if (!streamBody) {
      try {
        response = await ensureNonStreamJson(response, async () => {
          const retryBody = {
            ...(finalBodyObj ?? {}),
            stream: true,
            stream_options: { include_usage: true },
          };
          return fetchImpl(requestInput, {
            ...initForFetch,
            body: JSON.stringify(retryBody),
          });
        });
      } catch (err) {
        log.warn("non-stream aggregation failed, passing response through", {
          error: String(err),
        });
      }
    }

    // 上下文溢出报错重写（OverLimitRequestBody → context_length_exceeded）。
    // 非 2xx JSON：改写响应体；流式 2xx：逐行重写 SSE 里的溢出 error 事件。
    try {
      response = await rewriteOverflowResponseAsync(response);
      if (streamBody && response.ok && response.body) {
        response = wrapOverflowStreaming(response);
      }
    } catch (err) {
      log.warn("overflow rewrite failed, passing response through", { error: String(err) });
    }

    if (!upstreamModel) return response;

    // 流式：等 body 被完全消费（或客户端断开）后再释放队列槽。
    if (streamBody && response.body) {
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
