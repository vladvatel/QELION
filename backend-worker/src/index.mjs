import {
  AuthVerificationError,
  verifyFirebaseAppCheckToken,
  verifyFirebaseIdToken,
} from "./auth.mjs";
import {
  MEDIUM_PROVIDER_CHAIN,
  runMediumCascadeStream,
  runMediumCascadeSummary,
} from "./providers.mjs";

const MAX_BODY_BYTES = 196_608; // 192 KB safety cap for 10 ms CPU & free TPM tiers
const MAX_HISTORY_TURNS = 20;
const MAX_PROMPT_CHARS = 32_000;
const MAX_REFERENCE_CHARS = 48_000;
const MAX_TURN_CHARS = 12_000;
const HEARTBEAT_INTERVAL_MS = 15_000;

function jsonResponse(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      "X-Content-Type-Options": "nosniff",
    },
  });
}

async function readBoundedJsonBody(request) {
  const contentLength = Number.parseInt(request.headers.get("content-length") || "0", 10);
  if (Number.isFinite(contentLength) && contentLength > MAX_BODY_BYTES) {
    throw new AuthVerificationError(413, "PAYLOAD_TOO_LARGE", "Payload exceeds free-tier size limit.");
  }
  const text = await request.text();
  if (text.length > MAX_BODY_BYTES) {
    throw new AuthVerificationError(413, "PAYLOAD_TOO_LARGE", "Payload exceeds free-tier size limit.");
  }
  try {
    return JSON.parse(text);
  } catch {
    throw new AuthVerificationError(400, "INVALID_JSON", "Malformed JSON request body.");
  }
}

function validateChatPayload(body) {
  if (!body || typeof body !== "object") {
    throw new AuthVerificationError(400, "INVALID_PAYLOAD", "Invalid request payload.");
  }

  const reasoningLevel = String(body.reasoningLevel || "medium").toLowerCase();
  if (reasoningLevel !== "medium") {
    throw new AuthVerificationError(
      400,
      "UNSUPPORTED_REASONING_LEVEL",
      "This backend endpoint serves the QELION Medium reasoning cascade only."
    );
  }

  const userPrompt = typeof body.userPrompt === "string" ? body.userPrompt.trim() : "";
  if (!userPrompt || userPrompt.length > MAX_PROMPT_CHARS) {
    throw new AuthVerificationError(400, "INVALID_PROMPT", "Prompt is empty or exceeds max allowed length.");
  }

  const referenceContext =
    typeof body.referenceContext === "string"
      ? body.referenceContext.slice(0, MAX_REFERENCE_CHARS)
      : "";

  const rawHistory = Array.isArray(body.history) ? body.history : [];
  const sanitizedHistory = [];
  for (const item of rawHistory.slice(-MAX_HISTORY_TURNS)) {
    if (!item || typeof item !== "object") continue;
    const role = item.role === "assistant" || item.role === "model" ? "assistant" : "user";
    const content = typeof item.content === "string" ? item.content.trim() : "";
    if (!content) continue;
    sanitizedHistory.push({
      role,
      content: content.slice(0, MAX_TURN_CHARS),
    });
  }

  return {
    userPrompt,
    referenceContext,
    history: sanitizedHistory,
    includeDeveloperIntroQuestion: Boolean(body.includeDeveloperIntroQuestion),
  };
}

async function enforceRateLimit(env, uid) {
  if (!env.RATE_LIMITER || typeof env.RATE_LIMITER.limit !== "function") {
    return;
  }
  const outcome = await env.RATE_LIMITER.limit({ key: `uid:${uid}` });
  if (!outcome || outcome.success === false) {
    throw new AuthVerificationError(
      429,
      "RATE_LIMITED",
      "Prea multe cereri într-un interval scurt. Încearcă din nou în câteva momente."
    );
  }
}

async function authenticateRequest(request, env, deps) {
  const { uid } = await verifyFirebaseIdToken(request.headers.get("authorization"), env, deps);
  await verifyFirebaseAppCheckToken(request.headers.get("x-firebase-appcheck"), env, deps);
  await enforceRateLimit(env, uid);
  return { uid };
}

export function createWorkerHandler(deps = {}) {
  const fetchImpl = deps.fetchImpl || fetch;
  const nowFn = deps.nowFn || (() => Date.now());

  return {
    async fetch(request, env, ctx) {
      const url = new URL(request.url);

      if (url.pathname === "/v1/health" && request.method === "GET") {
        return jsonResponse({
          ok: true,
          service: "qelion-qwen-backend",
          tier: "medium",
          providers: MEDIUM_PROVIDER_CHAIN.map((p) => p.id),
        });
      }

      if (url.pathname === "/v1/chat/stream") {
        if (request.method !== "POST") {
          return jsonResponse({ error: "METHOD_NOT_ALLOWED" }, 405);
        }

        let validated;
        try {
          await authenticateRequest(request, env, { fetchImpl, nowMs: nowFn() });
          const body = await readBoundedJsonBody(request);
          validated = validateChatPayload(body);
        } catch (err) {
          if (err instanceof AuthVerificationError) {
            return jsonResponse({ error: err.code, message: err.message }, err.status);
          }
          return jsonResponse({ error: "INTERNAL_AUTH_ERROR", message: "Authentication failed." }, 500);
        }

        const { readable, writable } = new TransformStream();
        const writer = writable.getWriter();
        const encoder = new TextEncoder();
        let closed = false;

        const writeRaw = async (chunk) => {
          if (closed) return;
          try {
            await writer.write(encoder.encode(chunk));
          } catch {
            closed = true;
          }
        };

        const heartbeatTimer = setInterval(() => {
          writeRaw(": ping\n\n");
        }, HEARTBEAT_INTERVAL_MS);

        const streamTask = (async () => {
          try {
            await runMediumCascadeStream({
              env,
              userPrompt: validated.userPrompt,
              history: validated.history,
              referenceContext: validated.referenceContext,
              includeDeveloperIntroQuestion: validated.includeDeveloperIntroQuestion,
              fetchImpl,
              nowFn,
              onEvent: (eventName, payload) => {
                writeRaw(`event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`);
              },
            });
          } catch {
            await writeRaw(
              `event: error\ndata: ${JSON.stringify({
                code: "STREAM_FAILED",
                message: "A apărut o eroare la generarea răspunsului.",
                allQuotaExhausted: false,
                retryable: true,
              })}\n\n`
            );
          } finally {
            clearInterval(heartbeatTimer);
            if (!closed) {
              closed = true;
              try {
                await writer.close();
              } catch {
                // Ignore close error
              }
            }
          }
        })();

        if (ctx && typeof ctx.waitUntil === "function") {
          ctx.waitUntil(streamTask);
        }

        return new Response(readable, {
          status: 200,
          headers: {
            "Content-Type": "text/event-stream; charset=utf-8",
            "Cache-Control": "no-cache, no-transform",
            "X-Content-Type-Options": "nosniff",
          },
        });
      }

      if (url.pathname === "/v1/chat/summarize") {
        if (request.method !== "POST") {
          return jsonResponse({ error: "METHOD_NOT_ALLOWED" }, 405);
        }
        try {
          await authenticateRequest(request, env, { fetchImpl, nowMs: nowFn() });
          const body = await readBoundedJsonBody(request);
          const prompt = typeof body?.prompt === "string" ? body.prompt.trim() : "";
          if (!prompt || prompt.length > MAX_REFERENCE_CHARS) {
            return jsonResponse({ error: "INVALID_PROMPT", message: "Invalid summarization prompt." }, 400);
          }
          const result = await runMediumCascadeSummary({
            env,
            transcriptPrompt: prompt,
            fetchImpl,
            nowFn,
          });
          return jsonResponse(result, 200);
        } catch (err) {
          if (err instanceof AuthVerificationError) {
            return jsonResponse({ error: err.code, message: err.message }, err.status);
          }
          return jsonResponse({ error: err?.code || "SUMMARY_FAILED", message: "Summarization unavailable." }, 503);
        }
      }

      return jsonResponse({ error: "NOT_FOUND" }, 404);
    },
  };
}

export default createWorkerHandler();
