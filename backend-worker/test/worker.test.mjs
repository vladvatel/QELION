import test from "node:test";
import assert from "node:assert/strict";
import crypto from "node:crypto";
import { createWorkerHandler } from "../src/index.mjs";
import { clearJwksCacheForTests } from "../src/auth.mjs";
import { resetProviderStateForTests } from "../src/providers.mjs";

const PROJECT_ID = "gen-lang-client-0635302750";
const PROJECT_NUMBER = "567441705729";
const ID_JWKS_URL =
  "https://www.googleapis.com/service_accounts/v1/jwk/securetoken@system.gserviceaccount.com";
const APP_CHECK_JWKS_URL = "https://firebaseappcheck.googleapis.com/v1/jwks";

function generateRsaKeyPairWithJwk(kid) {
  const { privateKey, publicKey } = crypto.generateKeyPairSync("rsa", {
    modulusLength: 2048,
  });
  const jwk = publicKey.export({ format: "jwk" });
  jwk.kid = kid;
  jwk.use = "sig";
  jwk.alg = "RS256";
  return { privateKey, jwk };
}

function base64UrlEncode(input) {
  const buf = Buffer.isBuffer(input) ? input : Buffer.from(JSON.stringify(input));
  return buf.toString("base64").replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function signRs256Jwt(privateKey, kid, payload) {
  const header = { alg: "RS256", typ: "JWT", kid };
  const signingInput = `${base64UrlEncode(header)}.${base64UrlEncode(payload)}`;
  const signer = crypto.createSign("RSA-SHA256");
  signer.update(signingInput);
  signer.end();
  const signature = signer.sign(privateKey);
  return `${signingInput}.${base64UrlEncode(signature)}`;
}

function createSseStream(chunks) {
  const encoder = new TextEncoder();
  return new ReadableStream({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(encoder.encode(chunk));
      }
      controller.close();
    },
  });
}

function parseSseText(raw) {
  const events = [];
  for (const block of raw.split("\n\n")) {
    const trimmed = block.trim();
    if (!trimmed || trimmed.startsWith(":")) continue;
    let eventName = "message";
    let data = "";
    for (const line of trimmed.split("\n")) {
      if (line.startsWith("event:")) {
        eventName = line.slice(6).trim();
      } else if (line.startsWith("data:")) {
        data += line.slice(5).trim();
      }
    }
    events.push({ eventName, data: data ? JSON.parse(data) : null });
  }
  return events;
}

function buildTestEnv(overrides = {}) {
  return {
    FIREBASE_PROJECT_ID: PROJECT_ID,
    FIREBASE_PROJECT_NUMBER: PROJECT_NUMBER,
    APP_CHECK_ENFORCE: "true",
    GROQ_API_KEY: "test-groq-secret",
    OPENROUTER_API_KEY: "test-openrouter-secret",
    GROQ_MODEL: "qwen/qwen3.8-27b",
    OPENROUTER_MODEL: "qwen/qwen3.8-27b:free",
    WORKERS_AI_MODEL: "@cf/qwen/qwen2.5-coder-32b-instruct",
    UPSTREAM_FIRST_CHUNK_TIMEOUT_MS: "2000",
    PROVIDER_COOLDOWN_MS: "60000",
    WORKERS_AI_ISOLATE_DAILY_CAP: "50",
    RATE_LIMITER: {
      async limit() {
        return { success: true };
      },
    },
    AI: {
      async run() {
        return createSseStream([
          'data: {"response":"Salut din Workers AI"}\n\n',
          "data: [DONE]\n\n",
        ]);
      },
    },
    ...overrides,
  };
}

function makeSignedTokens(authKeys, appCheckKeys, nowSec = Math.floor(Date.now() / 1000)) {
  const idToken = signRs256Jwt(authKeys.privateKey, authKeys.jwk.kid, {
    iss: `https://securetoken.google.com/${PROJECT_ID}`,
    aud: PROJECT_ID,
    sub: "uid-google-user-123",
    iat: nowSec - 10,
    auth_time: nowSec - 10,
    exp: nowSec + 3600,
  });
  const appCheckToken = signRs256Jwt(appCheckKeys.privateKey, appCheckKeys.jwk.kid, {
    iss: `https://firebaseappcheck.googleapis.com/${PROJECT_NUMBER}`,
    aud: [`projects/${PROJECT_NUMBER}`, `projects/${PROJECT_ID}`],
    sub: "1:567441705729:android:7f801a6c6564add647e900",
    iat: nowSec - 10,
    exp: nowSec + 3600,
  });
  return { idToken, appCheckToken };
}

test("GET /v1/health returns Medium provider chain without calling AI upstreams", async () => {
  const worker = createWorkerHandler();
  const res = await worker.fetch(new Request("https://qelion.example.workers.dev/v1/health"), buildTestEnv());
  assert.equal(res.status, 200);
  const json = await res.json();
  assert.equal(json.ok, true);
  assert.deepEqual(json.providers, ["groq", "openrouter", "workers_ai"]);
});

test("Auth middleware rejects missing ID token (401), missing App Check (403), expired token (401), and rate limit (429)", async () => {
  clearJwksCacheForTests();
  resetProviderStateForTests();
  const authKeys = generateRsaKeyPairWithJwk("auth-key-1");
  const appCheckKeys = generateRsaKeyPairWithJwk("appcheck-key-1");
  const nowSec = Math.floor(Date.now() / 1000);
  const { idToken, appCheckToken } = makeSignedTokens(authKeys, appCheckKeys, nowSec);

  const worker = createWorkerHandler({
    nowFn: () => nowSec * 1000,
    fetchImpl: async (url) => {
      if (url === ID_JWKS_URL) {
        return new Response(JSON.stringify({ keys: [authKeys.jwk] }), { status: 200 });
      }
      if (url === APP_CHECK_JWKS_URL) {
        return new Response(JSON.stringify({ keys: [appCheckKeys.jwk] }), { status: 200 });
      }
      throw new Error(`Unexpected fetch: ${url}`);
    },
  });

  const body = JSON.stringify({ reasoningLevel: "medium", userPrompt: "Salut" });

  const noAuth = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/stream", { method: "POST", body }),
    buildTestEnv()
  );
  assert.equal(noAuth.status, 401);

  const noAppCheck = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/stream", {
      method: "POST",
      headers: { Authorization: `Bearer ${idToken}` },
      body,
    }),
    buildTestEnv()
  );
  assert.equal(noAppCheck.status, 403);

  const expiredIdToken = signRs256Jwt(authKeys.privateKey, authKeys.jwk.kid, {
    iss: `https://securetoken.google.com/${PROJECT_ID}`,
    aud: PROJECT_ID,
    sub: "uid-google-user-123",
    iat: nowSec - 7200,
    exp: nowSec - 60,
  });
  const expiredRes = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/stream", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${expiredIdToken}`,
        "X-Firebase-AppCheck": appCheckToken,
      },
      body,
    }),
    buildTestEnv()
  );
  assert.equal(expiredRes.status, 401);

  const rateLimitedRes = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/stream", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${idToken}`,
        "X-Firebase-AppCheck": appCheckToken,
      },
      body,
    }),
    buildTestEnv({
      RATE_LIMITER: {
        async limit() {
          return { success: false };
        },
      },
    })
  );
  assert.equal(rateLimitedRes.status, 429);
});

test("Medium SSE stream succeeds on Groq primary and forwards medium reasoning parameters", async () => {
  clearJwksCacheForTests();
  resetProviderStateForTests();
  const authKeys = generateRsaKeyPairWithJwk("auth-key-2");
  const appCheckKeys = generateRsaKeyPairWithJwk("appcheck-key-2");
  const nowSec = Math.floor(Date.now() / 1000);
  const { idToken, appCheckToken } = makeSignedTokens(authKeys, appCheckKeys, nowSec);

  let capturedGroqBody = null;
  const worker = createWorkerHandler({
    nowFn: () => nowSec * 1000,
    fetchImpl: async (url, init) => {
      if (url === ID_JWKS_URL) return new Response(JSON.stringify({ keys: [authKeys.jwk] }), { status: 200 });
      if (url === APP_CHECK_JWKS_URL) return new Response(JSON.stringify({ keys: [appCheckKeys.jwk] }), { status: 200 });
      if (url === "https://api.groq.com/openai/v1/chat/completions") {
        capturedGroqBody = JSON.parse(init.body);
        return new Response(
          createSseStream([
            'data: {"choices":[{"delta":{"content":"Bună "}}]}\n\n',
            'data: {"choices":[{"delta":{"content":"din Groq!"}}]}\n\n',
            "data: [DONE]\n\n",
          ]),
          { status: 200, headers: { "Content-Type": "text/event-stream" } }
        );
      }
      throw new Error(`Unexpected upstream call: ${url}`);
    },
  });

  const res = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/stream", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${idToken}`,
        "X-Firebase-AppCheck": appCheckToken,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        reasoningLevel: "medium",
        userPrompt: "Salut!",
        history: [{ role: "user", content: "Istoric" }],
      }),
    }),
    buildTestEnv()
  );

  assert.equal(res.status, 200);
  const events = parseSseText(await res.text());
  assert.equal(events[0].eventName, "meta");
  assert.equal(events[0].data.provider, "groq");
  assert.equal(events[1].data.text, "Bună ");
  assert.equal(events[2].data.text, "din Groq!");
  assert.equal(events[3].eventName, "done");
  assert.equal(capturedGroqBody.model, "qwen/qwen3.8-27b");
  assert.equal(capturedGroqBody.reasoning_effort, "medium");
  assert.equal(capturedGroqBody.reasoning_format, "hidden");
});

test("Medium cascade falls back Groq (429) -> OpenRouter (503) -> Workers AI before first text chunk", async () => {
  clearJwksCacheForTests();
  resetProviderStateForTests();
  const authKeys = generateRsaKeyPairWithJwk("auth-key-3");
  const appCheckKeys = generateRsaKeyPairWithJwk("appcheck-key-3");
  const nowSec = Math.floor(Date.now() / 1000);
  const { idToken, appCheckToken } = makeSignedTokens(authKeys, appCheckKeys, nowSec);

  const callOrder = [];
  const worker = createWorkerHandler({
    nowFn: () => nowSec * 1000,
    fetchImpl: async (url) => {
      if (url === ID_JWKS_URL) return new Response(JSON.stringify({ keys: [authKeys.jwk] }), { status: 200 });
      if (url === APP_CHECK_JWKS_URL) return new Response(JSON.stringify({ keys: [appCheckKeys.jwk] }), { status: 200 });
      if (url === "https://api.groq.com/openai/v1/chat/completions") {
        callOrder.push("groq");
        return new Response(JSON.stringify({ error: { message: "Rate limit exceeded" } }), { status: 429 });
      }
      if (url === "https://openrouter.ai/api/v1/chat/completions") {
        callOrder.push("openrouter");
        return new Response("Upstream overloaded", { status: 503 });
      }
      throw new Error(`Unexpected URL: ${url}`);
    },
  });

  const env = buildTestEnv({
    AI: {
      async run(model) {
        callOrder.push(`workers_ai:${model}`);
        return createSseStream([
          'data: {"response":"Răspuns final "}\n\n',
          'data: {"response":"din Cloudflare"}\n\n',
          "data: [DONE]\n\n",
        ]);
      },
    },
  });

  const res = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/stream", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${idToken}`,
        "X-Firebase-AppCheck": appCheckToken,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ reasoningLevel: "medium", userPrompt: "Explică" }),
    }),
    env
  );

  const rawText = await res.text();
  assert.equal(res.status, 200);
  assert.deepEqual(callOrder, [
    "groq",
    "openrouter",
    "workers_ai:@cf/qwen/qwen2.5-coder-32b-instruct",
  ]);
  const events = parseSseText(rawText);
  assert.equal(events[0].eventName, "meta");
  assert.equal(events[0].data.provider, "workers_ai");
  assert.equal(events[1].data.text, "Răspuns final ");
  assert.equal(events[2].data.text, "din Cloudflare");
  assert.equal(events[3].eventName, "done");
});

test("Medium cascade falls back Groq (503) -> OpenRouter (200) and sends reasoning.effort=medium", async () => {
  clearJwksCacheForTests();
  resetProviderStateForTests();
  const authKeys = generateRsaKeyPairWithJwk("auth-key-5");
  const appCheckKeys = generateRsaKeyPairWithJwk("appcheck-key-5");
  const nowSec = Math.floor(Date.now() / 1000);
  const { idToken, appCheckToken } = makeSignedTokens(authKeys, appCheckKeys, nowSec);

  let capturedOpenRouterBody = null;
  const worker = createWorkerHandler({
    nowFn: () => nowSec * 1000,
    fetchImpl: async (url, init) => {
      if (url === ID_JWKS_URL) return new Response(JSON.stringify({ keys: [authKeys.jwk] }), { status: 200 });
      if (url === APP_CHECK_JWKS_URL) return new Response(JSON.stringify({ keys: [appCheckKeys.jwk] }), { status: 200 });
      if (url === "https://api.groq.com/openai/v1/chat/completions") {
        return new Response("Service unavailable", { status: 503 });
      }
      if (url === "https://openrouter.ai/api/v1/chat/completions") {
        capturedOpenRouterBody = JSON.parse(init.body);
        return new Response(
          createSseStream([
            'data: {"choices":[{"delta":{"content":"Salut din OpenRouter"}}]}\n\n',
            "data: [DONE]\n\n",
          ]),
          { status: 200, headers: { "Content-Type": "text/event-stream" } }
        );
      }
      throw new Error(`Unexpected URL: ${url}`);
    },
  });

  const res = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/stream", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${idToken}`,
        "X-Firebase-AppCheck": appCheckToken,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ reasoningLevel: "medium", userPrompt: "Test OpenRouter" }),
    }),
    buildTestEnv()
  );

  const events = parseSseText(await res.text());
  assert.equal(events[0].data.provider, "openrouter");
  assert.equal(events[1].data.text, "Salut din OpenRouter");
  assert.equal(events[2].eventName, "done");
  assert.equal(capturedOpenRouterBody.model, "qwen/qwen3.8-27b:free");
  assert.equal(capturedOpenRouterBody.reasoning.effort, "medium");
  assert.equal(capturedOpenRouterBody.reasoning.exclude, true);
});

test("Medium cascade never switches providers mid-stream after first text delta", async () => {
  clearJwksCacheForTests();
  resetProviderStateForTests();
  const authKeys = generateRsaKeyPairWithJwk("auth-key-6");
  const appCheckKeys = generateRsaKeyPairWithJwk("appcheck-key-6");
  const nowSec = Math.floor(Date.now() / 1000);
  const { idToken, appCheckToken } = makeSignedTokens(authKeys, appCheckKeys, nowSec);

  let openRouterCalled = false;
  const worker = createWorkerHandler({
    nowFn: () => nowSec * 1000,
    fetchImpl: async (url) => {
      if (url === ID_JWKS_URL) return new Response(JSON.stringify({ keys: [authKeys.jwk] }), { status: 200 });
      if (url === APP_CHECK_JWKS_URL) return new Response(JSON.stringify({ keys: [appCheckKeys.jwk] }), { status: 200 });
      if (url === "https://api.groq.com/openai/v1/chat/completions") {
        const encoder = new TextEncoder();
        let step = 0;
        const failingMidStream = new ReadableStream({
          pull(controller) {
            if (step === 0) {
              step += 1;
              controller.enqueue(encoder.encode('data: {"choices":[{"delta":{"content":"Partial "}}]}\n\n'));
            } else {
              controller.error(new Error("Connection reset mid-stream"));
            }
          },
        });
        return new Response(failingMidStream, { status: 200 });
      }
      if (url === "https://openrouter.ai/api/v1/chat/completions") {
        openRouterCalled = true;
      }
      throw new Error(`Unexpected URL: ${url}`);
    },
  });

  const res = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/stream", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${idToken}`,
        "X-Firebase-AppCheck": appCheckToken,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ reasoningLevel: "medium", userPrompt: "Test mid-stream" }),
    }),
    buildTestEnv()
  );

  const events = parseSseText(await res.text());
  assert.equal(openRouterCalled, false);
  assert.equal(events[0].eventName, "meta");
  assert.equal(events[1].data.text, "Partial ");
  assert.equal(events[2].eventName, "error");
  assert.equal(events[2].data.code, "STREAM_INTERRUPTED");
});

test("Medium cascade stops cleanly with MEDIUM_TIER_QUOTA_EXHAUSTED when all 3 providers hit quota", async () => {
  clearJwksCacheForTests();
  resetProviderStateForTests();
  const authKeys = generateRsaKeyPairWithJwk("auth-key-4");
  const appCheckKeys = generateRsaKeyPairWithJwk("appcheck-key-4");
  const nowSec = Math.floor(Date.now() / 1000);
  const { idToken, appCheckToken } = makeSignedTokens(authKeys, appCheckKeys, nowSec);

  const worker = createWorkerHandler({
    nowFn: () => nowSec * 1000,
    fetchImpl: async (url) => {
      if (url === ID_JWKS_URL) return new Response(JSON.stringify({ keys: [authKeys.jwk] }), { status: 200 });
      if (url === APP_CHECK_JWKS_URL) return new Response(JSON.stringify({ keys: [appCheckKeys.jwk] }), { status: 200 });
      return new Response("Too many requests", { status: 429 });
    },
  });

  const env = buildTestEnv({
    AI: {
      async run() {
        const err = new Error("Free daily neurons quota exceeded");
        err.status = 429;
        throw err;
      },
    },
  });

  const res = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/stream", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${idToken}`,
        "X-Firebase-AppCheck": appCheckToken,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ reasoningLevel: "medium", userPrompt: "Test cotă" }),
    }),
    env
  );

  const rawText = await res.text();
  const events = parseSseText(rawText);
  assert.equal(events.length, 1);
  assert.equal(events[0].eventName, "error");
  assert.equal(events[0].data.code, "MEDIUM_TIER_QUOTA_EXHAUSTED");
  assert.equal(events[0].data.allQuotaExhausted, true);
  assert.equal(
    events[0].data.message,
    "Modelul sau modelele curente au atins limita de utilizare. Selectează un alt grad de raționament pentru a continua."
  );
  // Ensure secrets never leak in response
  assert.equal(rawText.includes("test-groq-secret"), false);
  assert.equal(rawText.includes("test-openrouter-secret"), false);
});

test("POST /v1/chat/summarize requires auth and returns clean summary JSON from cascade", async () => {
  clearJwksCacheForTests();
  resetProviderStateForTests();
  const authKeys = generateRsaKeyPairWithJwk("auth-key-7");
  const appCheckKeys = generateRsaKeyPairWithJwk("appcheck-key-7");
  const nowSec = Math.floor(Date.now() / 1000);
  const { idToken, appCheckToken } = makeSignedTokens(authKeys, appCheckKeys, nowSec);

  const worker = createWorkerHandler({
    nowFn: () => nowSec * 1000,
    fetchImpl: async (url) => {
      if (url === ID_JWKS_URL) return new Response(JSON.stringify({ keys: [authKeys.jwk] }), { status: 200 });
      if (url === APP_CHECK_JWKS_URL) return new Response(JSON.stringify({ keys: [appCheckKeys.jwk] }), { status: 200 });
      if (url === "https://api.groq.com/openai/v1/chat/completions") {
        return new Response(
          createSseStream([
            'data: {"choices":[{"delta":{"content":"Rezumat scurt QELION."}}]}\n\n',
            "data: [DONE]\n\n",
          ]),
          { status: 200, headers: { "Content-Type": "text/event-stream" } }
        );
      }
      throw new Error(`Unexpected URL: ${url}`);
    },
  });

  const res = await worker.fetch(
    new Request("https://qelion.example.workers.dev/v1/chat/summarize", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${idToken}`,
        "X-Firebase-AppCheck": appCheckToken,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ prompt: "Rezumă această conversație." }),
    }),
    buildTestEnv()
  );

  assert.equal(res.status, 200);
  const json = await res.json();
  assert.equal(json.summary, "Rezumat scurt QELION.");
  assert.equal(json.modelUsed, "Qwen3.8 27B (Groq)");
});

