import { TOOLS } from "./consumer.js";

/** MCP client transport for the Worker consumer (step D).
 *
 * Speaks Streamable HTTP JSON-RPC to a Console shadow endpoint and exposes
 * exactly the facade.call surface the consumer already consumes. Only the
 * four canonical read tools can be called; anything else is refused before
 * a request is made. Plain HTTP is loopback-only, URL credentials are
 * refused, and the bearer token is caller-injected, never read from the
 * environment here and never included in errors. Transport failures throw
 * typed errors, which the consumer already converts to fail-closed. This
 * transport grants no dispatch or task completion authority. */
const LOOPBACK = new Set(["127.0.0.1", "localhost", "::1", "[::1]"]);
const PROTOCOL_VERSION = "2025-03-26";

export function createMcpFacadeTransport({ endpoint, bearerToken, fetchImpl = fetch, timeoutMs = 10_000 } = {}) {
  let url;
  try { url = new URL(endpoint); } catch { throw new Error("WORKER_TRANSPORT_ENDPOINT"); }
  if (url.username || url.password || url.hash) throw new Error("WORKER_TRANSPORT_ENDPOINT");
  if (url.protocol === "http:" && !LOOPBACK.has(url.hostname)) throw new Error("WORKER_TRANSPORT_ENDPOINT");
  if (url.protocol !== "http:" && url.protocol !== "https:") throw new Error("WORKER_TRANSPORT_ENDPOINT");
  if (bearerToken !== undefined && (typeof bearerToken !== "string" || bearerToken.length === 0)) {
    throw new Error("WORKER_TRANSPORT_TOKEN");
  }
  if (!Number.isInteger(timeoutMs) || timeoutMs < 1_000 || timeoutMs > 60_000) {
    throw new Error("WORKER_TRANSPORT_TIMEOUT");
  }

  let nextId = 0;
  let sessionId;
  let protocolVersion = PROTOCOL_VERSION;
  let initialized;

  async function post(payload, { expectResponse = true } = {}) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const response = await fetchImpl(url, {
        method: "POST",
        signal: controller.signal,
        headers: {
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          ...(bearerToken ? { authorization: `Bearer ${bearerToken}` } : {}),
          ...(sessionId ? { "mcp-session-id": sessionId } : {}),
          ...(initialized ? { "mcp-protocol-version": protocolVersion } : {}),
        },
        body: JSON.stringify(payload),
      });
      const issued = response.headers.get("mcp-session-id");
      if (issued) sessionId = issued;
      if (!expectResponse) {
        if (response.status >= 400) throw new Error("WORKER_TRANSPORT_HTTP");
        return undefined;
      }
      if (response.status >= 400) throw new Error("WORKER_TRANSPORT_HTTP");
      const text = await response.text();
      const message = parseJsonRpc(text, payload.id);
      if (!message || message.id !== payload.id) throw new Error("WORKER_TRANSPORT_PROTOCOL");
      if (message.error) throw new Error("WORKER_TRANSPORT_RPC");
      return message.result;
    } catch (error) {
      if (error instanceof Error && error.message.startsWith("WORKER_TRANSPORT_")) throw error;
      throw new Error("WORKER_TRANSPORT_UNAVAILABLE");
    } finally {
      clearTimeout(timer);
    }
  }

  async function initialize() {
    const result = await post({
      jsonrpc: "2.0",
      id: ++nextId,
      method: "initialize",
      params: {
        protocolVersion: PROTOCOL_VERSION,
        capabilities: {},
        clientInfo: { name: "worker-mcp-shadow", version: "0.0.0" },
      },
    });
    if (!result || typeof result.protocolVersion !== "string") {
      throw new Error("WORKER_TRANSPORT_PROTOCOL");
    }
    protocolVersion = result.protocolVersion;
    initialized = true;
    await post({ jsonrpc: "2.0", method: "notifications/initialized" }, { expectResponse: false });
  }

  return {
    async call(tool, args = {}) {
      if (!TOOLS.includes(tool)) throw new Error("WORKER_TRANSPORT_TOOL");
      if (!args || typeof args !== "object" || Array.isArray(args)) throw new Error("WORKER_TRANSPORT_ARGS");
      if (!initialized) {
        initialized = initialize();
        try { await initialized; } catch (error) { initialized = undefined; throw error; }
        initialized = true;
      }
      const result = await post({
        jsonrpc: "2.0",
        id: ++nextId,
        method: "tools/call",
        params: { name: tool, arguments: args },
      });
      if (!result || result.isError) throw new Error("WORKER_TRANSPORT_TOOL_ERROR");
      const body = result.structuredContent?.result
        ?? parseTextResult(result.content)
        ?? result.result;
      if (!body || typeof body !== "object") throw new Error("WORKER_TRANSPORT_PROTOCOL");
      return body;
    },
  };
}

function parseTextResult(content) {
  if (!Array.isArray(content)) return undefined;
  for (const item of content) {
    if (item?.type !== "text" || typeof item.text !== "string") continue;
    try {
      const parsed = JSON.parse(item.text);
      if (parsed && typeof parsed === "object" && "result" in parsed) return parsed.result;
    } catch { /* not a JSON text result */ }
  }
  return undefined;
}

function parseJsonRpc(text, id) {
  const trimmed = text.trim();
  if (!trimmed) return undefined;
  try { return JSON.parse(trimmed); } catch { /* fall through to SSE */ }
  let found;
  for (const line of trimmed.split(/\r?\n/)) {
    if (!line.startsWith("data:")) continue;
    try {
      const message = JSON.parse(line.slice(5).trim());
      if (message.id === id) found = message;
    } catch { /* ignore non-JSON SSE lines */ }
  }
  return found;
}
