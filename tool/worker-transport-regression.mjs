import assert from "node:assert/strict";
import { createServer } from "node:http";
import { randomUUID } from "node:crypto";
import { FACADE_COMMIT, FACADE_SCHEMA_SHA256, FACADE_SOURCE, TOOLS, openWorkerConsumer } from "../src/consumer.js";
import { createMcpFacadeTransport } from "../src/mcp-transport.js";

// Endpoint and token validation happens before any request.
assert.throws(() => createMcpFacadeTransport({ endpoint: "http://example.com/mcp" }), /WORKER_TRANSPORT_ENDPOINT/);
assert.throws(() => createMcpFacadeTransport({ endpoint: "https://user:pass@example.com/mcp" }), /WORKER_TRANSPORT_ENDPOINT/);
assert.throws(() => createMcpFacadeTransport({ endpoint: "ftp://127.0.0.1/mcp" }), /WORKER_TRANSPORT_ENDPOINT/);
assert.throws(() => createMcpFacadeTransport({ endpoint: "http://127.0.0.1/mcp", bearerToken: "" }), /WORKER_TRANSPORT_TOKEN/);

const bindingId = randomUUID(), sessionRef = randomUUID(), generation = randomUUID(), turnRef = randomUUID();
const snapshot = {
  bindingId, streamGeneration: generation, sessionRef, provider: "codex", transport: "cli",
  state: { process: "alive", session: "bound", turn: "settled", turnRef, rebindRequired: false,
    lastObservedAt: 1, processObservedAt: 1, sessionObservedAt: 1, turnObservedAt: 1 },
  firstAvailableSequence: 1, latestSequence: 1,
};
const seen = [];
const server = createServer((req, res) => {
  let body = "";
  req.on("data", (chunk) => { body += chunk; });
  req.on("end", () => {
    const message = JSON.parse(body);
    seen.push({ method: message.method, name: message.params?.name,
      auth: req.headers.authorization, session: req.headers["mcp-session-id"],
      protocol: req.headers["mcp-protocol-version"] });
    if (message.method === "initialize") {
      res.writeHead(200, { "content-type": "application/json", "mcp-session-id": "session-1" });
      res.end(JSON.stringify({ jsonrpc: "2.0", id: message.id,
        result: { protocolVersion: "2025-03-26", capabilities: {}, serverInfo: { name: "console-shadow", version: "0" } } }));
      return;
    }
    if (message.method === "notifications/initialized") { res.writeHead(202); res.end(); return; }
    if (message.method === "tools/call" && message.params.name === TOOLS[0]) {
      // SSE framing, structuredContent result.
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.end(`event: message\ndata: ${JSON.stringify({ jsonrpc: "2.0", id: message.id,
        result: { structuredContent: { result: { ok: true, sessions: [snapshot] } }, content: [] } })}\n\n`);
      return;
    }
    if (message.method === "tools/call" && message.params.name === TOOLS[2]) {
      const events = message.params.arguments.cursor ? [] : [{
        evidenceRef: randomUUID(),
        observation: { version: 1, eventId: randomUUID(), sequence: 1, streamGeneration: generation,
          bindingId, observedAt: 1, provider: "codex", transport: "cli", sessionRef,
          confidence: "explicit", kind: "turn.settled", turnRef, proof: "structured_terminal" },
      }];
      // Plain JSON framing, text-content result.
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", id: message.id, result: {
        content: [{ type: "text", text: JSON.stringify({ result:
          { ok: true, continuity: "continuous", nextCursor: "cursor-1", session: snapshot, events } }) }],
      } }));
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: message.id, error: { code: -32601, message: "nope" } }));
  });
});
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const endpoint = `http://127.0.0.1:${server.address().port}/mcp`;
try {
  const transport = createMcpFacadeTransport({ endpoint, bearerToken: "test-token" });
  // Non-canonical tools are refused before any request.
  await assert.rejects(() => transport.call("write.worker.session.start", {}), /WORKER_TRANSPORT_TOOL/);
  assert.equal(seen.length, 0);

  const consumer = openWorkerConsumer({
    facade: transport, scope: "owner-A",
    contract: { commit: FACADE_COMMIT, schemaSha256: FACADE_SCHEMA_SHA256, source: FACADE_SOURCE, tools: [...TOOLS], production: false },
  });
  await consumer.refresh();
  const view = await consumer.poll(bindingId);
  assert.equal(view.disposition, "observed");
  assert.equal(view.turn, "settled");
  assert.deepEqual(view.evidence.map((item) => item.kind), ["turn.settled"]);

  assert.deepEqual(seen.map((entry) => entry.method),
    ["initialize", "notifications/initialized", "tools/call", "tools/call", "tools/call"]);
  assert.ok(seen.every((entry) => entry.auth === "Bearer test-token"));
  assert.equal(seen[2].session, "session-1");
  assert.equal(seen[2].protocol, "2025-03-26");

  // RPC errors surface as typed transport errors without the token.
  await assert.rejects(() => transport.call(TOOLS[1], { bindingId }),
    (error) => error.message === "WORKER_TRANSPORT_RPC" && !error.message.includes("test-token"));
} finally {
  server.close();
}

// Unreachable endpoint fails closed through the consumer.
const dead = createMcpFacadeTransport({ endpoint: "http://127.0.0.1:1/mcp", timeoutMs: 1_000 });
const consumer = openWorkerConsumer({
  facade: dead, scope: "owner-A",
  contract: { commit: FACADE_COMMIT, schemaSha256: FACADE_SCHEMA_SHA256, source: FACADE_SOURCE, tools: [...TOOLS], production: false },
});
const listed = await consumer.refresh();
assert.equal(listed.disposition, "fail_closed");

console.log("WORKER_TRANSPORT_PASS");
