import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { linkSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FACADE_COMMIT, FACADE_SCHEMA_SHA256, FACADE_SOURCE, TOOLS, openWorkerConsumer } from "../src/consumer.js";

const contract = {
  commit: FACADE_COMMIT,
  schemaSha256: FACADE_SCHEMA_SHA256,
  source: FACADE_SOURCE,
  tools: [...TOOLS],
  production: false,
};
const canary = "CANARY-SECRET-VALUE";
const id = () => randomUUID();
const bindingId = id();
const generation = id();
const sessionRef = id();
const turnRef = id();

function snapshot(overrides = {}) {
  return {
    bindingId, streamGeneration: generation, sessionRef, provider: "codex", transport: "cli",
    state: {
      process: "alive", session: "bound", turn: "running", turnRef, rebindRequired: false,
      lastObservedAt: 1, processObservedAt: 1, sessionObservedAt: 1, turnObservedAt: 1,
    },
    firstAvailableSequence: 1, latestSequence: 1,
    ...overrides,
  };
}
function event(sequence, kind = "turn.progress") {
  return { evidenceRef: id(), observation: { bindingId, kind, sequence, version: 1 } };
}

assert.throws(() => openWorkerConsumer({ facade: { call() {} }, scope: "owner-A", contract: { ...contract, commit: "0".repeat(40) } }), /WORKER_CONSUMER_CONTRACT/);
assert.throws(() => openWorkerConsumer({ facade: { call() {} }, scope: "owner-A", contract: { ...contract, production: true } }), /WORKER_CONSUMER_PRODUCTION/);
assert.throws(() => openWorkerConsumer({ facade: { call() {} }, scope: "owner-A", contract, pageLimit: 65 }), /WORKER_CONSUMER_BUDGET/);
assert.throws(() => openWorkerConsumer({ facade: { call() {} }, scope: "owner-A", contract, maxPolls: 0 }), /WORKER_CONSUMER_BUDGET/);

const calls = [];
let phase = "list";
const facade = { call(tool, args) {
  calls.push(tool);
  assert.equal(TOOLS.includes(tool), true);
  if (tool.endsWith("list")) {
    if (phase === "unavailable") return { ok: false, status: "WORKER_OBSERVATION_UNAVAILABLE" };
    if (phase === "secret") return { ok: true, sessions: [{ ...snapshot(), text: canary }] };
    if (phase === "rebind") return { ok: true, sessions: [snapshot({ state: { ...snapshot().state, rebindRequired: true } })] };
    if (phase === "missing") return { ok: true, sessions: [] };
    return { ok: true, sessions: [snapshot()] };
  }
  if (tool.endsWith("event.read")) {
    if (phase === "gap") return { ok: true, continuity: "gap", nextCursor: "gap-cursor", session: snapshot(), events: [] };
    if (phase === "secret-event") return { ok: true, continuity: "continuous", nextCursor: "cursor-secret", session: snapshot(), events: [{ ...event(1), text: canary }] };
    if (phase === "budget") return { ok: true, continuity: "continuous", nextCursor: `cursor-${args.cursor ?? "start"}`, session: snapshot({ state: { ...snapshot().state, turn: "running" } }), events: [event(args.cursor ? 2 : 1)] };
    return { ok: true, continuity: "continuous", nextCursor: "cursor-1", session: snapshot({ state: { ...snapshot().state, turn: "settled" } }), events: [event(1, "turn.settled")] };
  }
  if (tool.endsWith("evidence.get")) {
    if (phase === "expired") return { ok: false, status: "WORKER_EVIDENCE_EXPIRED" };
    return { ok: false, status: "WORKER_OBSERVATION_UNAVAILABLE" };
  }
  throw new Error("unexpected tool");
}};

const directory = join(tmpdir(), `worker-consumer-${id()}`);
mkdirSync(directory, { mode: 0o700 });
const consumer = openWorkerConsumer({ facade, scope: "owner-A", directory, contract, maxPolls: 1, pageLimit: 1 });
const listed = await consumer.refresh();
assert.equal(listed.disposition, "observed");
assert.equal(listed.sessions.length, 1);
assert.equal(listed.sessions[0].turn, "running");
assert.equal(Object.hasOwn(listed.sessions[0], "verified_complete"), false);
phase = "budget";
const bounded = await consumer.poll(bindingId);
assert.equal(bounded.disposition, "bounded");
assert.equal(bounded.cursor.startsWith("cursor-"), true);
assert.equal(bounded.evidence.length, 1);
const recovered = openWorkerConsumer({ facade, scope: "owner-A", directory, contract, maxPolls: 1, pageLimit: 1 });
phase = "settled";
const continued = await recovered.poll(bindingId);
assert.equal(calls.at(-1), "read_.worker.event.read");
assert.equal(continued.turn, "settled");
assert.equal(JSON.stringify(continued).includes("verified_complete"), false);
const saved = readFileSync(join(directory, "consumer.json"), "utf8");
assert.equal(saved.includes(canary), false);
assert.equal(saved.includes(continued.cursor), true);

phase = "gap";
const gapped = await recovered.poll(bindingId);
assert.equal(gapped.disposition, "fail_closed");
assert.equal(gapped.reason, "gap");
assert.equal(gapped.cursor, null);
assert.equal(readFileSync(join(directory, "consumer.json"), "utf8").includes("gap-cursor"), false);

phase = "unavailable";
const denied = await openWorkerConsumer({ facade, scope: "owner-A", contract }).refresh();
assert.equal(denied.disposition, "fail_closed");
assert.equal(denied.sessions.length, 0);
mkdirSync(join(directory, "secret"), { mode: 0o700 });
phase = "secret";
const rejected = await openWorkerConsumer({ facade, scope: "owner-B", directory: join(directory, "secret"), contract }).refresh();
assert.equal(rejected.disposition, "fail_closed");
assert.equal(readFileSync(join(directory, "secret", "consumer.json"), "utf8").includes(canary), false);

mkdirSync(join(directory, "event"), { mode: 0o700 });
const clean = openWorkerConsumer({ facade, scope: "owner-C", directory: join(directory, "event"), contract, maxPolls: 1, pageLimit: 1 });
phase = "list";
await clean.refresh();
phase = "secret-event";
const hidden = await clean.poll(bindingId);
assert.equal(hidden.disposition, "fail_closed");
assert.equal(readFileSync(join(directory, "event", "consumer.json"), "utf8").includes(canary), false);

phase = "rebind";
const rebound = await openWorkerConsumer({ facade, scope: "owner-D", contract }).refresh();
assert.equal(rebound.sessions[0].disposition, "fail_closed");
assert.equal(rebound.sessions[0].reason, "rebind");
assert.equal(rebound.sessions[0].cursor, null);

phase = "list";
const present = openWorkerConsumer({ facade, scope: "owner-E", contract });
await present.refresh();
phase = "missing";
const gone = await present.refresh();
assert.equal(gone.sessions[0].reason, "missing");
assert.equal(gone.sessions[0].cursor, null);

phase = "list";
const reader = openWorkerConsumer({ facade, scope: "owner-F", contract });
await reader.refresh();
phase = "expired";
assert.equal((await reader.evidence(bindingId, id())).disposition, "expired");
phase = "unavailable";
assert.equal((await reader.evidence(bindingId, id())).disposition, "fail_closed");

const linked = join(directory, "consumer-link.json");
linkSync(join(directory, "consumer.json"), linked);
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory, contract }), /WORKER_CONSUMER_LINK/);
rmSync(linked);
const openMode = join(tmpdir(), `worker-consumer-open-${id()}`);
const previous = process.umask(0);
mkdirSync(openMode, { mode: 0o707 });
process.umask(previous);
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory: openMode, contract }), /WORKER_CONSUMER_MODE/);
const real = join(tmpdir(), `worker-consumer-real-${id()}`);
mkdirSync(real, { mode: 0o700 });
const alias = join(tmpdir(), `worker-consumer-alias-${id()}`);
symlinkSync(real, alias);
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory: alias, contract }), /WORKER_CONSUMER_LINK/);

const source = readFileSync(new URL("../src/consumer.js", import.meta.url), "utf8");
for (const marker of ["adaptNativeRecord", "exec --json", "verified_complete:", "child_process"]) {
  assert.equal(source.includes(marker), false, marker);
}
assert.equal(source.includes("\"verified_complete\""), true);
assert.equal(calls.every((tool) => TOOLS.includes(tool)), true);
const tamperedDir = join(tmpdir(), `worker-consumer-tamper-${id()}`);
mkdirSync(tamperedDir, { mode: 0o700 });
const tampered = JSON.parse(readFileSync(join(directory, "consumer.json"), "utf8"));
tampered.sessions[bindingId].text = canary;
writeFileSync(join(tamperedDir, "consumer.json"), JSON.stringify(tampered), { mode: 0o600 });
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory: tamperedDir, contract }), /WORKER_CONSUMER_RECOVERY/);
tampered.sessions[bindingId].text = undefined;
const drifted = JSON.parse(readFileSync(join(directory, "consumer.json"), "utf8"));
drifted.schemaSha256 = "0".repeat(64);
writeFileSync(join(tamperedDir, "consumer.json"), JSON.stringify(drifted), { mode: 0o600 });
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory: tamperedDir, contract }), /WORKER_CONSUMER_RECOVERY/);
console.log("WORKER_MCP_M4_PASS");
