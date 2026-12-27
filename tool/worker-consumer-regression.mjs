import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { linkSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FACADE_COMMIT, FACADE_SCHEMA_SHA256, FACADE_SOURCE, SHADOW_HANDOFF_SCHEMA, TOOLS, openWorkerConsumer } from "../src/consumer.js";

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
const sessionRef = id();
const turnRef = id();
let generation = id();

function snapshot(overrides = {}) {
  return {
    bindingId, streamGeneration: generation, sessionRef, provider: "codex", transport: "cli",
    state: {
      process: "alive", session: "bound", turn: "running", turnRef, rebindRequired: false,
      lastObservedAt: 1, processObservedAt: 1, sessionObservedAt: 1, turnObservedAt: 1,
    },
    firstAvailableSequence: 1, latestSequence: 8,
    ...overrides,
  };
}
function event(sequence, kind = "turn.progress", overrides = {}) {
  const observation = {
    version: 1, eventId: id(), sequence, streamGeneration: generation, bindingId, observedAt: 1,
    provider: "codex", transport: "cli", sessionRef, confidence: "explicit", kind, ...overrides,
  };
  if (kind === "process.observed" || kind === "session.observed") observation.state ??= kind === "process.observed" ? "alive" : "bound";
  else if (kind === "diagnostic") observation.reasonCode ??= "gap";
  else observation.turnRef ??= turnRef;
  if (kind === "turn.settled") observation.proof ??= "structured_terminal";
  return { evidenceRef: id(), observation };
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
    if (phase === "window-jump") return { ok: true, sessions: [snapshot({ firstAvailableSequence: 5 })] };
    if (phase === "duplicate") return { ok: true, sessions: [snapshot(), snapshot()] };
    if (phase === "rotate") {
      generation = id();
      return { ok: true, sessions: [snapshot()] };
    }
    return { ok: true, sessions: [snapshot()] };
  }
  if (tool.endsWith("event.read")) {
    const sequence = args.cursor ? 2 : 1;
    if (phase === "gap") return { ok: true, continuity: "gap", nextCursor: "gap-cursor", session: snapshot(), events: [] };
    if (phase === "window-jump") return { ok: true, continuity: "continuous", nextCursor: "cursor-window", session: snapshot({ firstAvailableSequence: 5 }), events: [event(5)] };
    if (phase === "secret-event") return { ok: true, continuity: "continuous", nextCursor: "cursor-secret", session: snapshot(), events: [{ ...event(sequence), text: canary }] };
    if (phase === "over-limit") return { ok: true, continuity: "continuous", nextCursor: "cursor-over", session: snapshot(), events: [event(1), event(2)] };
    if (phase === "unordered") return { ok: true, continuity: "continuous", nextCursor: "cursor-unordered", session: snapshot(), events: [event(2), event(1)] };
    if (phase === "hole") return { ok: true, continuity: "continuous", nextCursor: "cursor-hole", session: snapshot(), events: [event(1), event(3)] };
    if (phase === "replay") return { ok: true, continuity: "continuous", nextCursor: "cursor-replay", session: snapshot(), events: [event(1)] };
    if (phase === "foreign-generation") return { ok: true, continuity: "continuous", nextCursor: "cursor-foreign", session: snapshot(), events: [event(1, "turn.progress", { streamGeneration: id() })] };
    if (phase === "budget") return { ok: true, continuity: "continuous", nextCursor: `cursor-${args.cursor ?? "start"}`, session: snapshot({ state: { ...snapshot().state, turn: "running" } }), events: [event(sequence)] };
    return { ok: true, continuity: "continuous", nextCursor: "cursor-1", session: snapshot({ state: { ...snapshot().state, turn: "settled" } }), events: [event(sequence, "turn.settled")] };
  }
  if (tool.endsWith("evidence.get")) {
    if (phase === "expired") return { ok: false, status: "WORKER_EVIDENCE_EXPIRED" };
    if (phase === "evidence-ok") return { ok: true, event: facade.fresh };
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
assert.equal(listed.sessions[0].sessionRef, sessionRef);
assert.equal(listed.sessions[0].streamGeneration, generation);
assert.equal(Object.hasOwn(listed.sessions[0], "verified_complete"), false);
phase = "budget";
const bounded = await consumer.poll(bindingId);
assert.equal(bounded.disposition, "bounded");
assert.equal(bounded.cursor.startsWith("cursor-"), true);
assert.equal(bounded.evidence.length, 1);
assert.equal(bounded.evidence[0].turnRef, turnRef);
bounded.evidence.push({ evidenceRef: id(), kind: "turn.settled", sequence: 99 });
assert.equal(consumer.view(bindingId).evidence.length, 1);
const recovered = openWorkerConsumer({ facade, scope: "owner-A", directory, contract, maxPolls: 1, pageLimit: 1 });
phase = "settled";
const continued = await recovered.poll(bindingId);
assert.equal(calls.at(-1), "read_.worker.event.read");
assert.equal(continued.turn, "settled");
assert.deepEqual(continued.evidence.map(item => item.turnRef), [turnRef, turnRef]);
assert.equal(JSON.stringify(continued).includes("verified_complete"), false);
assert.equal(JSON.stringify(continued).includes("structured_terminal"), false);
const saved = readFileSync(join(directory, "consumer.json"), "utf8");
assert.equal(saved.includes(canary), false);
assert.equal(saved.includes(continued.cursor), true);

// Legacy journals must not synthesize turn correlation from a current snapshot.
const legacyDir = join(directory, "legacy-turnref");
mkdirSync(legacyDir, { mode: 0o700 });
const legacyTurnJournal = JSON.parse(saved);
for (const item of legacyTurnJournal.sessions[bindingId].evidence) delete item.turnRef;
writeFileSync(join(legacyDir, "consumer.json"), JSON.stringify(legacyTurnJournal), { mode: 0o600 });
const migrated = openWorkerConsumer({ facade, scope: "owner-A", directory: legacyDir, contract, maxPolls: 1, pageLimit: 1 });
assert.equal(migrated.view(bindingId).cursor, null);
assert.deepEqual(migrated.view(bindingId).evidence, []);
phase = "settled";
assert.equal((await migrated.poll(bindingId)).evidence[0].turnRef, turnRef);

phase = "gap";
const gapped = await recovered.poll(bindingId);
assert.equal(gapped.disposition, "fail_closed");
assert.equal(gapped.reason, "gap");
assert.equal(gapped.cursor, null);
assert.equal(gapped.evidence.length, 0);
assert.equal(gapped.turn, "unknown");
assert.equal(gapped.turnRef, null);
const gappedJournal = readFileSync(join(directory, "consumer.json"), "utf8");
assert.equal(gappedJournal.includes("gap-cursor"), false);
for (const item of continued.evidence) assert.equal(gappedJournal.includes(item.evidenceRef), false);
assert.equal(gappedJournal.includes('"turn":"settled"'), false);

phase = "list";
const kept = await recovered.refresh();
assert.equal(kept.reason, null);
assert.equal(kept.sessions[0].disposition, "observed");
assert.equal(kept.sessions[0].cursor, null);
assert.equal(kept.sessions[0].evidence.length, 0);
// Regression: gap -> refresh -> poll within the same stream generation must
// restart from the beginning of the window, not replay into duplicate or
// sequence rejection against retained evidence.
phase = "settled";
const repolled = await recovered.poll(bindingId);
assert.equal(repolled.disposition, "bounded");
assert.equal(repolled.reason, "poll_budget");
assert.equal(repolled.turn, "settled");
assert.equal(repolled.evidence.length, 1);
assert.equal(repolled.evidence[0].sequence, 1);
const staleRef = repolled.evidence[0].evidenceRef;
const handoff = recovered.shadowHandoff(bindingId, { taskRef: "task-546", turnRef });
assert.equal(handoff.schema, SHADOW_HANDOFF_SCHEMA);
assert.deepEqual(handoff.task, { task_ref: "task-546", binding_id: bindingId, session_ref: sessionRef, turn_ref: turnRef });
assert.deepEqual(handoff.worker, recovered.view(bindingId));
assert.equal(handoff.worker.evidence[0].turnRef, turnRef);
assert.deepEqual(handoff.budget, { max_polls: 1, page_limit: 1, polls_used: 1 });
assert.equal(JSON.stringify(handoff).includes("verified_complete"), false);
assert.throws(() => recovered.shadowHandoff(bindingId, { taskRef: "task-546", turnRef: id() }), /WORKER_CONSUMER_HANDOFF/);
assert.throws(() => recovered.shadowHandoff(id(), { taskRef: "task-546" }), /WORKER_CONSUMER_HANDOFF/);
assert.throws(() => recovered.shadowHandoff(bindingId, { taskRef: "x".repeat(129) }), /WORKER_CONSUMER_HANDOFF/);
assert.throws(() => recovered.shadowHandoff(bindingId, { taskRef: "task-546", budget: { maxPolls: 99 } }), /WORKER_CONSUMER_HANDOFF/);
phase = "rotate";
const rotated = await recovered.refresh();
assert.equal(rotated.sessions[0].evidence.length, 0);
assert.equal(rotated.sessions[0].cursor, null);
assert.equal(rotated.reason, null);
assert.equal(readFileSync(join(directory, "consumer.json"), "utf8").includes(staleRef), false);

phase = "unavailable";
const denied = await openWorkerConsumer({ facade, scope: "owner-A", contract }).refresh();
assert.equal(denied.disposition, "fail_closed");
assert.equal(denied.sessions.length, 0);
const outageDir = join(directory, "outage");
mkdirSync(outageDir, { mode: 0o700 });
phase = "unavailable";
const outage = openWorkerConsumer({ facade, scope: "owner-G", directory: outageDir, contract });
assert.equal((await outage.refresh()).reason, "unavailable");
phase = "list";
const healed = await openWorkerConsumer({ facade, scope: "owner-G", directory: outageDir, contract }).refresh();
assert.equal(healed.disposition, "observed");
assert.equal(healed.reason, null);
assert.equal(healed.sessions[0].turn, "running");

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
assert.equal(hidden.turn, "unknown");
assert.equal(readFileSync(join(directory, "event", "consumer.json"), "utf8").includes(canary), false);

phase = "rebind";
const rebound = await openWorkerConsumer({ facade, scope: "owner-D", contract }).refresh();
assert.equal(rebound.sessions[0].disposition, "fail_closed");
assert.equal(rebound.sessions[0].reason, "rebind");
assert.equal(rebound.sessions[0].cursor, null);
assert.equal(rebound.sessions[0].turn, "unknown");

phase = "list";
const present = openWorkerConsumer({ facade, scope: "owner-E", contract });
await present.refresh();
phase = "missing";
const gone = await present.refresh();
assert.equal(gone.sessions[0].reason, "missing");
assert.equal(gone.sessions[0].cursor, null);
assert.equal(gone.sessions[0].turn, "unknown");

phase = "duplicate";
const duplicated = await openWorkerConsumer({ facade, scope: "owner-H", contract }).refresh();
assert.equal(duplicated.disposition, "fail_closed");
assert.equal(duplicated.reason, "snapshot");
assert.equal(duplicated.sessions.length, 1);
assert.equal(duplicated.sessions[0].disposition, "fail_closed");
assert.equal(duplicated.sessions[0].evidence.length, 0);

phase = "list";
const reader = openWorkerConsumer({ facade, scope: "owner-F", contract });
await reader.refresh();
phase = "expired";
assert.equal((await reader.evidence(bindingId, id())).disposition, "expired");
phase = "unavailable";
assert.equal((await reader.evidence(bindingId, id())).disposition, "fail_closed");
phase = "evidence-ok";
const freshEvidence = event(1, "turn.progress");
facade.fresh = freshEvidence;
const shown = await reader.evidence(bindingId, freshEvidence.evidenceRef);
assert.equal(shown.disposition, "observed");
assert.equal(shown.evidence.evidenceRef, freshEvidence.evidenceRef);
assert.equal(shown.evidence.turnRef, turnRef);
const olderTurn = id();
facade.fresh = event(1, "turn.settled", { turnRef: olderTurn });
assert.equal((await reader.evidence(bindingId, facade.fresh.evidenceRef)).evidence.turnRef, olderTurn);
facade.fresh = event(1, "process.observed");
assert.equal((await reader.evidence(bindingId, facade.fresh.evidenceRef)).evidence.turnRef, null);
assert.equal(Object.hasOwn(shown.evidence, "proof"), false);

const negative = openWorkerConsumer({ facade, scope: "owner-I", contract, maxPolls: 1, pageLimit: 1 });
phase = "list";
await negative.refresh();
phase = "over-limit";
const oversized = await negative.poll(bindingId);
assert.equal(oversized.reason, "events");
assert.equal(oversized.cursor, null);
assert.equal(oversized.evidence.length, 0);
assert.equal(oversized.turn, "unknown");

const unorderedConsumer = openWorkerConsumer({ facade, scope: "owner-J", contract, maxPolls: 1, pageLimit: 2 });
phase = "list";
await unorderedConsumer.refresh();
phase = "unordered";
assert.equal((await unorderedConsumer.poll(bindingId)).reason, "events");
phase = "list";
const holeConsumer = openWorkerConsumer({ facade, scope: "owner-K", contract, maxPolls: 1, pageLimit: 2 });
await holeConsumer.refresh();
phase = "hole";
assert.equal((await holeConsumer.poll(bindingId)).reason, "events");

const replayConsumer = openWorkerConsumer({ facade, scope: "owner-L", contract, maxPolls: 1, pageLimit: 1 });
phase = "list";
await replayConsumer.refresh();
phase = "budget";
const firstPage = await replayConsumer.poll(bindingId);
assert.equal(firstPage.evidence.length, 1);
phase = "replay";
const replayed = await replayConsumer.poll(bindingId);
assert.equal(replayed.reason, "events");
assert.equal(replayed.cursor, null);
assert.equal(replayed.evidence.length, 0);
const callsBeforeClosedEvidence = calls.length;
phase = "evidence-ok";
facade.fresh = event(1, "turn.progress");
const closedEvidence = await replayConsumer.evidence(bindingId, facade.fresh.evidenceRef);
assert.equal(closedEvidence.disposition, "fail_closed");
assert.equal(closedEvidence.evidence.length, 0);
assert.equal(calls.length, callsBeforeClosedEvidence);
const closedHandoff = replayConsumer.shadowHandoff(bindingId, { taskRef: "task-546", turnRef });
assert.equal(closedHandoff.worker.disposition, "fail_closed");
assert.equal(closedHandoff.worker.turn, "unknown");
assert.equal(closedHandoff.worker.turnRef, null);
assert.equal(closedHandoff.worker.evidence.length, 0);
assert.equal(closedHandoff.task.turn_ref, turnRef);
assert.equal(closedHandoff.task.session_ref, sessionRef);
assert.equal(replayed.turn, "unknown");

const foreign = openWorkerConsumer({ facade, scope: "owner-M", contract, maxPolls: 1, pageLimit: 1 });
phase = "list";
await foreign.refresh();
phase = "foreign-generation";
const foreignPage = await foreign.poll(bindingId);
assert.equal(foreignPage.reason, "events");
assert.equal(foreignPage.evidence.length, 0);
assert.equal(foreignPage.cursor, null);

const windowConsumer = openWorkerConsumer({ facade, scope: "owner-N", contract, maxPolls: 1, pageLimit: 1 });
phase = "list";
await windowConsumer.refresh();
phase = "budget";
assert.equal((await windowConsumer.poll(bindingId)).evidence.length, 1);
phase = "window-jump";
const windowRefreshed = await windowConsumer.refresh();
assert.equal(windowRefreshed.sessions[0].cursor, null);
assert.equal(windowRefreshed.sessions[0].evidence.length, 0);
const windowPolled = await windowConsumer.poll(bindingId);
assert.equal(windowPolled.evidence.length, 1);
assert.equal(windowPolled.evidence[0].sequence, 5);

const linked = join(directory, "consumer-link.json");
linkSync(join(directory, "consumer.json"), linked);
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory, contract }), /WORKER_CONSUMER_LINK/);
rmSync(linked);
const openMode = join(tmpdir(), `worker-consumer-open-${id()}`);
const previousUmask = process.umask(0);
mkdirSync(openMode, { mode: 0o707 });
process.umask(previousUmask);
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory: openMode, contract }), /WORKER_CONSUMER_MODE/);
const real = join(tmpdir(), `worker-consumer-real-${id()}`);
mkdirSync(real, { mode: 0o700 });
const alias = join(tmpdir(), `worker-consumer-alias-${id()}`);
symlinkSync(real, alias);
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory: alias, contract }), /WORKER_CONSUMER_LINK/);

const metadataDir = join(tmpdir(), `worker-consumer-schema-${id()}`);
mkdirSync(metadataDir, { mode: 0o700 });
const metadataSchema = join(metadataDir, "schema.json");
writeFileSync(metadataSchema, `{"schema":"cmcp.worker-facade-schema/v1","source":"${FACADE_SOURCE}"}\n`, { mode: 0o600 });
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", contract, schemaPath: metadataSchema }), /WORKER_CONSUMER_CONTRACT/);
const schemaAlias = join(metadataDir, "schema-link.json");
symlinkSync(new URL("../schema/worker-observation-tools.json", import.meta.url), schemaAlias);
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", contract, schemaPath: schemaAlias }), /WORKER_CONSUMER_LINK/);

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
const drifted = JSON.parse(readFileSync(join(directory, "consumer.json"), "utf8"));
drifted.schemaSha256 = "0".repeat(64);
writeFileSync(join(tamperedDir, "consumer.json"), JSON.stringify(drifted), { mode: 0o600 });
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory: tamperedDir, contract }), /WORKER_CONSUMER_RECOVERY/);
const forged = JSON.parse(readFileSync(join(directory, "consumer.json"), "utf8"));
forged.sessions[bindingId].disposition = "fail_closed";
forged.sessions[bindingId].turn = "settled";
forged.sessions[bindingId].turnRef = turnRef;
forged.sessions[bindingId].cursor = "forged-cursor";
forged.sessions[bindingId].evidence = [forged.sessions[bindingId].evidence?.[0] ?? { evidenceRef: id(), kind: "turn.settled", sequence: 1 }, { evidenceRef: id(), kind: "turn.progress", sequence: 3 }].filter(Boolean);
writeFileSync(join(tamperedDir, "consumer.json"), JSON.stringify(forged), { mode: 0o600 });
assert.throws(() => openWorkerConsumer({ facade, scope: "owner-A", directory: tamperedDir, contract }), /WORKER_CONSUMER_RECOVERY/);
forged.sessions[bindingId].evidence = [{ evidenceRef: id(), kind: "turn.settled", sequence: 1 }];
writeFileSync(join(tamperedDir, "consumer.json"), JSON.stringify(forged), { mode: 0o600 });
const normalized = openWorkerConsumer({ facade, scope: "owner-A", directory: tamperedDir, contract });
assert.equal(normalized.view(bindingId).disposition, "fail_closed");
assert.equal(normalized.view(bindingId).turn, "unknown");
assert.equal(normalized.view(bindingId).cursor, null);
assert.equal(normalized.view(bindingId).evidence.length, 0);
// State persisted by the defective version (observed, cursor cleared,
// evidence retained) heals on load instead of replaying into rejection.
const legacy = JSON.parse(readFileSync(join(directory, "consumer.json"), "utf8"));
legacy.sessions[bindingId].disposition = "observed";
legacy.sessions[bindingId].reason = null;
legacy.sessions[bindingId].cursor = null;
legacy.sessions[bindingId].evidence = [{ evidenceRef: id(), kind: "turn.settled", sequence: 1 }, { evidenceRef: id(), kind: "turn.progress", sequence: 2 }];
writeFileSync(join(tamperedDir, "consumer.json"), JSON.stringify(legacy), { mode: 0o600 });
const healedLegacy = openWorkerConsumer({ facade, scope: "owner-A", directory: tamperedDir, contract, maxPolls: 1, pageLimit: 1 });
assert.equal(healedLegacy.view(bindingId).cursor, null);
assert.equal(healedLegacy.view(bindingId).evidence.length, 0);
phase = "list";
await healedLegacy.refresh();
phase = "settled";
const legacyRepolled = await healedLegacy.poll(bindingId);
assert.equal(legacyRepolled.evidence.length, 1);
assert.equal(legacyRepolled.evidence[0].sequence, 1);
console.log("WORKER_MCP_M4_PASS");
