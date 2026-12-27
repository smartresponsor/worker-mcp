import { createHash, randomBytes } from "node:crypto";
import { closeSync, constants, fsyncSync, lstatSync, openSync, readFileSync, renameSync, unlinkSync, writeSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

/** Read-only consumer of the pinned Worker Facade. It stores orchestration
 * state returned by that facade. It does not parse provider transcripts,
 * spawn a runtime, or decide task completion. */
export const FACADE_COMMIT = "f28504b04aff8e326ceb89954aa183672be1fdd7";
export const FACADE_SCHEMA_SHA256 = "f4ad3331c2b8a253f0a3e27e6e1403fbafec0d42bd1efd43a23fc1ebd9c7d36b";
export const FACADE_SOURCE = "63bf5a54eda9f22f350d5062c9cfd49adb5ffbfb";
export const SHADOW_HANDOFF_SCHEMA = "cmcp.worker-shadow-handoff/v1";
export const TOOLS = Object.freeze([
  "read_.worker.session.list",
  "read_.worker.session.status",
  "read_.worker.event.read",
  "read_.worker.evidence.get",
]);
const DEFAULT_SCHEMA = fileURLToPath(new URL("../schema/worker-observation-tools.json", import.meta.url));
const UUID = /^([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}|00000000-0000-0000-0000-000000000000|ffffffff-ffff-ffff-ffff-ffffffffffff)$/;
const PROCESS = new Set(["alive", "exited", "absent", "reused", "unknown"]);
const SESSION = new Set(["bound", "disconnected", "auth_required", "unsupported", "unknown"]);
const TURN = new Set(["not_observed", "running", "waiting_input", "waiting_approval", "rate_limited", "settled", "interrupted", "failed", "unsupported", "unknown"]);
const KIND = new Set(["process.observed", "session.observed", "turn.started", "turn.progress", "hook.stop", "turn.waiting_input", "turn.waiting_approval", "turn.rate_limited", "turn.settled", "turn.interrupted", "turn.failed", "turn.unsupported", "turn.unknown", "diagnostic"]);
const FORBIDDEN = new Set(["text", "message", "content", "transcript", "argv", "env", "url", "path", "token", "secret", "cookie", "authorization", "password", "prompt", "stdout", "stderr", "command", "verified_complete", "api_key", "access_token"]);
const SEQUENCE_MAX = 9007199254740990;

export function openWorkerConsumer(options) {
  const consumer = new WorkerConsumer(options);
  consumer.load();
  return consumer;
}

class WorkerConsumer {
  constructor({ facade, scope, directory = null, maxPolls = 4, pageLimit = 32, contract, schemaPath = DEFAULT_SCHEMA }) {
    if (!scope || typeof scope !== "string" || scope.length > 128) throw new Error("WORKER_CONSUMER_SCOPE");
    if (!Number.isInteger(maxPolls) || maxPolls < 1 || maxPolls > 8) throw new Error("WORKER_CONSUMER_BUDGET");
    if (!Number.isInteger(pageLimit) || pageLimit < 1 || pageLimit > 64) throw new Error("WORKER_CONSUMER_BUDGET");
    assertContract(contract);
    if (typeof facade?.call !== "function") throw new Error("WORKER_CONSUMER_FACADE");
    this.facade = facade;
    this.scope = scope;
    this.directory = directory;
    this.maxPolls = maxPolls;
    this.pageLimit = pageLimit;
    this.sessions = new Map();
    this.closed = null;
    this.results = loadPinnedSchema(schemaPath);
  }

  async refresh() {
    const listed = await this.call(TOOLS[0], {});
    if (!this.acceptResult(TOOLS[0], listed) || listed.ok !== true || listed.sessions.length > 128) {
      this.failAll("unavailable");
      return this.view();
    }
    const seen = new Set();
    for (const snapshot of listed.sessions) {
      const record = acceptSnapshot(snapshot);
      if (!record || seen.has(record.bindingId)) {
        this.failAll("snapshot");
        return this.view();
      }
      seen.add(record.bindingId);
      const previous = this.sessions.get(record.bindingId);
      const next = blank(record);
      if (previous && previous.streamGeneration === record.streamGeneration && previous.sessionRef === record.sessionRef
        && previous.disposition !== "fail_closed" && previous.disposition !== "unavailable"
        && consistentPair(previous.cursor, previous.evidence, record)) {
        next.cursor = previous.cursor;
        next.evidence = previous.evidence.map(copyEvidence);
      }
      this.sessions.set(record.bindingId, next);
      if (record.rebindRequired) this.fail(record.bindingId, "rebind");
    }
    for (const bindingId of [...this.sessions.keys()]) {
      if (!seen.has(bindingId)) this.fail(bindingId, "missing");
    }
    this.closed = null;
    this.save();
    return this.view();
  }

  async poll(bindingId) {
    this.requireBinding(bindingId);
    const entry = this.sessions.get(bindingId);
    if (!entry || entry.disposition === "fail_closed" || entry.disposition === "unavailable") return this.view(bindingId);
    let polls = 0;
    let full = false;
    while (polls < this.maxPolls) {
      polls += 1;
      const page = await this.call(TOOLS[2], { bindingId, ...(entry.cursor ? { cursor: entry.cursor } : {}), limit: this.pageLimit });
      if (!this.acceptResult(TOOLS[2], page)) {
        this.fail(bindingId, "unavailable");
        return this.view(bindingId);
      }
      if (page.ok !== true || page.continuity !== "continuous" || typeof page.nextCursor !== "string" || page.nextCursor.length > 512) {
        this.fail(bindingId, page.continuity === "gap" || page.continuity === "reset" ? page.continuity : "unavailable");
        return this.view(bindingId);
      }
      const snapshot = acceptSnapshot(page.session);
      if (!snapshot || snapshot.bindingId !== bindingId) {
        this.fail(bindingId, "snapshot");
        return this.view(bindingId);
      }
      if (snapshot.streamGeneration !== entry.streamGeneration || snapshot.sessionRef !== entry.sessionRef) {
        this.fail(bindingId, "reset");
        return this.view(bindingId);
      }
      if (entry.evidence.length > 0) {
        const expected = entry.evidence.at(-1).sequence + 1;
        if (snapshot.firstAvailableSequence > expected || snapshot.latestSequence < expected - 1) {
          this.fail(bindingId, "gap");
          return this.view(bindingId);
        }
      }
      if (page.events.length > this.pageLimit) {
        this.fail(bindingId, "events");
        return this.view(bindingId);
      }
      const evidence = [];
      const known = new Set(entry.evidence.map((item) => item.evidenceRef));
      let previous = entry.evidence.length === 0 ? snapshot.firstAvailableSequence - 1 : entry.evidence.at(-1).sequence;
      for (const event of page.events) {
        const item = evidenceView(event, bindingId, entry.streamGeneration, entry.sessionRef);
        if (!item || known.has(item.evidenceRef) || item.sequence !== previous + 1 || item.sequence < snapshot.firstAvailableSequence || item.sequence > snapshot.latestSequence) {
          this.fail(bindingId, "events");
          return this.view(bindingId);
        }
        known.add(item.evidenceRef);
        previous = item.sequence;
        evidence.push(item);
      }
      entry.process = snapshot.process;
      entry.session = snapshot.session;
      entry.turn = snapshot.turn;
      entry.turnRef = snapshot.turnRef;
      entry.rebindRequired = snapshot.rebindRequired;
      entry.firstAvailableSequence = snapshot.firstAvailableSequence;
      entry.latestSequence = snapshot.latestSequence;
      entry.evidence = [...entry.evidence.filter((item) => item.sequence >= snapshot.firstAvailableSequence), ...evidence].slice(-64);
      entry.cursor = page.nextCursor;
      entry.polls += 1;
      full = page.events.length === this.pageLimit;
      if (snapshot.rebindRequired) {
        this.fail(bindingId, "rebind");
        return this.view(bindingId);
      }
      if (page.events.length === 0) break;
    }
    entry.disposition = polls === this.maxPolls && full ? "bounded" : "observed";
    entry.reason = entry.disposition === "bounded" ? "poll_budget" : null;
    this.save();
    return this.view(bindingId);
  }

  async evidence(bindingId, evidenceRef) {
    this.requireBinding(bindingId);
    if (!UUID.test(evidenceRef)) throw new Error("WORKER_CONSUMER_REFERENCE");
    const entry = this.sessions.get(bindingId);
    if (!entry || entry.disposition === "fail_closed" || entry.disposition === "unavailable") return this.view(bindingId);
    const body = await this.call(TOOLS[3], { bindingId, evidenceRef });
    if (!this.acceptResult(TOOLS[3], body)) {
      return { bindingId, disposition: "fail_closed", reason: "unavailable" };
    }
    if (body.ok !== true) {
      return {
        bindingId,
        disposition: body.status === "WORKER_EVIDENCE_EXPIRED" ? "expired" : "fail_closed",
        reason: body.status === "WORKER_EVIDENCE_EXPIRED" ? "expired" : "unavailable",
      };
    }
    const item = evidenceView(body.event, bindingId, entry.streamGeneration, entry.sessionRef);
    if (!item || item.evidenceRef !== evidenceRef || item.sequence < entry.firstAvailableSequence || item.sequence > entry.latestSequence) {
      this.fail(bindingId, "events");
      return this.view(bindingId);
    }
    return { bindingId, disposition: "observed", evidence: item };
  }

  /** Assemble the Looping shadow handoff envelope for one session from the
   * consumer's own public view. This is a pure projection: it opens no
   * transport, calls no facade tool, dispatches nothing and records no task
   * completion. The caller owns delivery (for example writing the envelope
   * to a file that Looping reads on stdin). Identity is correlated here so
   * a mismatched task/turn never leaves Worker MCP as a valid envelope. */
  shadowHandoff(bindingId, { taskRef, turnRef = null, budget = {} } = {}) {
    this.requireBinding(bindingId);
    if (!taskRef || typeof taskRef !== "string" || taskRef.length > 128) throw new Error("WORKER_CONSUMER_HANDOFF");
    if (turnRef !== null && !UUID.test(turnRef)) throw new Error("WORKER_CONSUMER_HANDOFF");
    const entry = this.sessions.get(bindingId);
    if (!entry) throw new Error("WORKER_CONSUMER_HANDOFF");
    const worker = publicSession(entry);
    if (turnRef !== null && worker.turnRef !== null && turnRef.toLowerCase() !== worker.turnRef.toLowerCase()) {
      throw new Error("WORKER_CONSUMER_HANDOFF");
    }
    const maxPolls = budget.maxPolls ?? this.maxPolls;
    const pageLimit = budget.pageLimit ?? this.pageLimit;
    const pollsUsed = budget.pollsUsed ?? entry.polls;
    if (!Number.isInteger(maxPolls) || maxPolls < 1 || maxPolls > 8
      || !Number.isInteger(pageLimit) || pageLimit < 1 || pageLimit > 64
      || !Number.isInteger(pollsUsed) || pollsUsed < 0) {
      throw new Error("WORKER_CONSUMER_HANDOFF");
    }
    return {
      schema: SHADOW_HANDOFF_SCHEMA,
      task: {
        task_ref: taskRef,
        binding_id: bindingId,
        session_ref: worker.sessionRef,
        turn_ref: turnRef ?? worker.turnRef,
      },
      worker,
      budget: { max_polls: maxPolls, page_limit: pageLimit, polls_used: pollsUsed },
    };
  }

  view(bindingId) {
    if (bindingId) {
      const session = this.sessions.get(bindingId);
      return session ? publicSession(session) : { bindingId, disposition: "fail_closed", reason: "missing", cursor: null };
    }
    const sessions = [...this.sessions.values()].map(publicSession);
    const failed = this.closed !== null || sessions.some((session) => session.disposition === "fail_closed" || session.disposition === "unavailable");
    return { scope: this.scope, disposition: failed ? "fail_closed" : "observed", reason: this.closed, sessions };
  }

  load() {
    if (!this.directory) return;
    this.assertDirectory();
    const path = join(this.directory, "consumer.json");
    let stat;
    try { stat = lstatSync(path); } catch (error) {
      if (error?.code === "ENOENT") return;
      throw error;
    }
    this.assertFile(stat);
    const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW);
    let parsed;
    try { parsed = JSON.parse(readFileSync(fd, "utf8")); } catch { throw new Error("WORKER_CONSUMER_RECOVERY"); } finally { closeSync(fd); }
    if (forbidden(parsed) || parsed?.schema !== "cmcp.worker-consumer/v1" || parsed.facadeCommit !== FACADE_COMMIT || parsed.schemaSha256 !== FACADE_SCHEMA_SHA256 || parsed.scope !== this.scope || !parsed.sessions) {
      throw new Error("WORKER_CONSUMER_RECOVERY");
    }
    if (!(parsed.closed === null || (typeof parsed.closed === "string" && parsed.closed.length <= 64))) throw new Error("WORKER_CONSUMER_RECOVERY");
    this.closed = parsed.closed;
    this.sessions = new Map();
    for (const [bindingId, record] of Object.entries(parsed.sessions)) {
      const restored = acceptStored(record);
      if (!restored || restored.bindingId !== bindingId) throw new Error("WORKER_CONSUMER_RECOVERY");
      this.sessions.set(restored.bindingId, restored);
    }
  }

  save() {
    if (!this.directory) return;
    this.assertDirectory();
    const body = JSON.stringify({
      schema: "cmcp.worker-consumer/v1",
      facadeCommit: FACADE_COMMIT,
      schemaSha256: FACADE_SCHEMA_SHA256,
      scope: this.scope,
      closed: this.closed,
      sessions: Object.fromEntries(this.sessions),
    });
    const temporary = join(this.directory, `consumer.json.${randomBytes(4).toString("hex")}.tmp`);
    const fd = openSync(temporary, constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY | constants.O_NOFOLLOW, 0o600);
    let published = false;
    try {
      writeSync(fd, body);
      fsyncSync(fd);
      renameSync(temporary, join(this.directory, "consumer.json"));
      published = true;
    } finally {
      closeSync(fd);
      if (!published) {
        try { unlinkSync(temporary); } catch { /* unpublished temp is discarded */ }
      }
    }
  }

  async call(tool, args) {
    if (!TOOLS.includes(tool)) throw new Error("WORKER_CONSUMER_TOOL");
    try {
      return await this.facade.call(tool, args);
    } catch {
      return null;
    }
  }

  acceptResult(tool, value) {
    return matches(this.results.get(tool), value);
  }

  requireBinding(bindingId) {
    if (!UUID.test(bindingId)) throw new Error("WORKER_CONSUMER_REFERENCE");
  }

  fail(bindingId, reason) {
    const entry = this.sessions.get(bindingId);
    if (!entry) return;
    entry.disposition = "fail_closed";
    entry.reason = reason;
    entry.cursor = null;
    entry.evidence = [];
    entry.turn = "unknown";
    entry.turnRef = null;
    this.save();
  }

  failAll(reason) {
    this.closed = reason;
    for (const bindingId of [...this.sessions.keys()]) this.fail(bindingId, reason);
    if (this.sessions.size === 0) this.save();
  }

  assertDirectory() {
    const stat = lstatSync(this.directory);
    if (stat.isSymbolicLink() || !stat.isDirectory()) throw new Error("WORKER_CONSUMER_LINK");
    assertOwner(stat);
  }

  assertFile(stat) {
    if (stat.isSymbolicLink() || !stat.isFile() || stat.nlink > 1) throw new Error("WORKER_CONSUMER_LINK");
    assertOwner(stat);
  }
}

function assertContract(contract) {
  if (!contract || contract.commit !== FACADE_COMMIT || contract.schemaSha256 !== FACADE_SCHEMA_SHA256 || contract.source !== FACADE_SOURCE) {
    throw new Error("WORKER_CONSUMER_CONTRACT");
  }
  if (contract.production === true) throw new Error("WORKER_CONSUMER_PRODUCTION");
  if (!Array.isArray(contract.tools) || contract.tools.length !== TOOLS.length || contract.tools.some((name, index) => name !== TOOLS[index])) {
    throw new Error("WORKER_CONSUMER_CONTRACT");
  }
}

function loadPinnedSchema(schemaPath) {
  if (typeof schemaPath !== "string" || schemaPath.length === 0) throw new Error("WORKER_CONSUMER_CONTRACT");
  const stat = lstatSync(schemaPath);
  if (stat.isSymbolicLink() || !stat.isFile() || stat.nlink > 1) throw new Error("WORKER_CONSUMER_LINK");
  assertOwner(stat);
  const fd = openSync(schemaPath, constants.O_RDONLY | constants.O_NOFOLLOW);
  let bytes;
  try { bytes = readFileSync(fd); } finally { closeSync(fd); }
  if (createHash("sha256").update(bytes).digest("hex") !== FACADE_SCHEMA_SHA256) throw new Error("WORKER_CONSUMER_CONTRACT");
  let parsed;
  try { parsed = JSON.parse(bytes.toString("utf8")); } catch { throw new Error("WORKER_CONSUMER_CONTRACT"); }
  if (parsed.schema !== "cmcp.worker-facade-schema/v1" || parsed.source !== FACADE_SOURCE || !Array.isArray(parsed.tools) || parsed.tools.length !== TOOLS.length) {
    throw new Error("WORKER_CONSUMER_CONTRACT");
  }
  const results = new Map();
  for (const [index, tool] of parsed.tools.entries()) {
    if (tool.name !== TOOLS[index] || tool.outputSchema?.additionalProperties !== false || !tool.outputSchema.properties?.result) {
      throw new Error("WORKER_CONSUMER_CONTRACT");
    }
    results.set(tool.name, tool.outputSchema.properties.result);
  }
  return results;
}

function assertOwner(stat) {
  const uid = process.getuid?.();
  if (uid === undefined || stat.uid !== uid || (stat.mode & 0o022) !== 0) throw new Error("WORKER_CONSUMER_MODE");
}

function acceptStored(record) {
  if (!record || forbidden(record) || !UUID.test(record.bindingId)) return null;
  if (!["observed", "fail_closed", "bounded", "unavailable"].includes(record.disposition)) return null;
  if (!(record.cursor === null || (typeof record.cursor === "string" && record.cursor.length <= 512))) return null;
  if (!Array.isArray(record.evidence) || record.evidence.length > 64) return null;
  if (!(record.reason === null || (typeof record.reason === "string" && record.reason.length <= 64))) return null;
  if (!(Number.isInteger(record.polls) && record.polls >= 0 && record.polls <= 1000)) return null;
  let previous = null;
  const refs = new Set();
  let legacyEvidence = false;
  for (const item of record.evidence) {
    if (!item || forbidden(item) || !UUID.test(item.evidenceRef) || refs.has(item.evidenceRef) || !KIND.has(item.kind) || !Number.isSafeInteger(item.sequence)) return null;
    if (item.sequence < 1 || item.sequence > SEQUENCE_MAX || (previous !== null && item.sequence !== previous + 1)) return null;
    // Old journals did not preserve per-event turn identity. Replay instead of
    // attributing historical settlement evidence to the current turn.
    if (!Object.hasOwn(item, "turnRef")) legacyEvidence = true;
    else if (!validEvidenceTurnRef(item.kind, item.turnRef)) return null;
    refs.add(item.evidenceRef);
    previous = item.sequence;
  }
  const snapshot = acceptSnapshot({
    bindingId: record.bindingId,
    streamGeneration: record.streamGeneration,
    sessionRef: record.sessionRef,
    provider: record.provider,
    transport: record.transport,
    firstAvailableSequence: record.firstAvailableSequence,
    latestSequence: record.latestSequence,
    state: {
      process: record.process, session: record.session, turn: record.turn,
      turnRef: record.turnRef, rebindRequired: record.rebindRequired,
      lastObservedAt: 1, processObservedAt: 1, sessionObservedAt: 1, turnObservedAt: 1,
    },
  });
  if (!snapshot) return null;
  const failed = record.disposition === "fail_closed" || record.disposition === "unavailable";
  // Heal state persisted before cursor/evidence consistency was enforced:
  // a cleared cursor must not retain evidence, and evidence outside the
  // stored sequence window is stale. Dropping the pair restarts polling
  // from the beginning of the available window instead of replaying into
  // duplicate/sequence rejection.
  const consistent = !failed && !legacyEvidence && consistentPair(record.cursor, record.evidence, snapshot);
  return {
    ...snapshot,
    cursor: consistent ? record.cursor : null,
    disposition: record.disposition,
    reason: record.reason,
    evidence: consistent ? record.evidence.map(copyEvidence) : [],
    polls: record.polls,
    turn: failed ? "unknown" : snapshot.turn,
    turnRef: failed ? null : snapshot.turnRef,
  };
}

function blank(record) {
  return { ...record, cursor: null, disposition: "observed", reason: null, evidence: [], polls: 0 };
}

function copyEvidence(item) {
  return { evidenceRef: item.evidenceRef, kind: item.kind, sequence: item.sequence, turnRef: item.turnRef };
}

function acceptSnapshot(snapshot) {
  if (!snapshot || forbidden(snapshot) || forbidden(snapshot.state)) return null;
  const state = snapshot.state;
  if (!UUID.test(snapshot.bindingId) || !UUID.test(snapshot.streamGeneration) || !UUID.test(snapshot.sessionRef)) return null;
  if (!PROCESS.has(state?.process) || !SESSION.has(state?.session) || !TURN.has(state?.turn) || typeof state.rebindRequired !== "boolean") return null;
  if (!(state.turnRef === null || UUID.test(state.turnRef))) return null;
  if (!["codex", "grok", "chatgpt", "muse", "unknown"].includes(snapshot.provider)) return null;
  if (!["cli", "browser", "unknown"].includes(snapshot.transport)) return null;
  if (!Number.isInteger(snapshot.firstAvailableSequence) || snapshot.firstAvailableSequence < 1 || snapshot.firstAvailableSequence > SEQUENCE_MAX) return null;
  if (!Number.isInteger(snapshot.latestSequence) || snapshot.latestSequence < 0 || snapshot.latestSequence > SEQUENCE_MAX + 1) return null;
  return {
    bindingId: snapshot.bindingId,
    streamGeneration: snapshot.streamGeneration,
    sessionRef: snapshot.sessionRef,
    provider: snapshot.provider,
    transport: snapshot.transport,
    process: state.process,
    session: state.session,
    turn: state.turn,
    turnRef: state.turnRef,
    rebindRequired: state.rebindRequired,
    firstAvailableSequence: snapshot.firstAvailableSequence,
    latestSequence: snapshot.latestSequence,
  };
}

function consistentPair(cursor, evidence, window) {
  if (cursor === null) return evidence.length === 0;
  if (evidence.length === 0) return true;
  return evidence[0].sequence >= window.firstAvailableSequence
    && evidence.at(-1).sequence <= window.latestSequence;
}

function validEvidenceTurnRef(kind, turnRef) {
  return kind.startsWith("turn.") || kind === "hook.stop"
    ? typeof turnRef === "string" && UUID.test(turnRef)
    : turnRef === null;
}

function evidenceView(event, bindingId, streamGeneration, sessionRef) {
  const observation = event?.observation;
  if (!event || !observation || forbidden(event) || forbidden(observation)) return null;
  if (!UUID.test(event.evidenceRef) || observation.bindingId !== bindingId || observation.streamGeneration !== streamGeneration || observation.sessionRef !== sessionRef || !KIND.has(observation.kind)) return null;
  if (!Number.isSafeInteger(observation.sequence) || observation.sequence < 1 || observation.sequence > SEQUENCE_MAX) return null;
  const turnRef = observation.turnRef ?? null;
  if (!validEvidenceTurnRef(observation.kind, turnRef)) return null;
  return { evidenceRef: event.evidenceRef, kind: observation.kind, sequence: observation.sequence, turnRef };
}

function forbidden(value, depth = 0) {
  if (depth > 6 || value === null || typeof value !== "object") return false;
  for (const [key, child] of Object.entries(value)) {
    if (FORBIDDEN.has(key) || forbidden(child, depth + 1)) return true;
  }
  return false;
}

function matches(schema, value) {
  if (!schema || typeof schema !== "object") return false;
  if (Array.isArray(schema.anyOf)) return schema.anyOf.some((branch) => matches(branch, value));
  if (Array.isArray(schema.oneOf)) return schema.oneOf.filter((branch) => matches(branch, value)).length === 1;
  if (Object.hasOwn(schema, "const") && value !== schema.const) return false;
  if (Array.isArray(schema.enum) && !schema.enum.includes(value)) return false;
  if (Array.isArray(schema.type)) {
    const { anyOf, oneOf, type, ...rest } = schema;
    return type.some((item) => matches({ ...rest, type: item }, value));
  }
  if (schema.type === "object") {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
    const properties = schema.properties ?? {};
    const keys = Object.keys(value);
    if (schema.additionalProperties === false && keys.some((key) => !Object.hasOwn(properties, key))) return false;
    if ((schema.required ?? []).some((key) => !Object.hasOwn(value, key))) return false;
    return keys.every((key) => !Object.hasOwn(properties, key) || matches(properties[key], value[key]));
  }
  if (schema.type === "array") {
    if (!Array.isArray(value)) return false;
    if (Number.isInteger(schema.maxItems) && value.length > schema.maxItems) return false;
    if (Number.isInteger(schema.minItems) && value.length < schema.minItems) return false;
    return !schema.items || value.every((item) => matches(schema.items, item));
  }
  if (schema.type === "string") {
    if (typeof value !== "string") return false;
    if (Number.isInteger(schema.minLength) && value.length < schema.minLength) return false;
    if (Number.isInteger(schema.maxLength) && value.length > schema.maxLength) return false;
    if (typeof schema.pattern === "string" && !new RegExp(schema.pattern).test(value)) return false;
    return true;
  }
  if (schema.type === "integer") {
    if (!Number.isInteger(value)) return false;
    if (typeof schema.minimum === "number" && value < schema.minimum) return false;
    if (typeof schema.maximum === "number" && value > schema.maximum) return false;
    return true;
  }
  if (schema.type === "number") return typeof value === "number" && Number.isFinite(value);
  if (schema.type === "boolean") return typeof value === "boolean";
  if (schema.type === "null") return value === null;
  return false;
}

function publicSession(session) {
  const failed = session.disposition === "fail_closed" || session.disposition === "unavailable";
  return {
    bindingId: session.bindingId,
    sessionRef: session.sessionRef,
    streamGeneration: session.streamGeneration,
    disposition: session.disposition,
    reason: session.reason,
    cursor: failed ? null : session.cursor,
    process: session.process,
    session: session.session,
    turn: failed ? "unknown" : session.turn,
    turnRef: failed ? null : session.turnRef,
    rebindRequired: session.rebindRequired,
    evidence: failed ? [] : session.evidence.map(copyEvidence),
  };
}
