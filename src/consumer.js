import { randomBytes } from "node:crypto";
import { closeSync, constants, fsyncSync, lstatSync, openSync, readFileSync, renameSync, unlinkSync, writeSync } from "node:fs";
import { join } from "node:path";

/** Read-only consumer of the pinned Worker Facade. It stores orchestration
 * state returned by that facade. It does not parse provider transcripts,
 * spawn a runtime, or decide task completion. */
export const FACADE_COMMIT = "f28504b04aff8e326ceb89954aa183672be1fdd7";
export const FACADE_SCHEMA_SHA256 = "f4ad3331c2b8a253f0a3e27e6e1403fbafec0d42bd1efd43a23fc1ebd9c7d36b";
export const FACADE_SOURCE = "63bf5a54eda9f22f350d5062c9cfd49adb5ffbfb";
export const TOOLS = Object.freeze([
  "read_.worker.session.list",
  "read_.worker.session.status",
  "read_.worker.event.read",
  "read_.worker.evidence.get",
]);
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const PROCESS = new Set(["alive", "exited", "absent", "reused", "unknown"]);
const SESSION = new Set(["bound", "disconnected", "auth_required", "unsupported", "unknown"]);
const TURN = new Set(["not_observed", "running", "waiting_input", "waiting_approval", "rate_limited", "settled", "interrupted", "failed", "unsupported", "unknown"]);
const KIND = new Set(["process.observed", "session.observed", "turn.started", "turn.progress", "hook.stop", "turn.waiting_input", "turn.waiting_approval", "turn.rate_limited", "turn.settled", "turn.interrupted", "turn.failed", "turn.unsupported", "turn.unknown", "diagnostic"]);
const FORBIDDEN = new Set(["text", "message", "content", "transcript", "argv", "env", "url", "path", "token", "secret", "cookie", "authorization", "password", "prompt", "stdout", "stderr", "command", "verified_complete", "api_key", "access_token"]);

export function openWorkerConsumer(options) {
  const consumer = new WorkerConsumer(options);
  consumer.load();
  return consumer;
}

class WorkerConsumer {
  constructor({ facade, scope, directory = null, maxPolls = 4, pageLimit = 32, contract }) {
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
  }

  async refresh() {
    const listed = await this.call(TOOLS[0], {});
    if (!listed || listed.ok !== true || !Array.isArray(listed.sessions) || listed.sessions.length > 128) {
      this.failAll("unavailable");
      return this.view();
    }
    const seen = new Set();
    for (const snapshot of listed.sessions) {
      const record = acceptSnapshot(snapshot);
      if (!record) {
        this.failAll("snapshot");
        return this.view();
      }
      seen.add(record.bindingId);
      const previous = this.sessions.get(record.bindingId);
      const cursor = previous && previous.streamGeneration === record.streamGeneration ? previous.cursor : null;
      this.sessions.set(record.bindingId, { ...blank(record), cursor, evidence: previous?.evidence ?? [] });
      if (record.rebindRequired) this.fail(record.bindingId, "rebind");
    }
    for (const bindingId of [...this.sessions.keys()]) {
      if (!seen.has(bindingId)) this.fail(bindingId, "missing");
    }
    this.save();
    return this.view();
  }

  async poll(bindingId) {
    this.requireBinding(bindingId);
    const entry = this.sessions.get(bindingId);
    if (!entry || entry.disposition === "fail_closed") return this.view(bindingId);
    let polls = 0;
    let full = false;
    while (polls < this.maxPolls) {
      polls += 1;
      const page = await this.call(TOOLS[2], { bindingId, ...(entry.cursor ? { cursor: entry.cursor } : {}), limit: this.pageLimit });
      if (!page || page.ok !== true || page.continuity !== "continuous" || typeof page.nextCursor !== "string" || page.nextCursor.length > 512) {
        this.fail(bindingId, page?.continuity === "gap" || page?.continuity === "reset" ? page.continuity : "unavailable");
        return this.view(bindingId);
      }
      const snapshot = acceptSnapshot(page.session);
      if (!snapshot || snapshot.bindingId !== bindingId) {
        this.fail(bindingId, "snapshot");
        return this.view(bindingId);
      }
      if (!Array.isArray(page.events) || page.events.length > 64) {
        this.fail(bindingId, "events");
        return this.view(bindingId);
      }
      const evidence = [];
      for (const event of page.events) {
        const item = evidenceView(event, bindingId);
        if (!item) {
          this.fail(bindingId, "events");
          return this.view(bindingId);
        }
        evidence.push(item);
      }
      if (snapshot.streamGeneration !== entry.streamGeneration) {
        this.fail(bindingId, "reset");
        return this.view(bindingId);
      }
      entry.process = snapshot.process;
      entry.session = snapshot.session;
      entry.turn = snapshot.turn;
      entry.turnRef = snapshot.turnRef;
      entry.rebindRequired = snapshot.rebindRequired;
      entry.evidence = [...entry.evidence, ...evidence].slice(-64);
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
    const body = await this.call(TOOLS[3], { bindingId, evidenceRef });
    if (!body || body.ok !== true) {
      return {
        bindingId,
        disposition: body?.status === "WORKER_EVIDENCE_EXPIRED" ? "expired" : "fail_closed",
        reason: body?.status === "WORKER_EVIDENCE_EXPIRED" ? "expired" : "unavailable",
      };
    }
    const item = evidenceView(body.event, bindingId);
    if (!item || item.evidenceRef !== evidenceRef) {
      this.fail(bindingId, "events");
      return this.view(bindingId);
    }
    return { bindingId, disposition: "observed", evidence: item };
  }

  view(bindingId) {
    if (bindingId) {
      const session = this.sessions.get(bindingId);
      return session ? publicSession(session) : { bindingId, disposition: "fail_closed", reason: "missing", cursor: null };
    }
    const sessions = [...this.sessions.values()].map(publicSession);
    const failed = this.closed !== null || sessions.some((session) => session.disposition === "fail_closed");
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
    if (parsed?.schema !== "cmcp.worker-consumer/v1" || parsed.facadeCommit !== FACADE_COMMIT || parsed.schemaSha256 !== FACADE_SCHEMA_SHA256 || parsed.scope !== this.scope || !parsed.sessions) {
      throw new Error("WORKER_CONSUMER_RECOVERY");
    }
    this.closed = typeof parsed.closed === "string" ? parsed.closed : null;
    this.sessions = new Map();
    for (const record of Object.values(parsed.sessions)) {
      const restored = acceptStored(record);
      if (!restored) throw new Error("WORKER_CONSUMER_RECOVERY");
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

  requireBinding(bindingId) {
    if (!UUID.test(bindingId)) throw new Error("WORKER_CONSUMER_REFERENCE");
  }

  fail(bindingId, reason) {
    const entry = this.sessions.get(bindingId);
    if (!entry) return;
    entry.disposition = "fail_closed";
    entry.reason = reason;
    entry.cursor = null;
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
  for (const item of record.evidence) {
    if (!item || forbidden(item) || !UUID.test(item.evidenceRef) || !KIND.has(item.kind) || !Number.isInteger(item.sequence)) return null;
  }
  const snapshot = acceptSnapshot({
    bindingId: record.bindingId,
    streamGeneration: record.streamGeneration,
    sessionRef: record.sessionRef,
    provider: record.provider,
    transport: record.transport,
    state: {
      process: record.process, session: record.session, turn: record.turn,
      turnRef: record.turnRef, rebindRequired: record.rebindRequired,
    },
  });
  if (!snapshot) return null;
  return {
    ...snapshot,
    cursor: record.cursor,
    disposition: record.disposition,
    reason: record.reason,
    evidence: record.evidence.map((item) => ({ evidenceRef: item.evidenceRef, kind: item.kind, sequence: item.sequence })),
    polls: record.polls,
  };
}

function blank(record) {
  return { ...record, cursor: null, disposition: "observed", reason: null, evidence: [], polls: 0 };
}

function acceptSnapshot(snapshot) {
  if (!snapshot || forbidden(snapshot) || forbidden(snapshot.state)) return null;
  const state = snapshot.state;
  if (!UUID.test(snapshot.bindingId) || !UUID.test(snapshot.streamGeneration) || !UUID.test(snapshot.sessionRef)) return null;
  if (!PROCESS.has(state?.process) || !SESSION.has(state?.session) || !TURN.has(state?.turn) || typeof state.rebindRequired !== "boolean") return null;
  if (!(state.turnRef === null || UUID.test(state.turnRef))) return null;
  if (!["codex", "grok", "chatgpt", "muse", "unknown"].includes(snapshot.provider)) return null;
  if (!["cli", "browser", "unknown"].includes(snapshot.transport)) return null;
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
  };
}

function evidenceView(event, bindingId) {
  const observation = event?.observation;
  if (!event || !observation || forbidden(event) || forbidden(observation)) return null;
  if (!UUID.test(event.evidenceRef) || observation.bindingId !== bindingId || !KIND.has(observation.kind)) return null;
  if (!Number.isInteger(observation.sequence) || observation.sequence < 1) return null;
  return { evidenceRef: event.evidenceRef, kind: observation.kind, sequence: observation.sequence };
}

function forbidden(value, depth = 0) {
  if (depth > 6 || value === null || typeof value !== "object") return false;
  for (const [key, child] of Object.entries(value)) {
    if (FORBIDDEN.has(key) || forbidden(child, depth + 1)) return true;
  }
  return false;
}

function publicSession(session) {
  return {
    bindingId: session.bindingId,
    disposition: session.disposition,
    reason: session.reason,
    cursor: session.cursor,
    process: session.process,
    session: session.session,
    turn: session.turn,
    turnRef: session.turnRef,
    rebindRequired: session.rebindRequired,
    evidence: session.evidence,
  };
}
