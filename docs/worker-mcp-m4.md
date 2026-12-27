# Worker MCP consumer (M4)

Baseline: worker-mcp `68cca5656664b7f286fc7ea942ebc472f484e857`.
Pinned facade: `f28504b04aff8e326ceb89954aa183672be1fdd7`.
Schema sha256: `f4ad3331c2b8a253f0a3e27e6e1403fbafec0d42bd1efd43a23fc1ebd9c7d36b`.
Console schema source: `63bf5a54eda9f22f350d5062c9cfd49adb5ffbfb`.
Vikunja #546, comments #2693, #2695, and #2701.
Verified facade master `d50d9645b08107779e1c9e1ff7b4396c591cd98d` carries the same schema blob as the pinned facade commit.

The consumer calls only the four canonical read tools. Transport aliases are not a second handler. Lifecycle fields are copied from the facade snapshot. Provider transcripts are not parsed, and no process is spawned. The packaged schema file is hashed and parsed before any call. Caller metadata that names the pin without those bytes is refused.

A stored cursor is reused after restart only for the same stream generation and session reference. Cursor and evidence are one consistent pair: a cleared cursor never retains evidence, and evidence outside the current sequence window is stale and dropped with the cursor. A new generation drops both. `gap`, `reset`, an unavailable result, a rebind, a duplicate binding, a foreign generation or session reference, an unordered sequence, or a page larger than the requested limit clears cursor and evidence together and fails closed. A failed session publishes `turn: unknown` and no evidence rather than a prior settled turn, and evidence lookup does not bypass the fail-closed state. After a failure, a successful list refresh in the same generation restarts polling from the beginning of the available window; state persisted before this invariant was enforced heals the same way on load instead of replaying retained evidence into duplicate/sequence rejection. Each projected evidence item carries its original observation `turnRef` (or `null` for process, session and diagnostic observations); it is never inferred from the current session turn. Legacy journals missing per-event turn identity discard the cached cursor/evidence pair and replay from the available window. A later successful list clears the aggregate closed flag. Evidence expiry stays distinct from unavailable. Polls stop at the supplied budget. Limits outside 1..64 or 1..8 polls throw instead of being clamped. `production: true` is refused. The registry never records task completion.

`shadowHandoff(bindingId, { taskRef, turnRef, budget })` assembles the Looping shadow envelope (`cmcp.worker-shadow-handoff/v1`) from the consumer's own public view: correlated task/binding/session/turn identity, the worker view unchanged, and the bounded poll budget (consumer defaults unless overridden). It is a pure projection — no transport, no facade call, no dispatch, no completion claim — and it refuses a missing session, a mismatched turn reference, or an out-of-range budget instead of emitting an invalid envelope. Delivery belongs to the caller, for example writing the envelope to a file that Looping reads with `chatgpt-loop:worker-shadow`. A fail-closed session still produces a valid envelope with unknown turn and no evidence, so Looping can project the deterministic refresh recovery.

Run `npm test` from this checkout. No live facade or provider is contacted.

## MCP client transport (step D)

`createMcpFacadeTransport({ endpoint, bearerToken, timeoutMs })` in
`src/mcp-transport.js` speaks Streamable HTTP JSON-RPC to a Console shadow
endpoint and exposes the same `facade.call` surface the consumer consumes.
Only the four canonical read tools can be called; anything else is refused
before a request. Plain HTTP is loopback-only, URL credentials are refused,
the bearer token is caller-injected and never appears in errors, and both
JSON and SSE response framing are accepted. Transport failures throw typed
`WORKER_TRANSPORT_*` errors, which the consumer converts to fail-closed.
Pointing this at a live Console profile remains owner-qualified deployment;
no endpoint is contacted by the regression suite beyond a local fake.

Run `npm run test:transport`.
