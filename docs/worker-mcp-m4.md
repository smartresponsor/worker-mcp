# Worker MCP consumer (M4)

Baseline: worker-mcp `68cca5656664b7f286fc7ea942ebc472f484e857`.
Pinned facade: `f28504b04aff8e326ceb89954aa183672be1fdd7`.
Schema sha256: `f4ad3331c2b8a253f0a3e27e6e1403fbafec0d42bd1efd43a23fc1ebd9c7d36b`.
Console schema source: `63bf5a54eda9f22f350d5062c9cfd49adb5ffbfb`.
Vikunja #546, comments #2693, #2695, and #2701.
Verified facade master `d50d9645b08107779e1c9e1ff7b4396c591cd98d` carries the same schema blob as the pinned facade commit.

The consumer calls only the four canonical read tools. Transport aliases are not a second handler. Lifecycle fields are copied from the facade snapshot. Provider transcripts are not parsed, and no process is spawned. The packaged schema file is hashed and parsed before any call. Caller metadata that names the pin without those bytes is refused.

A stored cursor is reused after restart only for the same stream generation. A new generation drops both the cursor and the previous evidence. `gap`, `reset`, an unavailable result, a rebind, a duplicate binding, a foreign generation, an unordered sequence, or a page larger than the requested limit clears that cursor and fails closed. A failed session publishes `turn: unknown` rather than a prior settled turn. A later successful list clears the aggregate closed flag. Evidence expiry stays distinct from unavailable. Polls stop at the supplied budget. Limits outside 1..64 or 1..8 polls throw instead of being clamped. `production: true` is refused. The registry never records task completion.

Run `npm test` from this checkout. No live facade or provider is contacted.
