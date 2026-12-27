import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
const root = fileURLToPath(new URL('../', import.meta.url));
if (!process.argv[2]) throw new Error('Usage: node tool/worker-cross-regression.mjs <Looping checkout>');
const cli = resolve(process.argv[2], 'bin/console');
const dir = mkdtempSync(join(tmpdir(), 'worker-cross-'));
try {
  const fixture = join(dir, 'handoff.json');
  execFileSync(process.execPath, [join(root, 'tool/worker-consumer-regression.mjs')], { cwd: root, env: {...process.env, WORKER_SHADOW_FIXTURE: fixture}, stdio: 'inherit' });
  const original = JSON.parse(readFileSync(fixture, 'utf8'));
  for (const [name, mutate, expected] of [
    ['correlated', () => {}, 'settled_candidate'],
    ['historical', h => { h.worker.evidence[0].turnRef = '99999999-9999-4999-8999-999999999999'; }, 'settled_without_evidence'],
    ['legacy', h => { delete h.worker.evidence[0].turnRef; }, 'settled_without_evidence'],
  ]) {
    const handoff = structuredClone(original);
    mutate(handoff);
    const result = JSON.parse(execFileSync('php', [cli, 'chatgpt-loop:worker-shadow'], { input: JSON.stringify(handoff), encoding: 'utf8', timeout: 10000 }));
    assert.equal(result.shadowState, expected, name);
    assert.equal(result.completionCandidate, expected === 'settled_candidate');
    for (const key of ['authoritative', 'automaticDispatch', 'productionActivation']) assert.equal(result[key], false, key);
    assert.equal(result.taskCompletion, 'not_decided_by_worker_observation');
  }
  console.log('WORKER_CROSS_LANGUAGE_PASS');
} finally { rmSync(dir, { recursive: true, force: true }); }
