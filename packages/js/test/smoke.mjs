import assert from 'node:assert/strict';
import { createTelemetry } from '../index.mjs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const sdk = await createTelemetry({ app_id: 'test.node', app_version: '1.0.0' });
assert.equal((await sdk.capabilities()).binding, 'napi');
await sdk.action('search.submit');
await sdk.captureError('error.test', 'synthetic-token /private/name');
assert.equal((await sdk.diagnostics()).queue_depth, 0);
await sdk.setConsent('usage_aggregate', true);
await sdk.action('search.submit');
await sdk.increment('documents.imported', 3);
assert.equal((await sdk.diagnostics()).queue_depth, 2);
await assert.rejects(sdk.event('action', { id: 'search.submit', result: 'success', query: 'secret' }));
await assert.rejects(sdk.flush(10));
assert.equal((await sdk.diagnostics()).queue_depth, 2);
await sdk.setConsent('performance', true);
const finish = await sdk.span('document.ocr');
await finish();
await finish();
assert.equal((await sdk.diagnostics()).queue_depth, 3);
const old = await sdk.span('document.ocr');
await sdk.setConsent('performance', false);
await sdk.setConsent('performance', true);
await old();
assert.equal((await sdk.diagnostics()).queue_depth, 2);
await sdk.setConsent('usage_aggregate', false);
await sdk.setConsent('performance', false);
assert.equal((await sdk.diagnostics()).queue_depth, 0);
const report = {
  code: 'import.failed', component: 'documents', operation: 'import',
  severity: 'error', recoverability: 'recoverable',
};
const stack = 'Error: private message\n    at importDocument (/private/project/import.js:12:9)';
await sdk.reportErrorWithStack(report, stack);
assert.equal((await sdk.diagnostics()).queue_depth, 0);
await sdk.setConsent('diagnostics', true);
await sdk.reportErrorWithStack(report, stack);
await sdk.setConsent('extended_support', true);
await sdk.reportErrorWithStack(report, stack);
assert.equal((await sdk.diagnostics()).queue_depth, 2);
await sdk.setConsent('extended_support', false);
assert.equal((await sdk.diagnostics()).queue_depth, 1);
await sdk.setConsent('diagnostics', false);
assert.equal((await sdk.diagnostics()).queue_depth, 0);
const closing = sdk.shutdown();
await assert.rejects(sdk.action('search.submit'), /closed/);
await closing;
await sdk.shutdown();
await assert.rejects(sdk.action('search.submit'));

const temp = await mkdtemp(join(tmpdir(), 'telemetry-node-'));
try {
  const disk = await createTelemetry({ app_id: 'test.node.sqlite', app_version: '1.0.0', sqlite_path: join(temp, 'queue.db'), consent: { usage_aggregate: true } });
  const action = disk.action('search.submit');
  assert.ok(action instanceof Promise);
  await action;
  assert.equal((await disk.diagnostics()).queue_depth, 1);
  await disk.setConsent('usage_aggregate', false);
  await disk.shutdown();
} finally { await rm(temp, { recursive: true, force: true }); }

// The common native config accepts collector settings without changing N-API.
const clickstack = await createTelemetry({
  app_id: 'test.node.clickstack', app_version: '1.0.0',
  endpoint: 'https://example.invalid',
  otlp_headers: { authorization: 'public-clickstack-key' },
});
await clickstack.shutdown();
const legacy = await createTelemetry({ app_id: 'test.node.legacy', app_version: '1.0.0', export_protocol: 'legacy_json' });
await legacy.shutdown();
await assert.rejects(createTelemetry({ app_id: 'test.node.invalid', app_version: '1.0.0', export_protocol: 'otlp_grpc' }));
await assert.rejects(createTelemetry({
  app_id: 'test.node.auth', app_version: '1.0.0', endpoint: 'https://example.invalid',
  ingestion_token: 'public-token', otlp_headers: { authorization: 'public-key' },
}));
console.log('Node native smoke passed');
