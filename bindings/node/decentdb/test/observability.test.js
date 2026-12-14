'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createTraceparent, parseTraceparent, childTraceparent } = require('../observability');

test('traceparent round trip and child span', () => {
  const parent = createTraceparent();
  const parsed = parseTraceparent(parent);
  assert.equal(parsed.traceparent, parent);
  const child = childTraceparent(parent);
  const childParsed = parseTraceparent(child);
  assert.equal(childParsed.traceId, parsed.traceId);
  assert.notEqual(childParsed.spanId, parsed.spanId);
});

test('invalid traceparent returns null', () => {
  assert.equal(parseTraceparent(''), null);
  assert.equal(parseTraceparent(`00-${'0'.repeat(32)}-${'1'.repeat(16)}-01`), null);
});
