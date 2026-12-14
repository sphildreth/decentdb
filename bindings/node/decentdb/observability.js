'use strict';

const crypto = require('node:crypto');

const TRACEPARENT = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/;

function createTraceparent({ traceId, spanId, sampled = true } = {}) {
  const trace = traceId || crypto.randomBytes(16).toString('hex');
  const span = spanId || crypto.randomBytes(8).toString('hex');
  assertId(trace, 32, 'traceId');
  assertId(span, 16, 'spanId');
  return `00-${trace}-${span}-${sampled ? '01' : '00'}`;
}

function parseTraceparent(value) {
  const match = TRACEPARENT.exec(value || '');
  if (!match) return null;
  const [, traceId, spanId, flags] = match;
  if (BigInt(`0x${traceId}`) === 0n || BigInt(`0x${spanId}`) === 0n) return null;
  return {
    traceId,
    spanId,
    sampled: (parseInt(flags, 16) & 0x01) === 1,
    traceparent: value
  };
}

function childTraceparent(parent, { spanId, sampled } = {}) {
  const parsed = parseTraceparent(parent);
  if (!parsed) return null;
  return createTraceparent({
    traceId: parsed.traceId,
    spanId,
    sampled: sampled === undefined ? parsed.sampled : sampled
  });
}

function assertId(value, length, name) {
  if (!new RegExp(`^[0-9a-f]{${length}}$`).test(value)) {
    throw new Error(`${name} must be ${length} lowercase hex characters`);
  }
  if (BigInt(`0x${value}`) === 0n) throw new Error(`${name} must be non-zero`);
}

module.exports = { createTraceparent, parseTraceparent, childTraceparent };
