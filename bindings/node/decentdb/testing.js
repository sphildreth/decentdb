'use strict';

/** Stable snapshot helpers for DecentDB Node binding tests. */

function formatValue(value) {
  if (value === null || value === undefined) return 'NULL';
  if (typeof value === 'bigint') return `I:${value}`;
  if (typeof value === 'boolean') return `B:${value}`;
  if (typeof value === 'number') {
    return Number.isInteger(value) ? `I:${value}` : `F:${value.toFixed(6)}`;
  }
  if (typeof value === 'string') return `T:${value}`;
  if (Buffer.isBuffer(value)) return `X:${value.toString('hex')}`;
  if (value instanceof Date) return `T:${value.toISOString()}`;
  return `OTHER:${String(value)}`;
}

function rowsSnapshot(rows) {
  return rows.map((row) => Array.from(row, formatValue));
}

function assertRowsSnapshot(rows, expected) {
  const actual = rowsSnapshot(rows);
  const expectedRows = expected.map((row) => Array.from(row));
  const actualJson = JSON.stringify(actual);
  const expectedJson = JSON.stringify(expectedRows);
  if (actualJson !== expectedJson) {
    throw new Error(`row snapshot mismatch:\nactual=${actualJson}\nexpected=${expectedJson}`);
  }
}

function canonicalJson(value) {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  if (value && typeof value === 'object') {
    return `{${Object.keys(value)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(value[key])}`)
      .join(',')}}`;
  }
  return JSON.stringify(value);
}

function assertSchemaSnapshot(actual, expected) {
  const left = canonicalJson(actual);
  const right = canonicalJson(expected);
  if (left !== right) {
    throw new Error(`schema snapshot mismatch:\nactual=${left}\nexpected=${right}`);
  }
}

module.exports = { formatValue, rowsSnapshot, assertRowsSnapshot, assertSchemaSnapshot };
