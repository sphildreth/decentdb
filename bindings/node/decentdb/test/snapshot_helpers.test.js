'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { formatValue, rowsSnapshot, assertRowsSnapshot, assertSchemaSnapshot } = require('../testing');

test('formatValue uses the cross-binding convention', () => {
  assert.equal(formatValue(null), 'NULL');
  assert.equal(formatValue(1n), 'I:1');
  assert.equal(formatValue(1.5), 'F:1.500000');
  assert.equal(formatValue('Ada'), 'T:Ada');
  assert.equal(formatValue(Buffer.from([1, 2])), 'X:0102');
});

test('row and schema snapshot assertions are stable', () => {
  const rows = [[1n, 'Ada', 1.5], [2n, null, null]];
  assert.deepEqual(rowsSnapshot(rows), [
    ['I:1', 'T:Ada', 'F:1.500000'],
    ['I:2', 'NULL', 'NULL'],
  ]);
  assertRowsSnapshot(rows, [['I:1', 'T:Ada', 'F:1.500000'], ['I:2', 'NULL', 'NULL']]);
  assertSchemaSnapshot({ b: 2, a: [1] }, { a: [1], b: 2 });
});
