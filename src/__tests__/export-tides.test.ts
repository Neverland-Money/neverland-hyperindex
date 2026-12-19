// Pins the operator settings (prefill off, fixture-only data dir) before any project
// module loads. See src/__tests__/test-env-preload.ts.
import './test-env-preload';

import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { test } from 'node:test';

import {
  assertBoundaryCoversGap,
  classify,
  keepSettledFields,
} from '../../scripts/export-snapshot';
import {
  EPOCH_FIELDS,
  STAT_FIELDS,
  buildCopySql,
  diffRows,
  encodeDocument,
  normalizeEpochRow,
  optionValue,
  parseCsv,
  rowsToObjects,
  tideRange,
} from '../../scripts/export-tides';
import { BIGINT_FIELDS, parseTideDocument } from '../helpers/prefill';

test('Tide selection is explicit for exports and inclusive for verification', () => {
  assert.deepEqual(tideRange(['--verify']), [1, 11]);
  assert.deepEqual(tideRange(['--tides', '9']), [9, 9]);
  assert.deepEqual(tideRange(['--verify', '--tides=11-11']), [11, 11]);
  assert.deepEqual(tideRange(['--verify', '--', '--tides', '1-11']), [1, 11]);
  assert.throws(() => tideRange([]), /Specify the settled Tides/);
  for (const spec of ['11-9', '9-bad', '0', '-1', '9-', '1-2-3', '', '1.5', '1-9007199254740992']) {
    assert.throws(() => tideRange(['--verify', '--tides', spec]), /Invalid --tides/);
  }
  assert.throws(() => tideRange(['--verify', '--tides']), /Invalid --tides/);
  assert.throws(() => tideRange(['--verify', '--tides=11-9']), /Invalid --tides/);
  assert.throws(() => tideRange(['--tides=9', '--tides', '10']), /once/);
});

test('an export option given without a value is refused instead of read as absent', () => {
  assert.equal(optionValue(['--docker', 'scores', '--out', '/tmp/x'], '--out'), '/tmp/x');
  assert.equal(optionValue(['--', '--lending-docker', 'lending'], '--lending-docker'), 'lending');
  assert.equal(optionValue(['--docker', 'scores'], '--lending-docker'), undefined);
  assert.throws(
    () => optionValue(['--docker', 'scores', '--lending-docker'], '--lending-docker'),
    /--lending-docker needs a value/
  );
  assert.throws(() => optionValue(['--out', '--docker', 'scores'], '--out'), /--out needs a value/);
});

test('the verifier checks the expected Tide and cutoff even with matching score rows', () => {
  const epoch = { id: '11', epochNumber: '11', endTime: '1795532400' };
  const rows = [{ id: 'u:11', epochNumber: '11' }];
  const missing = encodeDocument(11, epoch, rows, 'test');
  assert.throws(() => parseTideDocument(missing, 11), /missing next Tide start after Tide 11/);
  assert.throws(() => parseTideDocument(missing, 8), /expected Tide 8, found 11/);
  assert.throws(() => parseTideDocument('{"tide":11}', 11), /missing user stats/);
  const noEnd = encodeDocument(11, { ...epoch, endTime: '' }, rows, 'test', 1795534200);
  assert.throws(() => parseTideDocument(noEnd, 11), /invalid next Tide start/);
  const valid = encodeDocument(11, epoch, rows, 'test', 1795534200);
  assert.equal(parseTideDocument(valid, 11).nextTideStartTime, 1795534200);
});

test('the snapshot keeps settled points by id and takes the corrected lending checkpoints', () => {
  const id = { name: 'id', type: classify('text', null) };
  const tokens = { name: 'lastDepositTokens', type: classify('double precision', null) };
  const points = { name: 'totalPoints', type: classify('numeric', null) };
  const corrected = {
    columns: [id, tokens, points],
    rows: [
      ['fee', '0.0195', '12'],
      ['position', '0', '37'],
    ],
  };
  const settled = {
    columns: [points, id, tokens],
    rows: [['9007199254740993', 'position', '-1']],
  };
  assert.deepEqual(keepSettledFields(corrected, settled, ['totalPoints'], '0').rows, [
    ['fee', '0.0195', '0'],
    ['position', '0', '9007199254740993'],
  ]);
  assert.throws(
    () => keepSettledFields({ ...corrected, rows: [] }, settled, ['totalPoints'], '0'),
    /missing scored row position/
  );
  assert.throws(
    () => keepSettledFields(corrected, settled, ['unknown'], null),
    /missing snapshot column unknown/
  );
});

test('a missing lending checkpoint keeps its history only for a proven closed position', () => {
  const columns = [
    { name: 'id', type: classify('text', null) },
    { name: 'totalPoints', type: classify('numeric', null) },
    { name: 'lastUpdateTimestamp', type: classify('integer', null) },
    ...['lastDepositTokens', 'lastDepositUsd', 'lastBorrowTokens', 'lastBorrowUsd'].map(name => ({
      name,
      type: classify('double precision', null),
    })),
  ];
  const corrected = {
    columns: [...columns, { name: 'lastEligibleDepositRaw', type: classify('numeric', null) }],
    rows: [],
  };
  const settled = {
    columns,
    rows: [['u:r', '9007199254740993', '2000', '1e-6', '2e-6', '3e-6', '4e-6']],
  };
  const restore = (closed: string[]) =>
    keepSettledFields(corrected, settled, ['totalPoints'], '0', new Set(closed));
  assert.throws(() => restore(['other:r']), /missing a checkpoint for u:r/);
  assert.deepEqual(restore(['u:r']).rows, [
    ['u:r', '9007199254740993', '2000', '0', '0', '0', '0', null],
  ]);
});

test('corrected user debt counts retain the original points relationship', () => {
  const columns = [
    { name: 'id', type: classify('text', null) },
    { name: 'points_id', type: classify('text', null) },
    { name: 'borrowedReservesCount', type: classify('integer', null) },
  ];
  const corrected = {
    columns,
    rows: [
      ['u', null, '0'],
      ['new', 'new', '1'],
    ],
  };
  const settled = {
    columns,
    rows: [
      ['u', 'u', '1'],
      ['unused', null, '0'],
    ],
  };
  assert.deepEqual(keepSettledFields(corrected, settled, ['points_id'], null).rows, [
    ['u', 'u', '0'],
    ['new', null, '1'],
  ]);
});

test('the snapshot boundary must be the last block before the next Tide opens', () => {
  const start = 1795534200;
  assert.doesNotThrow(() => assertBoundaryCoversGap(125039690, start - 1, start, start));
  assert.doesNotThrow(() => assertBoundaryCoversGap(125039690, start - 1, start + 1, start));
  // An earlier block in the gap leaves later gap changes for the restore to undo.
  assert.throws(
    () => assertBoundaryCoversGap(125039689, start - 1, start - 1, start),
    /block 125039689 .* is not the last block before the next Tide opens at 1795534200/
  );
  assert.throws(
    () => assertBoundaryCoversGap(125030000, start - 3600, start - 3600, start),
    /not the last block/
  );
  // A boundary at the start already carries an event of the next Tide.
  assert.throws(
    () => assertBoundaryCoversGap(125039691, start, start, start),
    /not the last block/
  );
});

test('every column is cast to text so numeric never becomes a float', () => {
  const sql = buildCopySql('UserEpochStats', ['id', 'totalPoints'], '"epochNumber" = 8');
  assert.match(sql, /"id"::text,"totalPoints"::text/);
  assert.match(sql, /format csv/);
  assert.match(sql, /order by "id"/, 'stable ordering keeps exports byte-comparable');
});

test('csv reading handles quotes, embedded commas and doubled quotes', () => {
  const rows = parseCsv('a,b\n"x,y",2\n"he said ""hi""",3\n');
  assert.deepEqual(rows, [
    ['a', 'b'],
    ['x,y', '2'],
    ['he said "hi"', '3'],
  ]);
});

test('a trailing row without a newline is not dropped', () => {
  assert.deepEqual(parseCsv('1,2\n3,4'), [
    ['1', '2'],
    ['3', '4'],
  ]);
});

test('point totals above 2^53 are written as quoted strings', () => {
  const epoch: Record<string, string> = Object.fromEntries(EPOCH_FIELDS.map(f => [f, '0']));
  epoch.id = '8';
  epoch.isActive = 'f';
  const stat: Record<string, string> = Object.fromEntries(STAT_FIELDS.map(f => [f, '0']));
  stat.id = '0xabc:8';
  stat.user_id = '0xabc';
  stat.totalPoints = '172866260298447819119';
  stat.rank = '1';

  const text = encodeDocument(8, epoch, [stat], '2026-08-31T00:00:00Z');

  assert.match(text, /"totalPoints": "172866260298447819119"/, 'quoted, so nothing rounds it');
  assert.match(text, /"rank": 1/, 'Int fields stay JSON numbers');
  assert.match(text, /"isActive": false/, 'booleans stay booleans');

  // The decisive property: reading it back through JSON.parse must not lose a digit.
  const parsed = JSON.parse(text) as { userEpochStats: { totalPoints: string }[] };
  assert.equal(BigInt(parsed.userEpochStats[0].totalPoints), 172866260298447819119n);
});

test('an empty column becomes null rather than an empty string', () => {
  const epoch: Record<string, string> = Object.fromEntries(EPOCH_FIELDS.map(f => [f, '0']));
  epoch.endTime = '';
  const text = encodeDocument(3, epoch, [], '2026-08-31T00:00:00Z');
  assert.match(text, /"endTime": null/);
});

test('rowsToObjects pads a short row rather than shifting columns', () => {
  assert.deepEqual(rowsToObjects([['a']], ['x', 'y']), [{ x: 'a', y: '' }]);
});

test('diffing reports mismatches, absences and extras', () => {
  const base = Object.fromEntries(STAT_FIELDS.map(f => [f, '0']));
  const db = [
    { ...base, id: 'a', totalPoints: '1' },
    { ...base, id: 'b' },
  ];
  const file = [
    { ...base, id: 'a', totalPoints: '2' },
    { ...base, id: 'c' },
  ];
  const diffs = diffRows(db, file);
  assert.ok(diffs.some(d => d.includes('a.totalPoints: db=1 file=2')));
  assert.ok(diffs.some(d => d === 'b: missing from file'));
  assert.ok(diffs.some(d => d === 'c: only in file'));
});

test('the epoch record verifies field for field across the two representations', () => {
  // Database side: COPY text (booleans t/f, digit strings, NULL as empty). File side: what
  // parseTideDocument yields (booleans, numbers, quoted BigInts, null). Same record, no diff.
  const db = {
    duration: '2548800',
    endBlock: '99797722',
    endTime: '1787889600',
    epochNumber: '8',
    id: '8',
    isActive: 'f',
    scheduledEndTime: '1787889600',
    scheduledStartTime: '1785340800',
    startBlock: '91000000',
    startTime: '1785340800',
  };
  const file: Record<string, unknown> = {
    duration: 2548800,
    endBlock: '99797722',
    endTime: 1787889600,
    epochNumber: '8',
    id: '8',
    isActive: false,
    scheduledEndTime: 1787889600,
    scheduledStartTime: 1785340800,
    startBlock: '91000000',
    startTime: 1785340800,
  };
  assert.deepEqual(diffRows([normalizeEpochRow(db)], [normalizeEpochRow(file)], EPOCH_FIELDS), []);
  // A wrong endTime in the artifact is exactly what a stats-only verify let through.
  const drifted = normalizeEpochRow({ ...file, endTime: 1787889601, isActive: true });
  const diffs = diffRows([normalizeEpochRow(db)], [drifted], EPOCH_FIELDS);
  assert.ok(
    diffs.some(d => d === '8.endTime: db=1787889600 file=1787889601'),
    diffs.join('; ')
  );
  assert.ok(
    diffs.some(d => d === '8.isActive: db=false file=true'),
    diffs.join('; ')
  );
  // NULL in the database and null in the file are the same absence.
  assert.deepEqual(
    diffRows(
      [normalizeEpochRow({ ...db, duration: '' })],
      [normalizeEpochRow({ ...file, duration: null })],
      EPOCH_FIELDS
    ),
    []
  );
});

test('identical data diffs to nothing', () => {
  const base = Object.fromEntries(STAT_FIELDS.map(f => [f, '0']));
  const rows = [{ ...base, id: 'a', totalPoints: '172866260298447819119' }];
  assert.deepEqual(diffRows(rows, [...rows]), []);
});

test('the exporter and prefill agree on which fields are BigInt', () => {
  // Drift pin. If schema.graphql gains or loses a BigInt on either entity, the reader
  // (prefill.ts BIGINT_FIELDS) and this test disagree, and the export silently changes shape.
  const schema = fs.readFileSync(path.resolve(process.cwd(), 'schema.graphql'), 'utf8');
  const fromSchema = new Set<string>();
  for (const typeName of ['UserEpochStats', 'LeaderboardEpoch']) {
    const start = schema.indexOf(`type ${typeName} {`);
    assert.notEqual(start, -1, `${typeName} missing from schema.graphql`);
    const body = schema.slice(start, schema.indexOf('\n}', start));
    for (const line of body.split('\n')) {
      const m = line.match(/^\s*(\w+):\s*BigInt!?/);
      if (m) fromSchema.add(m[1]);
    }
  }
  const missing = [...fromSchema].filter(f => !BIGINT_FIELDS.has(f)).sort();
  assert.deepEqual(missing, [], 'schema has BigInt fields prefill.ts would read as numbers');
});

test('the verifier reads bare integer literals losslessly', () => {
  // Regression pin for a real defect: the verifier once used plain `JSON.parse`, which turns
  // a bare integer literal into a double and reports a spurious difference for every value
  // above 2^53. The committed data/tide-*.json files are in exactly that bare-literal shape,
  // so this is the form the verifier must survive. (Documents this exporter writes quote
  // their BigInts, so they are safe either way -- the hazard is the legacy shape on disk.)
  const legacy = [
    '{',
    '  "tide": 8,',
    '  "epoch": { "id": "8", "epochNumber": 8, "startTime": 0, "endTime": 1, "isActive": false },',
    '  "userEpochStats": [',
    '    { "id": "0xabc:8", "user_id": "0xabc", "epochNumber": 8,',
    '      "totalPoints": 3180359290417267449298,',
    '      "depositPoints": 172866260298447819119 }',
    '  ]',
    '}',
  ].join('\n');

  const exact = parseTideDocument(legacy) as unknown as {
    userEpochStats: Record<string, unknown>[];
  };
  assert.equal(BigInt(exact.userEpochStats[0].totalPoints as string), 3180359290417267449298n);
  assert.equal(BigInt(exact.userEpochStats[0].depositPoints as string), 172866260298447819119n);

  // A naive read of the same bytes loses digits -- which is what made the pin necessary.
  const lossy = JSON.parse(legacy) as { userEpochStats: Record<string, number>[] };
  assert.notEqual(String(lossy.userEpochStats[0].totalPoints), '3180359290417267449298');
});
